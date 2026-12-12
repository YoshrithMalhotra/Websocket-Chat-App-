package dev.streamforge;

import dev.streamforge.accounts.AccountService;
import dev.streamforge.support.ApiException;
import dev.streamforge.support.Database;
import java.time.Clock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * The StreamForge server.
 *
 * <pre>
 *   streamforge                          run the server (same as "serve")
 *   streamforge serve                    run the server
 *   streamforge set-plan &lt;email&gt; &lt;plan&gt;  change an account's plan (free, pro, scale)
 * </pre>
 *
 * Configuration is read from the environment; see README.md.
 */
@SpringBootApplication
@EnableScheduling
public class StreamForgeApplication {

  public static void main(String[] args) {
    String cmd = args.length > 0 ? args[0] : "serve";
    switch (cmd) {
      case "serve" -> serve();
      case "set-plan" -> {
        if (args.length != 3) {
          System.err.println("usage: streamforge set-plan <email> <free|pro|scale>");
          System.exit(2);
        }
        System.exit(setPlan(args[1], args[2]));
      }
      default -> {
        System.err.printf("unknown command \"%s\"; use serve or set-plan%n", cmd);
        System.exit(2);
      }
    }
  }

  private static void serve() {
    String addr = System.getenv("STREAMFORGE_ADDR");
    if (addr != null && !addr.isBlank()) {
      int colon = addr.lastIndexOf(':');
      if (colon < 0) {
        System.err.println("error: STREAMFORGE_ADDR must be host:port or :port");
        System.exit(2);
      }
      String host = addr.substring(0, colon).replace("[", "").replace("]", "");
      System.setProperty("server.port", addr.substring(colon + 1));
      if (!host.isEmpty()) System.setProperty("server.address", host);
    }
    SpringApplication.run(StreamForgeApplication.class);
  }

  private static int setPlan(String email, String plan) {
    // No Spring context here, so quiet the connection pool's startup logging directly.
    ((ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME))
        .setLevel(ch.qos.logback.classic.Level.WARN);
    try (Database db = Database.open(Settings.dataPath())) {
      new AccountService(db, Clock.systemUTC()).setPlan(email, plan);
      System.out.printf("%s is now on the %s plan%n", email, plan);
      return 0;
    } catch (ApiException e) {
      System.err.println("error: " + e.getMessage());
      return 1;
    }
  }
}
