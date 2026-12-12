package dev.streamforge;

import dev.streamforge.accounts.AccountService;
import dev.streamforge.broker.Broker;
import dev.streamforge.support.Database;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;

/** The database, services and background maintenance. */
@Configuration(proxyBeanMethods = false)
public class Wiring {
  private static final Logger log = LoggerFactory.getLogger(Wiring.class);

  @Bean(destroyMethod = "close")
  Database database(Settings settings) {
    return Database.open(settings.database());
  }

  @Bean
  Clock clock() {
    return Clock.systemUTC();
  }

  @Bean
  AccountService accountService(Database db, Clock clock) {
    return new AccountService(db, clock);
  }

  @Bean
  Broker broker(Database db, Clock clock) {
    return new Broker(db, clock);
  }

  @Bean
  Maintenance maintenance(Broker broker, AccountService accounts, Settings settings) {
    return new Maintenance(broker, accounts, settings);
  }

  /** Runs the broker's sweep every 5 seconds and drops expired sessions hourly. */
  static class Maintenance {
    private final Broker broker;
    private final AccountService accounts;
    private final Settings settings;

    Maintenance(Broker broker, AccountService accounts, Settings settings) {
      this.broker = broker;
      this.accounts = accounts;
      this.settings = settings;
    }

    @EventListener(ApplicationReadyEvent.class)
    void ready() {
      log.info("StreamForge ready; database {}", settings.database());
    }

    @Scheduled(initialDelay = 5_000, fixedDelay = 5_000)
    void sweep() {
      try {
        broker.sweep();
      } catch (RuntimeException e) {
        log.error("sweep failed", e);
      }
    }

    @Scheduled(initialDelay = 3_600_000, fixedDelay = 3_600_000)
    void sweepSessions() {
      try {
        accounts.sweep();
      } catch (RuntimeException e) {
        log.error("session sweep failed", e);
      }
    }
  }
}
