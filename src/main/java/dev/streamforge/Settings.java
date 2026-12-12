package dev.streamforge;

import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Server settings, read from STREAMFORGE_* environment variables (or the
 * equally named Spring properties, for tests).
 */
@Component
public class Settings {
  private final boolean secureCookies;
  private final boolean trustProxy;
  private final boolean allowSignups;
  private final double apiRate;
  private final int apiBurst;
  private final String dataPath;

  public Settings(Environment env) {
    secureCookies = bool(env.getProperty("STREAMFORGE_SECURE_COOKIES"), false);
    trustProxy = bool(env.getProperty("STREAMFORGE_TRUST_PROXY"), false);
    allowSignups = bool(env.getProperty("STREAMFORGE_ALLOW_SIGNUPS"), true);
    double rate = number(env.getProperty("STREAMFORGE_API_RATE"), 100);
    int burst = (int) number(env.getProperty("STREAMFORGE_API_BURST"), 200);
    if (rate <= 0) {
      rate = 100;
      burst = 200;
    }
    apiRate = rate;
    apiBurst = burst;
    String db = env.getProperty("STREAMFORGE_DB");
    dataPath = db == null || db.isEmpty() ? "data/streamforge.db" : db;
  }

  /** The database path when there is no Spring context (the CLI). */
  static String dataPath() {
    String db = System.getenv("STREAMFORGE_DB");
    return db == null || db.isEmpty() ? "data/streamforge.db" : db;
  }

  /** Parses a boolean the way Go's strconv.ParseBool does, so existing deployments keep working. */
  static boolean bool(String v, boolean def) {
    if (v == null) return def;
    return switch (v) {
      case "1", "t", "T", "true", "TRUE", "True" -> true;
      case "0", "f", "F", "false", "FALSE", "False" -> false;
      default -> def;
    };
  }

  private static double number(String v, double def) {
    if (v == null || v.isBlank()) return def;
    try {
      return Double.parseDouble(v.trim());
    } catch (NumberFormatException e) {
      return def;
    }
  }

  public boolean secureCookies() { return secureCookies; }

  public boolean trustProxy() { return trustProxy; }

  public boolean allowSignups() { return allowSignups; }

  public double apiRate() { return apiRate; }

  public int apiBurst() { return apiBurst; }

  public String database() { return dataPath; }
}
