package dev.streamforge.support;

import java.time.Duration;
import java.util.List;

/** StreamForge's pricing tiers and the limits each enforces. */
public final class Plans {
  /** A pricing tier, serialized as the API's plan object. */
  public record Plan(
      String id,
      String name,
      int priceUsdPerMonth,
      long messagesPerMonth,
      int maxQueues,
      long maxRetentionSeconds) {

    public Duration maxRetention() {
      return Duration.ofSeconds(maxRetentionSeconds);
    }
  }

  private static final long DAY = 24 * 3600;

  /** The plans in display order. */
  public static final List<Plan> ALL =
      List.of(
          new Plan("free", "Free", 0, 100_000, 10, 3 * DAY),
          new Plan("pro", "Pro", 29, 5_000_000, 100, 14 * DAY),
          new Plan("scale", "Scale", 199, 50_000_000, 1000, 14 * DAY));

  private Plans() {}

  /** The plan with the given id, falling back to Free. */
  public static Plan get(String id) {
    return ALL.stream().filter(p -> p.id().equals(id)).findFirst().orElse(ALL.get(0));
  }

  public static boolean valid(String id) {
    return ALL.stream().anyMatch(p -> p.id().equals(id));
  }
}
