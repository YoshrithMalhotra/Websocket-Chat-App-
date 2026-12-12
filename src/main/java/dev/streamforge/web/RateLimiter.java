package dev.streamforge.web;

import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/** A token-bucket rate limiter keyed by string (an IP or an account). */
public final class RateLimiter {
  private final double rate; // tokens per second
  private final double burst;
  private final Map<String, Bucket> buckets = new HashMap<>();
  private final LongSupplier nanos;

  private static final class Bucket {
    double tokens;
    long last;

    Bucket(double tokens, long last) {
      this.tokens = tokens;
      this.last = last;
    }
  }

  public RateLimiter(double perSecond, int burst) {
    this(perSecond, burst, System::nanoTime);
  }

  RateLimiter(double perSecond, int burst, LongSupplier nanos) {
    this.rate = perSecond;
    this.burst = burst;
    this.nanos = nanos;
  }

  /** Takes a token for key, returning false when none is left. */
  public synchronized boolean allow(String key) {
    long now = nanos.getAsLong();
    Bucket b = buckets.get(key);
    if (b == null) {
      if (buckets.size() > 100_000) prune(now);
      b = new Bucket(burst, now);
      buckets.put(key, b);
    }
    b.tokens = Math.min(burst, b.tokens + (now - b.last) / 1e9 * rate);
    b.last = now;
    if (b.tokens < 1) return false;
    b.tokens--;
    return true;
  }

  /** Drops buckets that have refilled, since they behave like new ones. */
  private void prune(long now) {
    buckets.values().removeIf(b -> b.tokens + (now - b.last) / 1e9 * rate >= burst);
  }
}
