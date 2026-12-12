package dev.streamforge.broker;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/** Wakes long-polling receivers when a queue gets messages. */
final class Notifier {
  private final ConcurrentHashMap<String, CompletableFuture<Void>> waits = new ConcurrentHashMap<>();

  /** A future completed at the queue's next signal. */
  CompletableFuture<Void> waitFor(String queueId) {
    return waits.computeIfAbsent(queueId, k -> new CompletableFuture<>());
  }

  void signal(String queueId) {
    CompletableFuture<Void> f = waits.remove(queueId);
    if (f != null) f.complete(null);
  }
}
