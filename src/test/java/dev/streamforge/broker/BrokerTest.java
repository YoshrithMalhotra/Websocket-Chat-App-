package dev.streamforge.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.streamforge.TestClock;
import dev.streamforge.broker.Broker.CreateQueueInput;
import dev.streamforge.broker.Broker.Message;
import dev.streamforge.broker.Broker.PublishInput;
import dev.streamforge.broker.Broker.ReceiveInput;
import dev.streamforge.support.ApiException;
import dev.streamforge.support.Database;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.StringNode;

class BrokerTest {
  // As the server parses request bodies (application.properties): numbers keep their text.
  private static final JsonMapper JSON =
      JsonMapper.builder().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();

  @TempDir Path dir;
  Database db;
  TestClock clock;
  Broker b;
  String acct;

  @BeforeEach
  void setUp() {
    db = Database.open(dir.resolve("test.db").toString());
    clock = new TestClock(Instant.parse("2026-12-10T12:00:00Z"));
    b = new Broker(db, clock);
    acct = account("acct1");
  }

  @AfterEach
  void tearDown() {
    db.close();
  }

  private String account(String id) {
    db.w().update("INSERT INTO accounts (id, email, password_hash, plan, created_at) VALUES (?,?,?,?,0)",
        id, id + "@example.com", "x", "free");
    return id;
  }

  private static JsonNode body(String s) {
    return StringNode.valueOf(s);
  }

  private static CreateQueueInput named(String name) {
    return CreateQueueInput.named(name);
  }

  private Broker.Queue create(CreateQueueInput in) {
    return b.createQueue(acct, "free", in);
  }

  private void publish(String queue, String... bodies) {
    List<PublishInput> in = new ArrayList<>();
    for (String s : bodies) in.add(new PublishInput(body(s), null, null));
    b.publish(acct, "free", queue, in);
  }

  private List<Message> receive(String queue, int n) {
    return b.receive(acct, queue, new ReceiveInput(n, Duration.ZERO, null));
  }

  private static void assertCode(String code, ThrowingCallable call) {
    assertThatThrownBy(call).isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.code()).isEqualTo(code));
  }

  @Test
  void createQueueMakesDeadLetterQueue() {
    Broker.Queue q = create(named("emails"));
    assertThat(q.deadLetterQueue()).isEqualTo("emails-dlq");
    assertThat(q.visibilityTimeoutSeconds()).isEqualTo(30);
    assertThat(q.maxAttempts()).isEqualTo(5);
    assertThat(q.retentionSeconds()).isEqualTo(3 * 24 * 3600);

    List<Broker.Queue> qs = b.listQueues(acct);
    assertThat(qs).hasSize(2);
    assertThat(qs.get(0).name()).isEqualTo("emails");
    assertThat(qs.get(1).isDeadLetter()).isTrue();

    assertCode("conflict", () -> create(named("emails")));
    assertCode("invalid_request", () -> create(named("bad name!")));
    Broker.Queue plain = create(new CreateQueueInput("plain", null, null, null, null, false, null));
    assertThat(plain.deadLetterQueue()).isNull();

    b.deleteQueue(acct, "emails");
    assertCode("not_found", () -> b.getQueue(acct, "emails-dlq"));
  }

  @Test
  void queueLimit() {
    for (int i = 0; i < 10; i++) create(named("q" + (char) ('a' + i)));
    assertCode("plan_limit_exceeded", () -> create(named("one-more")));
    b.createQueue(acct, "pro", named("one-more")); // pro allows more
  }

  @Test
  void publishReceiveAck() {
    create(named("jobs"));
    publish("jobs", "a", "b", "c");

    List<Message> got = receive("jobs", 2);
    assertThat(got).hasSize(2);
    assertThat(got.get(0).body()).isEqualTo("\"a\"");
    assertThat(got.get(1).body()).isEqualTo("\"b\"");
    assertThat(got.get(0).attempt()).isEqualTo(1);
    Broker.QueueDepth depth = b.getQueue(acct, "jobs").depth();
    assertThat(depth.available()).isEqualTo(1);
    assertThat(depth.inFlight()).isEqualTo(2);

    clock.advance(Duration.ofMillis(1500));
    Broker.AckResult res = b.ack(acct, "jobs", List.of(got.get(0).receipt(), got.get(1).receipt(), "rcpt_bogus"));
    assertThat(res.acked()).isEqualTo(2);
    assertThat(res.notFound()).containsExactly("rcpt_bogus");

    Broker.Metrics m = b.metrics(acct, "jobs", 5);
    assertThat(m.totals().published()).isEqualTo(3);
    assertThat(m.totals().delivered()).isEqualTo(2);
    assertThat(m.totals().acked()).isEqualTo(2);
    assertThat(m.totals().avgProcessingMs()).isEqualTo(1500);
    assertThat(m.depth().available()).isEqualTo(1);
    assertThat(m.oldestAvailableAgeSeconds()).isNotNull();
    assertThat(m.series()).hasSize(5);

    Broker.Usage u = b.usage(acct, "free");
    assertThat(u.messagesPublished()).isEqualTo(3);
    assertThat(u.queues()).isEqualTo(1);
    assertThat(u.storedMessages()).isEqualTo(1);
  }

  @Test
  void visibilityTimeoutRedelivers() {
    create(new CreateQueueInput("jobs", 10L, null, null, null, null, null));
    publish("jobs", "x");
    List<Message> first = receive("jobs", 1);
    assertThat(receive("jobs", 1)).as("invisible while in flight").isEmpty();
    clock.advance(Duration.ofSeconds(5));
    b.extend(acct, "jobs", first.get(0).receipt(), Duration.ofSeconds(10));
    clock.advance(Duration.ofSeconds(6)); // 11s after receive, but extended to 15s
    assertThat(receive("jobs", 1)).as("extend keeps it invisible").isEmpty();
    clock.advance(Duration.ofSeconds(5));
    List<Message> second = receive("jobs", 1);
    assertThat(second).hasSize(1);
    assertThat(second.get(0).id()).isEqualTo(first.get(0).id());
    assertThat(second.get(0).attempt()).isEqualTo(2);
    assertThat(b.ack(acct, "jobs", List.of(first.get(0).receipt())).acked())
        .as("a stale receipt must not ack a redelivered message").isZero();
  }

  @Test
  void nackRetriesThenDeadLetters() {
    create(new CreateQueueInput("jobs", null, 3, 2L, null, null, null));
    publish("jobs", "boom");

    Duration[] delays = {Duration.ofSeconds(2), Duration.ofSeconds(4)};
    for (int i = 0; i < delays.length; i++) {
      List<Message> m = receive("jobs", 1);
      assertThat(m).hasSize(1);
      assertThat(m.get(0).attempt()).isEqualTo(i + 1);
      Broker.NackResult res = b.nack(acct, "jobs", m.get(0).receipt(), null, "failed");
      assertThat(res.status()).isEqualTo("retrying");
      assertThat(Duration.between(clock.instant(), res.retryAt())).isEqualTo(delays[i]);
      clock.advance(delays[i].minusMillis(1));
      assertThat(receive("jobs", 1)).as("visible before its backoff ended").isEmpty();
      clock.advance(Duration.ofMillis(1));
    }
    List<Message> m = receive("jobs", 1);
    assertThat(b.nack(acct, "jobs", m.get(0).receipt(), null, "still failing").status()).isEqualTo("dead_lettered");

    List<Broker.PeekedMessage> peek = b.peek(acct, "jobs-dlq", 10);
    assertThat(peek).hasSize(1);
    assertThat(peek.get(0).lastError()).isEqualTo("still failing");
    assertThat(peek.get(0).sourceQueue()).isEqualTo("jobs");

    assertThat(b.redrive(acct, "jobs-dlq")).isEqualTo(1);
    List<Message> again = receive("jobs", 1);
    assertThat(again).hasSize(1);
    assertThat(again.get(0).attempt()).isEqualTo(1);
    Broker.Metrics mt = b.metrics(acct, "jobs", 5);
    assertThat(mt.totals().retried()).isEqualTo(2);
    assertThat(mt.totals().deadLettered()).isEqualTo(1);
  }

  @Test
  void timedOutLastAttemptIsDeadLettered() {
    create(new CreateQueueInput("jobs", 5L, 1, null, null, null, null));
    publish("jobs", "crashy");
    receive("jobs", 1);
    clock.advance(Duration.ofSeconds(6));
    b.sweep();
    List<Message> dlq = receive("jobs-dlq", 1);
    assertThat(dlq).hasSize(1);
    assertThat(dlq.get(0).body()).isEqualTo("\"crashy\"");
    assertThat(receive("jobs", 1)).isEmpty();
  }

  @Test
  void noDeadLetterQueueDiscards() {
    create(new CreateQueueInput("jobs", null, 1, null, null, false, null));
    publish("jobs", "x");
    List<Message> m = receive("jobs", 1);
    assertThat(b.nack(acct, "jobs", m.get(0).receipt(), null, "").status()).isEqualTo("discarded");
  }

  @Test
  void delayAndRetention() {
    create(new CreateQueueInput("jobs", null, null, null, 120L, null, null));
    b.publish(acct, "free", "jobs", List.of(new PublishInput(body("later"), null, 30L)));
    assertThat(b.getQueue(acct, "jobs").depth().delayed()).isEqualTo(1);
    assertThat(receive("jobs", 1)).as("delivered early").isEmpty();
    clock.advance(Duration.ofSeconds(30));
    List<Message> m = receive("jobs", 1);
    assertThat(m).hasSize(1);
    b.nack(acct, "jobs", m.get(0).receipt(), Duration.ZERO, "");
    clock.advance(Duration.ofMinutes(2));
    b.sweep();
    assertThat(b.getQueue(acct, "jobs").depth().total()).as("expired message kept").isZero();
    assertCode("invalid_request",
        () -> create(new CreateQueueInput("long", null, null, null, 30L * 24 * 3600, null, null)));
  }

  @Test
  void monthlyMessageLimit() {
    create(named("jobs"));
    db.w().update("INSERT INTO usage (account_id, period, messages_published) VALUES (?, '2026-12', 99999)", acct);
    publish("jobs", "last one");
    assertCode("plan_limit_exceeded", () -> publish("jobs", "over"));
  }

  @Test
  void publishValidation() {
    create(named("jobs"));
    List<PublishInput> cases = List.of(
        new PublishInput(null, null, null),
        new PublishInput(JSON.nullNode(), null, null),
        new PublishInput(body("x"), null, 901L),
        new PublishInput(body("x"), Map.of("", "v"), null),
        new PublishInput(body("x".repeat(Broker.MAX_MESSAGE_BYTES)), null, null));
    for (PublishInput in : cases) {
      assertCode("invalid_request", () -> b.publish(acct, "free", "jobs", List.of(in)));
    }
    assertCode("not_found", () -> b.publish(acct, "free", "missing", List.of(new PublishInput(body("x"), null, null))));

    JsonNode order = JSON.readTree("{ \"order\": 42, \"price\": 1.50 }");
    List<Broker.Published> out =
        b.publish(acct, "free", "jobs", List.of(new PublishInput(order, Map.of("type", "order"), null)));
    Message m = receive("jobs", 1).get(0);
    assertThat(m.id()).isEqualTo(out.get(0).id());
    assertThat(m.body()).isEqualTo("{\"order\":42,\"price\":1.50}");
    assertThat(m.attributes()).containsEntry("type", "order");
  }

  @Test
  void longPollWakesOnPublish() throws Exception {
    create(named("jobs"));
    long start = System.nanoTime();
    CompletableFuture<List<Message>> done = CompletableFuture.supplyAsync(
        () -> b.receive(acct, "jobs", new ReceiveInput(1, Duration.ofSeconds(10), null)));
    Thread.sleep(100);
    publish("jobs", "wake");
    List<Message> m = done.get(5, TimeUnit.SECONDS);
    assertThat(m).hasSize(1);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).as("woken promptly").isLessThan(Duration.ofSeconds(2));
  }

  @Test
  void accountsAreIsolated() {
    String other = account("acct2");
    create(named("jobs"));
    publish("jobs", "secret");
    assertCode("not_found", () -> b.receive(other, "jobs", new ReceiveInput(1, Duration.ZERO, null)));
    b.createQueue(other, "free", named("jobs"));
    assertThat(b.receive(other, "jobs", new ReceiveInput(10, Duration.ZERO, null))).isEmpty();
  }

  @Test
  void backoffCaps() {
    assertThat(Broker.backoff(Duration.ofSeconds(10), 1)).isEqualTo(Duration.ofSeconds(10));
    assertThat(Broker.backoff(Duration.ofSeconds(10), 4)).isEqualTo(Duration.ofSeconds(80));
    assertThat(Broker.backoff(Duration.ofSeconds(10), 60)).isEqualTo(Broker.MAX_RETRY_DELAY);
  }

  @Test
  void receiveValidation() {
    create(named("jobs"));
    assertCode("invalid_request", () -> receive("jobs", 101));
    assertCode("invalid_request", () -> b.receive(acct, "jobs", new ReceiveInput(1, Duration.ofSeconds(21), null)));
    assertCode("invalid_request", () -> b.receive(acct, "jobs", new ReceiveInput(1, Duration.ZERO, Duration.ofMillis(500))));
  }
}
