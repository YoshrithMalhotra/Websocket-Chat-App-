package dev.streamforge.broker;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonRawValue;
import dev.streamforge.support.ApiException;
import dev.streamforge.support.Database;
import dev.streamforge.support.Ids;
import dev.streamforge.support.Plans;
import dev.streamforge.support.Plans.Plan;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * StreamForge's message broker: queues, durable message storage, at-least-once
 * delivery with visibility timeouts, retries with exponential backoff,
 * dead-letter queues and per-queue metrics. Safe for concurrent use.
 */
public class Broker {
  public static final Duration DEFAULT_VISIBILITY_TIMEOUT = Duration.ofSeconds(30);
  public static final Duration MAX_VISIBILITY_TIMEOUT = Duration.ofHours(12);
  public static final int DEFAULT_MAX_ATTEMPTS = 5;
  public static final int MAX_MAX_ATTEMPTS = 100;
  public static final Duration DEFAULT_RETRY_DELAY = Duration.ofSeconds(10);
  public static final Duration MAX_RETRY_DELAY = Duration.ofMinutes(15);
  public static final Duration DEFAULT_RETENTION = Duration.ofDays(4);
  public static final Duration MIN_RETENTION = Duration.ofMinutes(1);
  public static final Duration MAX_DELAY = Duration.ofMinutes(15);
  public static final int MAX_MESSAGE_BYTES = 256 * 1024;
  public static final int MAX_BATCH = 100;
  public static final int MAX_RECEIVE = 100;
  public static final Duration MAX_WAIT = Duration.ofSeconds(20);
  public static final int MAX_ATTRIBUTES = 20;
  public static final String DEAD_LETTER_SUFFIX = "-dlq";

  private static final Pattern NAME = Pattern.compile("^[A-Za-z0-9_-]{1,80}$");
  private static final JsonMapper JSON = JsonMapper.builder().build();
  private static final TypeReference<Map<String, String>> ATTRS = new TypeReference<>() {};
  private static final DateTimeFormatter PERIOD = DateTimeFormatter.ofPattern("yyyy-MM").withZone(ZoneOffset.UTC);
  private static final Logger log = LoggerFactory.getLogger(Broker.class);

  private final Database db;
  private final Clock clock;
  private final Notifier notifier = new Notifier();

  public Broker(Database db, Clock clock) {
    this.db = db;
    this.clock = clock;
  }

  private long now() {
    return clock.millis();
  }

  // ---------------------------------------------------------------- types

  /** A queue's configuration, with its current depth. */
  public record Queue(
      String id,
      String name,
      long visibilityTimeoutSeconds,
      int maxAttempts,
      long retryDelaySeconds,
      long retentionSeconds,
      String deadLetterQueue,
      boolean isDeadLetter,
      Instant createdAt,
      QueueDepth depth) {}

  /** A queue's messages by state. */
  public record QueueDepth(long available, long inFlight, long delayed, long total) {
    static final QueueDepth EMPTY = new QueueDepth(0, 0, 0, 0);
  }

  /** Configures a new queue. Null fields take defaults. */
  public record CreateQueueInput(
      String name,
      Long visibilityTimeoutSeconds,
      Integer maxAttempts,
      Long retryDelaySeconds,
      Long retentionSeconds,
      Boolean deadLetter,
      String deadLetterQueue) {

    public static CreateQueueInput named(String name) {
      return new CreateQueueInput(name, null, null, null, null, null, null);
    }
  }

  /** Changes a queue's settings. Null fields are left as they are. */
  public record UpdateQueueInput(
      Long visibilityTimeoutSeconds, Integer maxAttempts, Long retryDelaySeconds, Long retentionSeconds) {}

  /** One message to publish. */
  public record PublishInput(JsonNode body, Map<String, String> attributes, Long delaySeconds) {}

  public record Published(String id, Instant availableAt) {}

  /** A message delivered to a consumer. */
  public record Message(
      String id,
      @JsonRawValue String body,
      Map<String, String> attributes,
      int attempt,
      String receipt,
      Instant enqueuedAt,
      Instant visibleUntil) {}

  /** A message as the dashboard sees it, without leasing it. */
  public record PeekedMessage(
      String id,
      @JsonRawValue String body,
      Map<String, String> attributes,
      String state,
      int attempts,
      Instant enqueuedAt,
      Instant visibleAt,
      String lastError,
      String sourceQueue) {}

  public record AckResult(int acked, List<String> notFound) {}

  public record NackResult(String status, @JsonInclude(JsonInclude.Include.NON_NULL) Instant retryAt) {}

  /** Controls a receive call. */
  public record ReceiveInput(int maxMessages, Duration waitTime, Duration visibilityTimeout) {}

  /** A queue row with its internal millisecond settings. */
  private record Row(
      String id,
      String name,
      long visibilityMs,
      int maxAttempts,
      long retryDelayMs,
      long retentionMs,
      String dlqId,
      String dlqName,
      boolean isDeadLetter,
      long createdAt) {

    Queue toQueue(QueueDepth depth) {
      return new Queue(
          id, name, visibilityMs / 1000, maxAttempts, retryDelayMs / 1000, retentionMs / 1000,
          dlqName, isDeadLetter, Instant.ofEpochMilli(createdAt), depth == null ? QueueDepth.EMPTY : depth);
    }
  }

  private static final String QUEUE_SELECT =
      "SELECT q.id, q.name, q.visibility_timeout_ms, q.max_attempts, q.retry_delay_ms, q.retention_ms,"
          + " q.dead_letter_queue_id, d.name AS dlq_name, q.is_dead_letter, q.created_at"
          + " FROM queues q LEFT JOIN queues d ON d.id = q.dead_letter_queue_id";

  private static Row mapRow(java.sql.ResultSet rs) throws java.sql.SQLException {
    return new Row(
        rs.getString("id"), rs.getString("name"), rs.getLong("visibility_timeout_ms"),
        rs.getInt("max_attempts"), rs.getLong("retry_delay_ms"), rs.getLong("retention_ms"),
        rs.getString("dead_letter_queue_id"), rs.getString("dlq_name"), rs.getInt("is_dead_letter") != 0,
        rs.getLong("created_at"));
  }

  /** Reads a queue; pass db.w() inside a transaction, db.r() outside. */
  private Row row(org.springframework.jdbc.core.JdbcTemplate t, String accountId, String name) {
    List<Row> rows = t.query(QUEUE_SELECT + " WHERE q.account_id = ? AND q.name = ?", (rs, i) -> mapRow(rs), accountId, name);
    if (rows.isEmpty()) throw ApiException.notFound("queue \"%s\" not found", name);
    return rows.get(0);
  }

  private boolean exists(String accountId, String name) {
    return !db.w().queryForList("SELECT 1 FROM queues WHERE account_id = ? AND name = ?", Integer.class, accountId, name).isEmpty();
  }

  // ---------------------------------------------------------------- queues

  private static final class Settings {
    long visibilityMs, retryDelayMs, retentionMs;
    int maxAttempts;

    static Settings defaults(Plan plan) {
      Settings s = new Settings();
      s.visibilityMs = DEFAULT_VISIBILITY_TIMEOUT.toMillis();
      s.retryDelayMs = DEFAULT_RETRY_DELAY.toMillis();
      s.retentionMs = Math.min(DEFAULT_RETENTION.toMillis(), plan.maxRetention().toMillis());
      s.maxAttempts = DEFAULT_MAX_ATTEMPTS;
      return s;
    }

    void apply(Long vis, Long retry, Long ret, Integer attempts, Plan plan) {
      if (vis != null) {
        if (vis < 1 || vis > MAX_VISIBILITY_TIMEOUT.toSeconds()) {
          throw ApiException.invalid("visibility_timeout_seconds must be between 1 and %d", MAX_VISIBILITY_TIMEOUT.toSeconds());
        }
        visibilityMs = vis * 1000;
      }
      if (retry != null) {
        if (retry < 0 || retry > MAX_RETRY_DELAY.toSeconds()) {
          throw ApiException.invalid("retry_delay_seconds must be between 0 and %d", MAX_RETRY_DELAY.toSeconds());
        }
        retryDelayMs = retry * 1000;
      }
      if (ret != null) {
        if (ret < MIN_RETENTION.toSeconds() || ret > plan.maxRetentionSeconds()) {
          throw ApiException.invalid("retention_seconds must be between %d and %d on the %s plan",
              MIN_RETENTION.toSeconds(), plan.maxRetentionSeconds(), plan.name());
        }
        retentionMs = ret * 1000;
      }
      if (attempts != null) {
        if (attempts < 1 || attempts > MAX_MAX_ATTEMPTS) {
          throw ApiException.invalid("max_attempts must be between 1 and %d", MAX_MAX_ATTEMPTS);
        }
        maxAttempts = attempts;
      }
    }
  }

  /** Creates a queue and, unless told otherwise, its dead-letter queue "&lt;name&gt;-dlq". */
  public Queue createQueue(String accountId, String planId, CreateQueueInput in) {
    Plan plan = Plans.get(planId);
    String name = in.name() == null ? "" : in.name().trim();
    if (!NAME.matcher(name).matches()) {
      throw ApiException.invalid("queue name must be 1-80 letters, digits, '-' or '_'");
    }
    Settings s = Settings.defaults(plan);
    s.apply(in.visibilityTimeoutSeconds(), in.retryDelaySeconds(), in.retentionSeconds(), in.maxAttempts(), plan);
    boolean wantDlq = in.deadLetter() == null || in.deadLetter();
    if (in.deadLetterQueue() != null && !wantDlq) {
      throw ApiException.invalid("dead_letter_queue cannot be set when dead_letter is false");
    }
    db.txRun(() -> {
      Integer n = db.w().queryForObject(
          "SELECT COUNT(*) FROM queues WHERE account_id = ? AND is_dead_letter = 0", Integer.class, accountId);
      if (n != null && n >= plan.maxQueues()) {
        throw ApiException.limitExceeded("the %s plan allows %d queues (dead-letter queues are not counted)", plan.name(), plan.maxQueues());
      }
      if (exists(accountId, name)) throw ApiException.conflict("queue \"%s\" already exists", name);
      long now = now();
      String dlqId = null;
      if (wantDlq) {
        if (in.deadLetterQueue() != null) {
          dlqId = row(db.w(), accountId, in.deadLetterQueue()).id();
        } else {
          String dlqName = name + DEAD_LETTER_SUFFIX;
          if (exists(accountId, dlqName)) {
            throw ApiException.conflict(
                "queue \"%s\" already exists; pass dead_letter_queue to use it as this queue's dead-letter queue", dlqName);
          }
          dlqId = Ids.newId("q");
          Settings d = Settings.defaults(plan);
          d.retentionMs = plan.maxRetention().toMillis(); // keep failures as long as the plan allows
          db.w().update(
              "INSERT INTO queues (id, account_id, name, visibility_timeout_ms, max_attempts, retry_delay_ms,"
                  + " retention_ms, is_dead_letter, created_at) VALUES (?,?,?,?,?,?,?,1,?)",
              dlqId, accountId, dlqName, d.visibilityMs, d.maxAttempts, d.retryDelayMs, d.retentionMs, now);
        }
      }
      db.w().update(
          "INSERT INTO queues (id, account_id, name, visibility_timeout_ms, max_attempts, retry_delay_ms,"
              + " retention_ms, dead_letter_queue_id, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
          Ids.newId("q"), accountId, name, s.visibilityMs, s.maxAttempts, s.retryDelayMs, s.retentionMs, dlqId, now);
    });
    return getQueue(accountId, name);
  }

  /** A queue with its depth. */
  public Queue getQueue(String accountId, String name) {
    Row q = row(db.r(), accountId, name);
    return q.toQueue(depths(accountId, q.id()).get(q.id()));
  }

  /** All of an account's queues with their depths. */
  public List<Queue> listQueues(String accountId) {
    List<Row> rows = db.r().query(QUEUE_SELECT + " WHERE q.account_id = ? ORDER BY q.is_dead_letter, q.name",
        (rs, i) -> mapRow(rs), accountId);
    Map<String, QueueDepth> depths = depths(accountId, null);
    return rows.stream().map(q -> q.toQueue(depths.get(q.id()))).toList();
  }

  private Map<String, QueueDepth> depths(String accountId, String queueId) {
    long now = now();
    String sql = "SELECT m.queue_id,"
        + " COALESCE(SUM(m.visible_at <= ?), 0) AS available,"
        + " COALESCE(SUM(m.receipt IS NOT NULL AND m.visible_at > ?), 0) AS in_flight,"
        + " COALESCE(SUM(m.receipt IS NULL AND m.visible_at > ?), 0) AS delayed,"
        + " COUNT(*) AS total"
        + " FROM messages m JOIN queues q ON q.id = m.queue_id"
        + " WHERE q.account_id = ? AND m.expires_at > ?";
    List<Object> args = new ArrayList<>(List.of(now, now, now, accountId, now));
    if (queueId != null) {
      sql += " AND m.queue_id = ?";
      args.add(queueId);
    }
    Map<String, QueueDepth> out = new HashMap<>();
    db.r().query(sql + " GROUP BY m.queue_id", rs -> {
      out.put(rs.getString("queue_id"), new QueueDepth(
          rs.getLong("available"), rs.getLong("in_flight"), rs.getLong("delayed"), rs.getLong("total")));
    }, args.toArray());
    return out;
  }

  /** Changes a queue's settings. */
  public Queue updateQueue(String accountId, String planId, String name, UpdateQueueInput in) {
    Plan plan = Plans.get(planId);
    db.txRun(() -> {
      Row q = row(db.w(), accountId, name);
      Settings s = new Settings();
      s.visibilityMs = q.visibilityMs();
      s.retryDelayMs = q.retryDelayMs();
      s.retentionMs = q.retentionMs();
      s.maxAttempts = q.maxAttempts();
      s.apply(in.visibilityTimeoutSeconds(), in.retryDelaySeconds(), in.retentionSeconds(), in.maxAttempts(), plan);
      db.w().update("UPDATE queues SET visibility_timeout_ms = ?, max_attempts = ?, retry_delay_ms = ?, retention_ms = ? WHERE id = ?",
          s.visibilityMs, s.maxAttempts, s.retryDelayMs, s.retentionMs, q.id());
    });
    return getQueue(accountId, name);
  }

  /**
   * Deletes a queue and its messages. A dead-letter queue created for it, and
   * used by no other queue, is deleted with it.
   */
  public void deleteQueue(String accountId, String name) {
    db.txRun(() -> {
      Row q = row(db.w(), accountId, name);
      db.w().update("DELETE FROM queues WHERE id = ?", q.id());
      if (q.dlqId() != null) {
        db.w().update("DELETE FROM queues WHERE id = ? AND is_dead_letter = 1"
            + " AND NOT EXISTS (SELECT 1 FROM queues WHERE dead_letter_queue_id = ?)", q.dlqId(), q.dlqId());
      }
    });
  }

  // ---------------------------------------------------------------- messages

  private static String validate(int index, PublishInput m) {
    String prefix = index >= 0 ? "messages[" + index + "]." : "";
    JsonNode body = m.body();
    if (body == null || body.isNull() || body.isMissingNode()) {
      throw ApiException.invalid("%sbody is required", prefix);
    }
    String compact = body.toString();
    int size = compact.getBytes(StandardCharsets.UTF_8).length;
    if (size > MAX_MESSAGE_BYTES) {
      throw ApiException.invalid("%sbody is %d bytes; the limit is %d", prefix, size, MAX_MESSAGE_BYTES);
    }
    Map<String, String> attrs = m.attributes();
    if (attrs != null) {
      if (attrs.size() > MAX_ATTRIBUTES) throw ApiException.invalid("%sattributes: at most %d allowed", prefix, MAX_ATTRIBUTES);
      for (var e : attrs.entrySet()) {
        String v = e.getValue() == null ? "" : e.getValue();
        if (e.getKey().isEmpty() || utf8(e.getKey()) > 128 || utf8(v) > 1024) {
          throw ApiException.invalid("%sattributes: keys must be 1-128 bytes and values at most 1024 bytes", prefix);
        }
      }
    }
    long delay = m.delaySeconds() == null ? 0 : m.delaySeconds();
    if (delay < 0 || delay > MAX_DELAY.toSeconds()) {
      throw ApiException.invalid("%sdelay_seconds must be between 0 and %d", prefix, MAX_DELAY.toSeconds());
    }
    return compact;
  }

  private static int utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8).length;
  }

  private static String usagePeriod(long ms) {
    return PERIOD.format(Instant.ofEpochMilli(ms));
  }

  /**
   * Stores messages on a queue. They count toward the account's monthly
   * allowance; a batch that would exceed it fails and stores nothing.
   */
  public List<Published> publish(String accountId, String planId, String queue, List<PublishInput> msgs) {
    if (msgs == null || msgs.isEmpty()) throw ApiException.invalid("no messages to publish");
    if (msgs.size() > MAX_BATCH) throw ApiException.invalid("at most %d messages per request", MAX_BATCH);
    List<String> bodies = new ArrayList<>(msgs.size());
    for (int i = 0; i < msgs.size(); i++) {
      bodies.add(validate(msgs.size() == 1 ? -1 : i, msgs.get(i)));
    }
    Plan plan = Plans.get(planId);
    long now = now();
    List<Published> out = new ArrayList<>(msgs.size());
    String queueId = db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      String period = usagePeriod(now);
      List<Long> used = db.w().queryForList(
          "SELECT messages_published FROM usage WHERE account_id = ? AND period = ?", Long.class, accountId, period);
      long already = used.isEmpty() ? 0 : used.get(0);
      if (already + msgs.size() > plan.messagesPerMonth()) {
        throw ApiException.limitExceeded("the %s plan allows %d messages a month and %d have been published in %s",
            plan.name(), plan.messagesPerMonth(), already, period);
      }
      for (int i = 0; i < msgs.size(); i++) {
        PublishInput m = msgs.get(i);
        long visible = now + (m.delaySeconds() == null ? 0 : m.delaySeconds()) * 1000;
        String id = Ids.newId("msg");
        String attrs = m.attributes() == null || m.attributes().isEmpty() ? null : JSON.writeValueAsString(m.attributes());
        db.w().update("INSERT INTO messages (id, queue_id, body, attributes, visible_at, enqueued_at, expires_at)"
            + " VALUES (?,?,?,?,?,?,?)", id, q.id(), bodies.get(i), attrs, visible, now, now + q.retentionMs());
        out.add(new Published(id, Instant.ofEpochMilli(visible)));
      }
      db.w().update("INSERT INTO usage (account_id, period, messages_published) VALUES (?,?,?)"
          + " ON CONFLICT(account_id, period) DO UPDATE SET messages_published = messages_published + excluded.messages_published",
          accountId, period, msgs.size());
      bumpStats(q.id(), now, new Stat().published(msgs.size()));
      return q.id();
    });
    notifier.signal(queueId);
    return out;
  }

  /**
   * Tells a long-polling receive whether its caller is still there. Servlet
   * containers do not report clients that hang up, so the web layer probes
   * the connection; without these checks a message could be leased to a
   * client that is gone and stay hidden until its visibility timeout.
   */
  public interface Caller {
    /** A cheap check, made about once a second while waiting. */
    boolean stillWaiting();

    /** A thorough check, made just before leasing messages after a wait. */
    boolean confirm();

    Caller ALWAYS = new Caller() {
      @Override
      public boolean stillWaiting() {
        return true;
      }

      @Override
      public boolean confirm() {
        return true;
      }
    };
  }

  /**
   * Leases up to maxMessages available messages. Each stays hidden from other
   * consumers until its visibility timeout passes; acknowledge it before then or
   * it is delivered again. With a wait, long-polls until a message arrives or
   * the wait ends.
   */
  public List<Message> receive(String accountId, String queue, ReceiveInput in) {
    return receive(accountId, queue, in, Caller.ALWAYS);
  }

  /** {@link #receive(String, String, ReceiveInput)}, giving up when the caller goes away. */
  public List<Message> receive(String accountId, String queue, ReceiveInput in, Caller caller) {
    int max = in.maxMessages() <= 0 ? 1 : in.maxMessages();
    if (max > MAX_RECEIVE) throw ApiException.invalid("max_messages must be between 1 and %d", MAX_RECEIVE);
    Duration wait = in.waitTime() == null ? Duration.ZERO : in.waitTime();
    if (wait.isNegative() || wait.compareTo(MAX_WAIT) > 0) {
      throw ApiException.invalid("wait_seconds must be between 0 and %d", MAX_WAIT.toSeconds());
    }
    Duration vis = in.visibilityTimeout();
    if (vis != null && (vis.compareTo(Duration.ofSeconds(1)) < 0 || vis.compareTo(MAX_VISIBILITY_TIMEOUT) > 0)) {
      throw ApiException.invalid("visibility_timeout_seconds must be between 1 and %d", MAX_VISIBILITY_TIMEOUT.toSeconds());
    }
    String queueId = row(db.r(), accountId, queue).id();
    long deadline = System.nanoTime() + wait.toNanos();
    boolean waited = false;
    while (true) {
      var wake = notifier.waitFor(queueId);
      // The first try needs no check: the request has only just arrived.
      if (!waited || mayDeliver(queueId) && caller.confirm()) {
        List<Message> msgs = receiveOnce(accountId, queue, max, vis);
        if (!msgs.isEmpty() || wait.isZero()) return msgs;
      }
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) return List.of();
      // Delays and visibility timeouts also make messages available, and
      // nothing signals those, so re-check at least every second.
      try {
        wake.get(Math.min(remaining, TimeUnit.SECONDS.toNanos(1)), TimeUnit.NANOSECONDS);
      } catch (TimeoutException e) {
        // re-check
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return List.of();
      } catch (java.util.concurrent.ExecutionException e) {
        throw new IllegalStateException(e);
      }
      if (!caller.stillWaiting()) return List.of();
      waited = true;
    }
  }

  /** Whether a receive on the queue would find a message to lease or dead-letter. */
  private boolean mayDeliver(String queueId) {
    long now = now();
    return !db.r().queryForList(
        "SELECT 1 FROM messages WHERE queue_id = ? AND visible_at <= ? AND expires_at > ? LIMIT 1",
        Integer.class, queueId, now, now).isEmpty();
  }

  /**
   * Hands leased messages back, as if they had never been delivered: for a
   * response that could not be written because the client had gone.
   */
  public void release(String accountId, String queue, List<String> receipts) {
    if (receipts.isEmpty()) return;
    long now = now();
    String queueId = db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      for (String r : receipts) {
        db.w().update("UPDATE messages SET receipt = NULL, received_at = NULL, visible_at = ?,"
            + " attempts = MAX(attempts - 1, 0) WHERE queue_id = ? AND receipt = ?", now, q.id(), r);
      }
      return q.id();
    });
    notifier.signal(queueId);
  }

  private record Leased(long seq, Message message) {}

  private List<Message> receiveOnce(String accountId, String queue, int max, Duration visOverride) {
    long now = now();
    String[] signalDlq = {null};
    List<Leased> leased = db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      long vis = visOverride != null ? visOverride.toMillis() : q.visibilityMs();
      if (deadLetter(q, now, "visible_at <= ? AND attempts >= ?", now, q.maxAttempts()) > 0) {
        signalDlq[0] = q.dlqId();
      }
      List<Leased> got = db.w().query(
          "UPDATE messages SET receipt = 'rcpt_' || lower(hex(randomblob(16))), attempts = attempts + 1,"
              + " visible_at = ?, received_at = ?"
              + " WHERE seq IN (SELECT seq FROM messages WHERE queue_id = ? AND visible_at <= ? AND expires_at > ?"
              + " AND attempts < ? ORDER BY visible_at, seq LIMIT ?)"
              + " RETURNING seq, id, body, attributes, attempts, receipt, enqueued_at, visible_at",
          (rs, i) -> new Leased(rs.getLong("seq"), new Message(
              rs.getString("id"), rs.getString("body"), attrs(rs.getString("attributes")), rs.getInt("attempts"),
              rs.getString("receipt"), Instant.ofEpochMilli(rs.getLong("enqueued_at")),
              Instant.ofEpochMilli(rs.getLong("visible_at")))),
          now + vis, now, q.id(), now, now, q.maxAttempts(), max);
      if (!got.isEmpty()) bumpStats(q.id(), now, new Stat().delivered(got.size()));
      return got;
    });
    if (signalDlq[0] != null) notifier.signal(signalDlq[0]);
    return leased.stream().sorted(Comparator.comparingLong(Leased::seq)).map(Leased::message).toList();
  }

  private static Map<String, String> attrs(String json) {
    if (json == null) return new LinkedHashMap<>();
    try {
      return JSON.readValue(json, ATTRS);
    } catch (RuntimeException e) {
      return new LinkedHashMap<>();
    }
  }

  /**
   * Moves the queue's messages matching cond to its dead-letter queue, or
   * deletes them if it has none. Must run inside a write transaction.
   */
  private int deadLetter(Row q, long now, String cond, Object... args) {
    int n;
    if (q.dlqId() != null) {
      List<Object> all = new ArrayList<>(List.of(q.dlqId(), q.id(), now, now, q.dlqId(), q.id()));
      all.addAll(List.of(args));
      n = db.w().update("UPDATE messages SET queue_id = ?, source_queue_id = ?, attempts = 0, receipt = NULL,"
          + " received_at = NULL, visible_at = ?, expires_at = ? + (SELECT retention_ms FROM queues WHERE id = ?)"
          + " WHERE queue_id = ? AND " + cond, all.toArray());
    } else {
      List<Object> all = new ArrayList<>(List.of(q.id()));
      all.addAll(List.of(args));
      n = db.w().update("DELETE FROM messages WHERE queue_id = ? AND " + cond, all.toArray());
    }
    if (n > 0) {
      bumpStats(q.id(), now, new Stat().deadLettered(n));
      if (q.dlqId() != null) bumpStats(q.dlqId(), now, new Stat().published(n));
    }
    return n;
  }

  /** Acknowledges messages, deleting them. A receipt is valid until the message is delivered again. */
  public AckResult ack(String accountId, String queue, List<String> receipts) {
    if (receipts == null || receipts.isEmpty()) throw ApiException.invalid("no receipts given");
    if (receipts.size() > MAX_RECEIVE) throw ApiException.invalid("at most %d receipts per request", MAX_RECEIVE);
    long now = now();
    return db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      List<String> notFound = new ArrayList<>();
      int acked = 0;
      long latency = 0;
      for (String r : receipts) {
        List<Long> got = db.w().query("DELETE FROM messages WHERE queue_id = ? AND receipt = ? RETURNING received_at",
            (rs, i) -> {
              long v = rs.getLong(1);
              return rs.wasNull() ? null : v;
            }, q.id(), r);
        if (got.isEmpty()) {
          notFound.add(r);
          continue;
        }
        acked++;
        if (got.get(0) != null) latency += now - got.get(0);
      }
      if (acked > 0) bumpStats(q.id(), now, new Stat().acked(acked).latency(latency, acked));
      return new AckResult(acked, notFound);
    });
  }

  /**
   * Reports that processing failed. The message is retried after delay (or the
   * queue's exponential backoff when delay is null), or dead-lettered once it
   * has used all its attempts.
   */
  public NackResult nack(String accountId, String queue, String receipt, Duration delay, String reason) {
    if (delay != null && (delay.isNegative() || delay.compareTo(MAX_DELAY) > 0)) {
      throw ApiException.invalid("delay_seconds must be between 0 and %d", MAX_DELAY.toSeconds());
    }
    String why = reason == null || reason.isEmpty() ? null : reason.length() > 2048 ? reason.substring(0, 2048) : reason;
    long now = now();
    String[] signal = {null};
    NackResult res = db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      List<long[]> found = db.w().query("SELECT seq, attempts FROM messages WHERE queue_id = ? AND receipt = ?",
          (rs, i) -> new long[] {rs.getLong(1), rs.getLong(2)}, q.id(), receipt);
      if (found.isEmpty()) {
        throw ApiException.notFound("receipt not found: the message was acknowledged, re-delivered or removed");
      }
      long seq = found.get(0)[0];
      int attempts = (int) found.get(0)[1];
      if (attempts >= q.maxAttempts()) {
        db.w().update("UPDATE messages SET last_error = ? WHERE seq = ?", why, seq);
        deadLetter(q, now, "seq = ?", seq);
        if (q.dlqId() != null) {
          signal[0] = q.dlqId();
          return new NackResult("dead_lettered", null);
        }
        return new NackResult("discarded", null);
      }
      Duration wait = delay != null ? delay : backoff(Duration.ofMillis(q.retryDelayMs()), attempts);
      long retryAt = now + wait.toMillis();
      db.w().update("UPDATE messages SET receipt = NULL, received_at = NULL, visible_at = ?, last_error = ? WHERE seq = ?",
          retryAt, why, seq);
      if (wait.isZero()) signal[0] = q.id();
      bumpStats(q.id(), now, new Stat().retried(1));
      return new NackResult("retrying", Instant.ofEpochMilli(retryAt));
    });
    if (signal[0] != null) notifier.signal(signal[0]);
    return res;
  }

  /** base × 2^(attempt-1), capped at {@link #MAX_RETRY_DELAY}. */
  static Duration backoff(Duration base, int attempt) {
    Duration d = base;
    for (int i = 1; i < attempt && d.compareTo(MAX_RETRY_DELAY) < 0; i++) d = d.multipliedBy(2);
    return d.compareTo(MAX_RETRY_DELAY) > 0 ? MAX_RETRY_DELAY : d;
  }

  /** Keeps an in-flight message hidden for timeout more, counted from now. */
  public Instant extend(String accountId, String queue, String receipt, Duration timeout) {
    if (timeout == null || timeout.compareTo(Duration.ofSeconds(1)) < 0 || timeout.compareTo(MAX_VISIBILITY_TIMEOUT) > 0) {
      throw ApiException.invalid("visibility_timeout_seconds must be between 1 and %d", MAX_VISIBILITY_TIMEOUT.toSeconds());
    }
    long now = now();
    long until = now + timeout.toMillis();
    db.txRun(() -> {
      Row q = row(db.w(), accountId, queue);
      int n = db.w().update("UPDATE messages SET visible_at = ? WHERE queue_id = ? AND receipt = ? AND visible_at > ?",
          until, q.id(), receipt, now);
      if (n == 0) throw ApiException.notFound("receipt not found or its visibility timeout has already passed");
    });
    return Instant.ofEpochMilli(until);
  }

  /** Lists a queue's oldest messages without leasing them. */
  public List<PeekedMessage> peek(String accountId, String queue, int limit) {
    if (limit <= 0 || limit > 100) limit = 50;
    Row q = row(db.r(), accountId, queue);
    long now = now();
    return db.r().query("SELECT m.id, m.body, m.attributes, m.attempts, m.visible_at, m.receipt IS NOT NULL AS leased,"
            + " m.enqueued_at, m.last_error, s.name AS source FROM messages m LEFT JOIN queues s ON s.id = m.source_queue_id"
            + " WHERE m.queue_id = ? AND m.expires_at > ? ORDER BY m.seq LIMIT ?",
        (rs, i) -> {
          long vis = rs.getLong("visible_at");
          String state = vis <= now ? "available" : rs.getInt("leased") != 0 ? "in_flight" : "delayed";
          return new PeekedMessage(rs.getString("id"), rs.getString("body"), attrs(rs.getString("attributes")), state,
              rs.getInt("attempts"), Instant.ofEpochMilli(rs.getLong("enqueued_at")), Instant.ofEpochMilli(vis),
              rs.getString("last_error"), rs.getString("source"));
        },
        q.id(), now, limit);
  }

  /** Deletes every message on a queue and returns how many. */
  public long purge(String accountId, String queue) {
    return db.tx(() -> (long) db.w().update("DELETE FROM messages WHERE queue_id = ?", row(db.w(), accountId, queue).id()));
  }

  /**
   * Moves a dead-letter queue's messages back to the queues they failed on,
   * with their attempts reset. Messages being processed are skipped.
   */
  public long redrive(String accountId, String queue) {
    List<String> sources = new ArrayList<>();
    long moved = db.tx(() -> {
      Row q = row(db.w(), accountId, queue);
      long now = now();
      sources.addAll(db.w().queryForList("SELECT DISTINCT source_queue_id FROM messages WHERE queue_id = ?"
          + " AND source_queue_id IN (SELECT id FROM queues WHERE account_id = ?)", String.class, q.id(), accountId));
      return (long) db.w().update("UPDATE messages SET queue_id = source_queue_id, source_queue_id = NULL, attempts = 0,"
              + " receipt = NULL, received_at = NULL, visible_at = ?, last_error = NULL,"
              + " expires_at = ? + (SELECT retention_ms FROM queues s WHERE s.id = messages.source_queue_id)"
              + " WHERE queue_id = ? AND source_queue_id IN (SELECT id FROM queues WHERE account_id = ?)"
              + " AND NOT (receipt IS NOT NULL AND visible_at > ?)",
          now, now, q.id(), accountId, now);
    });
    sources.forEach(notifier::signal);
    return moved;
  }

  // ---------------------------------------------------------------- metrics

  private static final class Stat {
    long published, delivered, acked, retried, deadLettered, latencySum, latencyCount;

    Stat published(long n) { published = n; return this; }
    Stat delivered(long n) { delivered = n; return this; }
    Stat acked(long n) { acked = n; return this; }
    Stat retried(long n) { retried = n; return this; }
    Stat deadLettered(long n) { deadLettered = n; return this; }
    Stat latency(long sum, long count) { latencySum = sum; latencyCount = count; return this; }
  }

  private void bumpStats(String queueId, long nowMs, Stat d) {
    db.w().update("INSERT INTO queue_stats (queue_id, minute, published, delivered, acked, retried, dead_lettered,"
            + " latency_ms_sum, latency_count) VALUES (?,?,?,?,?,?,?,?,?)"
            + " ON CONFLICT(queue_id, minute) DO UPDATE SET published = published + excluded.published,"
            + " delivered = delivered + excluded.delivered, acked = acked + excluded.acked,"
            + " retried = retried + excluded.retried, dead_lettered = dead_lettered + excluded.dead_lettered,"
            + " latency_ms_sum = latency_ms_sum + excluded.latency_ms_sum, latency_count = latency_count + excluded.latency_count",
        queueId, nowMs / 60000 * 60000, d.published, d.delivered, d.acked, d.retried, d.deadLettered, d.latencySum, d.latencyCount);
  }

  /** One minute of a queue's activity. avgProcessingMs is null when nothing was acknowledged. */
  public record MetricPoint(
      Instant time, long published, long delivered, long acked, long retried, long deadLettered, Long avgProcessingMs) {}

  /** A queue's recent activity and current state. */
  public record Metrics(
      String queue,
      int windowMinutes,
      List<MetricPoint> series,
      MetricPoint totals,
      QueueDepth depth,
      Long oldestAvailableAgeSeconds) {}

  /** Per-minute activity for the last {@code minutes} minutes (1-1440, default 60). */
  public Metrics metrics(String accountId, String queue, int minutes) {
    if (minutes <= 0 || minutes > 1440) minutes = 60;
    Queue q = getQueue(accountId, queue);
    long now = now();
    long end = now / 60000 * 60000;
    long start = end - (long) (minutes - 1) * 60000;
    MetricPoint[] series = new MetricPoint[minutes];
    for (int i = 0; i < minutes; i++) {
      series[i] = new MetricPoint(Instant.ofEpochMilli(start + i * 60000L), 0, 0, 0, 0, 0, null);
    }
    long[] t = new long[7]; // published, delivered, acked, retried, deadLettered, latencySum, latencyCount
    final int window = minutes;
    db.r().query("SELECT minute, published, delivered, acked, retried, dead_lettered, latency_ms_sum, latency_count"
            + " FROM queue_stats WHERE queue_id = ? AND minute >= ? ORDER BY minute",
        rs -> {
          int i = (int) ((rs.getLong("minute") - start) / 60000);
          if (i < 0 || i >= window) return;
          long ls = rs.getLong("latency_ms_sum"), lc = rs.getLong("latency_count");
          MetricPoint p = new MetricPoint(series[i].time(), rs.getLong("published"), rs.getLong("delivered"),
              rs.getLong("acked"), rs.getLong("retried"), rs.getLong("dead_lettered"), lc > 0 ? ls / lc : null);
          series[i] = p;
          t[0] += p.published();
          t[1] += p.delivered();
          t[2] += p.acked();
          t[3] += p.retried();
          t[4] += p.deadLettered();
          t[5] += ls;
          t[6] += lc;
        },
        q.id(), start);
    MetricPoint totals = new MetricPoint(Instant.ofEpochMilli(start), t[0], t[1], t[2], t[3], t[4], t[6] > 0 ? t[5] / t[6] : null);
    List<Long> oldest = db.r().query(
        "SELECT MIN(enqueued_at) FROM messages WHERE queue_id = ? AND visible_at <= ? AND expires_at > ?",
        (rs, i) -> {
          long v = rs.getLong(1);
          return rs.wasNull() ? null : v;
        },
        q.id(), now, now);
    Long age = oldest.isEmpty() || oldest.get(0) == null ? null : (now - oldest.get(0)) / 1000;
    return new Metrics(q.name(), minutes, List.of(series), totals, q.depth(), age);
  }

  /** An account's consumption against its plan this month. */
  public record Usage(String period, Plan plan, long messagesPublished, int queues, long storedMessages, long storedBytes) {}

  public Usage usage(String accountId, String planId) {
    long now = now();
    String period = usagePeriod(now);
    List<Long> used = db.r().queryForList(
        "SELECT messages_published FROM usage WHERE account_id = ? AND period = ?", Long.class, accountId, period);
    Integer queues = db.r().queryForObject(
        "SELECT COUNT(*) FROM queues WHERE account_id = ? AND is_dead_letter = 0", Integer.class, accountId);
    long[] stored = db.r().queryForObject(
        "SELECT COUNT(*), COALESCE(SUM(LENGTH(m.body) + COALESCE(LENGTH(m.attributes), 0)), 0)"
            + " FROM messages m JOIN queues q ON q.id = m.queue_id WHERE q.account_id = ? AND m.expires_at > ?",
        (rs, i) -> new long[] {rs.getLong(1), rs.getLong(2)}, accountId, now);
    return new Usage(period, Plans.get(planId), used.isEmpty() ? 0 : used.get(0), queues == null ? 0 : queues,
        stored[0], stored[1]);
  }

  /**
   * Periodic maintenance: deletes messages past their retention, dead-letters
   * messages whose last attempt timed out, and drops metrics older than 8 days.
   */
  public void sweep() {
    long now = now();
    db.w().update("DELETE FROM messages WHERE seq IN (SELECT seq FROM messages WHERE expires_at <= ? LIMIT 10000)", now);
    List<String[]> exhausted = db.r().query(
        "SELECT DISTINCT q.account_id, q.name FROM messages m JOIN queues q ON q.id = m.queue_id"
            + " WHERE m.visible_at <= ? AND m.attempts >= q.max_attempts LIMIT 1000",
        (rs, i) -> new String[] {rs.getString(1), rs.getString(2)}, now);
    for (String[] ref : exhausted) {
      try {
        String dlq = db.tx(() -> {
          Row q = row(db.w(), ref[0], ref[1]);
          return deadLetter(q, now, "visible_at <= ? AND attempts >= ?", now, q.maxAttempts()) > 0 ? q.dlqId() : null;
        });
        if (dlq != null) notifier.signal(dlq);
      } catch (RuntimeException e) {
        log.warn("sweep: dead-lettering failed for queue {}: {}", ref[1], e.getMessage());
      }
    }
    db.w().update("DELETE FROM queue_stats WHERE minute < ?", now - Duration.ofDays(8).toMillis());
  }
}
