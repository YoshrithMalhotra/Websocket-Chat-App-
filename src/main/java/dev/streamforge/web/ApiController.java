package dev.streamforge.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import dev.streamforge.Settings;
import dev.streamforge.accounts.AccountService;
import dev.streamforge.accounts.AccountService.Account;
import dev.streamforge.broker.Broker;
import dev.streamforge.broker.Broker.CreateQueueInput;
import dev.streamforge.broker.Broker.PublishInput;
import dev.streamforge.broker.Broker.UpdateQueueInput;
import dev.streamforge.support.ApiException;
import dev.streamforge.support.Plans;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** StreamForge's HTTP API. See docs/API.md. */
@RestController
public class ApiController {
  private final AccountService accounts;
  private final Broker broker;
  private final Auth auth;
  private final Settings settings;
  private final ObjectMapper json;

  public ApiController(AccountService accounts, Broker broker, Auth auth, Settings settings, ObjectMapper json) {
    this.accounts = accounts;
    this.broker = broker;
    this.auth = auth;
    this.settings = settings;
    this.json = json;
  }

  @Auth.Public
  @GetMapping("/healthz")
  Map<String, String> health() {
    return Map.of("status", "ok");
  }

  @Auth.Public
  @GetMapping("/v1/plans")
  Map<String, Object> plans() {
    return Map.of("plans", Plans.ALL);
  }

  // ---------------------------------------------------------------- auth

  record Credentials(String email, String password) {}

  @Auth.Public
  @PostMapping("/v1/auth/signup")
  @ResponseStatus(HttpStatus.CREATED)
  Map<String, Object> signup(HttpServletRequest req, HttpServletResponse res, @RequestBody Credentials in) {
    if (!settings.allowSignups()) throw ApiException.forbidden("sign-ups are closed");
    auth.checkAuthRate(req);
    Account a = accounts.signUp(in.email(), in.password());
    startSession(res, a);
    return Map.of("account", a);
  }

  @Auth.Public
  @PostMapping("/v1/auth/login")
  Map<String, Object> login(HttpServletRequest req, HttpServletResponse res, @RequestBody Credentials in) {
    auth.checkAuthRate(req);
    Account a = accounts.login(in.email(), in.password());
    startSession(res, a);
    return Map.of("account", a);
  }

  private void startSession(HttpServletResponse res, Account a) {
    AccountService.Session s = accounts.createSession(a.id());
    auth.setSessionCookie(res, s, AccountService.SESSION_TTL);
  }

  @Auth.Public
  @PostMapping("/v1/auth/logout")
  ResponseEntity<Void> logout(HttpServletRequest req, HttpServletResponse res) {
    String token = Auth.sessionToken(req);
    if (token != null) accounts.deleteSession(token);
    auth.clearSessionCookie(res);
    return ResponseEntity.noContent().build();
  }

  // ---------------------------------------------------------------- account

  @GetMapping("/v1/account")
  Map<String, Object> account(Account a) {
    return Map.of("account", a, "usage", broker.usage(a.id(), a.plan()));
  }

  @GetMapping("/v1/usage")
  Broker.Usage usage(Account a) {
    return broker.usage(a.id(), a.plan());
  }

  record PasswordChange(String currentPassword, String newPassword) {}

  @Auth.SessionOnly
  @PostMapping("/v1/account/password")
  ResponseEntity<Void> changePassword(Account a, HttpServletRequest req, @RequestBody PasswordChange in) {
    auth.checkAuthRate(req);
    accounts.changePassword(a.id(), in.currentPassword(), in.newPassword(), Auth.sessionToken(req));
    return ResponseEntity.noContent().build();
  }

  record PasswordConfirmation(String password) {}

  @Auth.SessionOnly
  @DeleteMapping("/v1/account")
  ResponseEntity<Void> deleteAccount(
      Account a, HttpServletRequest req, HttpServletResponse res, @RequestBody PasswordConfirmation in) {
    auth.checkAuthRate(req);
    accounts.delete(a.id(), in.password());
    auth.clearSessionCookie(res);
    return ResponseEntity.noContent().build();
  }

  // ---------------------------------------------------------------- keys

  @Auth.SessionOnly
  @GetMapping("/v1/keys")
  Map<String, Object> keys(Account a) {
    return Map.of("keys", accounts.listKeys(a.id()));
  }

  record KeyRequest(String name) {}

  @Auth.SessionOnly
  @PostMapping("/v1/keys")
  @ResponseStatus(HttpStatus.CREATED)
  AccountService.NewKey createKey(Account a, @RequestBody KeyRequest in) {
    return accounts.createKey(a.id(), in.name());
  }

  @Auth.SessionOnly
  @DeleteMapping("/v1/keys/{id}")
  ResponseEntity<Void> revokeKey(Account a, @PathVariable String id) {
    accounts.revokeKey(a.id(), id);
    return ResponseEntity.noContent().build();
  }

  // ---------------------------------------------------------------- queues

  @GetMapping("/v1/queues")
  Map<String, Object> queues(Account a) {
    return Map.of("queues", broker.listQueues(a.id()));
  }

  @PostMapping("/v1/queues")
  @ResponseStatus(HttpStatus.CREATED)
  Broker.Queue createQueue(Account a, @RequestBody CreateQueueInput in) {
    return broker.createQueue(a.id(), a.plan(), in);
  }

  @GetMapping("/v1/queues/{name}")
  Broker.Queue queue(Account a, @PathVariable String name) {
    return broker.getQueue(a.id(), name);
  }

  @PatchMapping("/v1/queues/{name}")
  Broker.Queue updateQueue(Account a, @PathVariable String name, @RequestBody UpdateQueueInput in) {
    return broker.updateQueue(a.id(), a.plan(), name, in);
  }

  @DeleteMapping("/v1/queues/{name}")
  ResponseEntity<Void> deleteQueue(Account a, @PathVariable String name) {
    broker.deleteQueue(a.id(), name);
    return ResponseEntity.noContent().build();
  }

  // ---------------------------------------------------------------- messages

  /** One message inline, or a batch in {@code messages}. */
  record PublishRequest(
      JsonNode body, Map<String, String> attributes, Long delaySeconds, List<PublishInput> messages) {}

  @PostMapping("/v1/queues/{name}/messages")
  @ResponseStatus(HttpStatus.CREATED)
  Map<String, Object> publish(Account a, @PathVariable String name, @RequestBody PublishRequest in) {
    List<PublishInput> msgs = in.messages() == null ? new ArrayList<>() : in.messages();
    if (in.body() != null) {
      if (!msgs.isEmpty()) throw ApiException.invalid("send either body or messages, not both");
      msgs = List.of(new PublishInput(in.body(), in.attributes(), in.delaySeconds()));
    }
    return Map.of("messages", broker.publish(a.id(), a.plan(), name, msgs));
  }

  @GetMapping("/v1/queues/{name}/messages")
  Map<String, Object> peek(Account a, @PathVariable String name, @RequestParam(required = false) String limit) {
    return Map.of("messages", broker.peek(a.id(), name, atoi(limit)));
  }

  record ReceiveRequest(Integer maxMessages, Double waitSeconds, Long visibilityTimeoutSeconds) {}

  @PostMapping("/v1/queues/{name}/receive")
  void receive(Account a, @PathVariable String name, @RequestBody(required = false) ReceiveRequest in,
      HttpServletResponse res) throws IOException {
    if (in == null) in = new ReceiveRequest(null, null, null);
    Duration wait = in.waitSeconds() == null ? Duration.ZERO : seconds(in.waitSeconds());
    Duration vis = in.visibilityTimeoutSeconds() == null ? null : Duration.ofSeconds(in.visibilityTimeoutSeconds());
    int max = in.maxMessages() == null ? 0 : in.maxMessages();
    LongPoll poll = new LongPoll(res);
    List<Broker.Message> msgs;
    try {
      msgs = broker.receive(a.id(), name, new Broker.ReceiveInput(max, wait, vis), poll);
    } catch (ApiException e) {
      if (!poll.started()) throw e;
      msgs = List.of(); // e.g. the queue was deleted during the wait; the next call reports it
    }
    if (!poll.started()) {
      res.setStatus(HttpServletResponse.SC_OK);
      res.setContentType("application/json");
    }
    byte[] body = json.writeValueAsBytes(Map.of("messages", msgs));
    try {
      var out = res.getOutputStream();
      out.write(body);
      out.flush();
    } catch (IOException e) {
      // The client hung up: hand the messages straight back rather than
      // leave them hidden until their visibility timeout.
      broker.release(a.id(), name, msgs.stream().map(Broker.Message::receipt).toList());
    }
  }

  record AckRequest(String receipt, List<String> receipts) {}

  @PostMapping("/v1/queues/{name}/ack")
  Broker.AckResult ack(Account a, @PathVariable String name, @RequestBody AckRequest in) {
    List<String> receipts = in.receipts() == null ? new ArrayList<>() : new ArrayList<>(in.receipts());
    if (in.receipt() != null && !in.receipt().isEmpty()) receipts.add(in.receipt());
    return broker.ack(a.id(), name, receipts);
  }

  record NackRequest(String receipt, Double delaySeconds, String error) {}

  @PostMapping("/v1/queues/{name}/nack")
  Broker.NackResult nack(Account a, @PathVariable String name, @RequestBody NackRequest in) {
    if (in.receipt() == null || in.receipt().isEmpty()) throw ApiException.invalid("receipt is required");
    Duration delay = in.delaySeconds() == null ? null : seconds(in.delaySeconds());
    return broker.nack(a.id(), name, in.receipt(), delay, in.error());
  }

  record ExtendRequest(String receipt, Long visibilityTimeoutSeconds) {}

  @JsonInclude(JsonInclude.Include.ALWAYS)
  record Extended(Instant visibleUntil) {}

  @PostMapping("/v1/queues/{name}/extend")
  Extended extend(Account a, @PathVariable String name, @RequestBody ExtendRequest in) {
    if (in.receipt() == null || in.receipt().isEmpty()) throw ApiException.invalid("receipt is required");
    long secs = in.visibilityTimeoutSeconds() == null ? 0 : in.visibilityTimeoutSeconds();
    return new Extended(broker.extend(a.id(), name, in.receipt(), Duration.ofSeconds(secs)));
  }

  @PostMapping("/v1/queues/{name}/purge")
  Map<String, Object> purge(Account a, @PathVariable String name) {
    return Map.of("deleted", broker.purge(a.id(), name));
  }

  @PostMapping("/v1/queues/{name}/redrive")
  Map<String, Object> redrive(Account a, @PathVariable String name) {
    return Map.of("moved", broker.redrive(a.id(), name));
  }

  @GetMapping("/v1/queues/{name}/metrics")
  Broker.Metrics metrics(Account a, @PathVariable String name, @RequestParam(required = false) String minutes) {
    return broker.metrics(a.id(), name, atoi(minutes));
  }

  // ---------------------------------------------------------------- helpers

  private static Duration seconds(double s) {
    if (Double.isNaN(s) || Double.isInfinite(s)) throw ApiException.invalid("invalid number of seconds");
    return Duration.ofNanos((long) (s * 1e9));
  }

  /** Parses a query number; anything invalid is 0, which means "the default". */
  private static int atoi(String s) {
    if (s == null) return 0;
    try {
      return Integer.parseInt(s.trim());
    } catch (NumberFormatException e) {
      return 0;
    }
  }
}
