package dev.streamforge.web;

import static org.assertj.core.api.Assertions.assertThat;

import dev.streamforge.accounts.Passwords;
import java.net.CookieManager;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The HTTP API end to end, over real HTTP. Each test gets a fresh server and database. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "STREAMFORGE_DB=target/test-data/${random.uuid}.db")
@DirtiesContext(classMode = DirtiesContext.ClassMode.BEFORE_EACH_TEST_METHOD)
class ApiTest {
  static {
    Passwords.iterations = 1000; // keep the suite fast
  }

  private static final JsonMapper JSON = JsonMapper.builder().build();

  @LocalServerPort int port;

  record Res(int status, JsonNode json, String text, HttpResponse<String> raw) {}

  /** A dashboard user with a cookie jar. */
  class Browser {
    final HttpClient http = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();

    Res call(String method, String path, Object body, boolean csrf) throws Exception {
      HttpRequest.Builder req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
          .method(method, body == null
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
      if (csrf) req.header("X-StreamForge-Client", "dashboard");
      return send(http, req.build());
    }
  }

  private static Res send(HttpClient http, HttpRequest req) throws Exception {
    HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
    JsonNode json = null;
    try {
      json = r.body().isEmpty() ? null : JSON.readTree(r.body());
    } catch (RuntimeException notJson) {
      // pages and assets
    }
    return new Res(r.statusCode(), json, r.body(), r);
  }

  private Res withKey(String key, String method, String path, String body) throws Exception {
    HttpRequest.Builder req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
        .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
    if (key != null) req.header("Authorization", "Bearer " + key);
    return send(HttpClient.newHttpClient(), req.build());
  }

  private static Map<String, String> creds(String email, String password) {
    return Map.of("email", email, "password", password);
  }

  private static final String PASSWORD = "correct horse battery";

  private record Signed(Browser browser, String secret) {}

  private Signed signupWithKey(String email) throws Exception {
    Browser b = new Browser();
    assertThat(b.call("POST", "/v1/auth/signup", creds(email, PASSWORD), false).status()).isEqualTo(201);
    Res key = b.call("POST", "/v1/keys", Map.of("name", "ci"), true);
    assertThat(key.status()).isEqualTo(201);
    return new Signed(b, key.json().get("secret").asString());
  }

  @Test
  void authFlow() throws Exception {
    Browser b = new Browser();
    assertThat(b.call("GET", "/v1/account", null, false).status()).isEqualTo(401);
    assertThat(b.call("POST", "/v1/auth/signup", creds("nope", PASSWORD), false).status()).isEqualTo(400);
    assertThat(b.call("POST", "/v1/auth/signup", creds("dev@example.com", "short"), false).status()).isEqualTo(400);
    Res signup = b.call("POST", "/v1/auth/signup", creds("dev@example.com", PASSWORD), false);
    assertThat(signup.status()).isEqualTo(201);
    String cookie = signup.raw().headers().firstValue("Set-Cookie").orElseThrow();
    assertThat(cookie).startsWith("sf_session=sfs_").contains("HttpOnly", "SameSite=Lax", "Path=/");

    Res acct = b.call("GET", "/v1/account", null, false);
    assertThat(acct.status()).isEqualTo(200);
    assertThat(acct.json().at("/account/plan").asString()).isEqualTo("free");
    assertThat(acct.json().at("/usage/plan/max_queues").asInt()).isEqualTo(10);

    // Session writes need the CSRF header.
    assertThat(b.call("POST", "/v1/queues", Map.of("name", "jobs"), false).status()).isEqualTo(403);
    assertThat(b.call("POST", "/v1/queues", Map.of("name", "jobs"), true).status()).isEqualTo(201);
    assertThat(b.call("POST", "/v1/auth/logout", null, false).status()).isEqualTo(204);
    assertThat(b.call("GET", "/v1/account", null, false).status()).isEqualTo(401);

    Browser b2 = new Browser();
    assertThat(b2.call("POST", "/v1/auth/login", creds("dev@example.com", "wrong password!"), false).status())
        .isEqualTo(401);
    assertThat(b2.call("POST", "/v1/auth/login", creds("DEV@example.com", PASSWORD), false).status()).isEqualTo(200);
    assertThat(b2.call("POST", "/v1/auth/signup", creds("dev@example.com", PASSWORD), false).status()).isEqualTo(409);
  }

  @Test
  void authAttemptsAreRateLimited() throws Exception {
    Browser b = new Browser();
    int last = 0;
    for (int i = 0; i < 11; i++) last = b.call("POST", "/v1/auth/login", creds("x@example.com", PASSWORD), false).status();
    assertThat(last).isEqualTo(429);
  }

  @Test
  void apiKeys() throws Exception {
    Signed s = signupWithKey("dev@example.com");
    assertThat(s.secret()).startsWith("sf_live_");
    assertThat(withKey(s.secret(), "GET", "/v1/queues", null).status()).isEqualTo(200);
    assertThat(withKey(s.secret(), "GET", "/v1/keys", null).status()).as("keys must not manage keys").isEqualTo(403);

    JsonNode keys = s.browser().call("GET", "/v1/keys", null, false).json().get("keys");
    assertThat(keys).hasSize(1);
    assertThat(keys.get(0).get("last_used_at").isNull()).isFalse();
    String id = keys.get(0).get("id").asString();
    assertThat(s.browser().call("DELETE", "/v1/keys/" + id, null, true).status()).isEqualTo(204);
    assertThat(withKey(s.secret(), "GET", "/v1/queues", null).status()).as("revoked key").isEqualTo(401);
  }

  @Test
  void messagesOverHttp() throws Exception {
    String key = signupWithKey("dev@example.com").secret();
    assertThat(withKey(key, "POST", "/v1/queues", "{\"name\":\"orders\",\"max_attempts\":2}").status()).isEqualTo(201);
    Res pub = withKey(key, "POST", "/v1/queues/orders/messages",
        "{\"messages\":[{\"body\":{\"id\":1}},{\"body\":{\"id\":2},\"attributes\":{\"k\":\"v\"},\"delay_seconds\":0}]}");
    assertThat(pub.status()).isEqualTo(201);
    assertThat(pub.json().get("messages")).hasSize(2);

    Res got = withKey(key, "POST", "/v1/queues/orders/receive", "{\"max_messages\":10,\"wait_seconds\":0.5}");
    JsonNode msgs = got.json().get("messages");
    assertThat(msgs).hasSize(2);
    assertThat(msgs.get(1).get("attributes").get("k").asString()).isEqualTo("v");
    assertThat(msgs.get(0).get("attempt").asInt()).isEqualTo(1);
    String r0 = msgs.get(0).get("receipt").asString();
    String r1 = msgs.get(1).get("receipt").asString();

    Res ext = withKey(key, "POST", "/v1/queues/orders/extend", "{\"receipt\":\"" + r0 + "\",\"visibility_timeout_seconds\":60}");
    assertThat(ext.status()).isEqualTo(200);
    assertThat(ext.json().get("visible_until").asString()).endsWith("Z");

    Res nack = withKey(key, "POST", "/v1/queues/orders/nack", "{\"receipt\":\"" + r1 + "\",\"delay_seconds\":0,\"error\":\"boom\"}");
    assertThat(nack.json().get("status").asString()).isEqualTo("retrying");
    assertThat(nack.json().has("retry_at")).isTrue();

    Res ack = withKey(key, "POST", "/v1/queues/orders/ack", "{\"receipts\":[\"" + r0 + "\"],\"receipt\":\"rcpt_x\"}");
    assertThat(ack.json().get("acked").asInt()).isEqualTo(1);
    assertThat(ack.json().get("not_found").get(0).asString()).isEqualTo("rcpt_x");

    // The retried message fails again and goes to the dead-letter queue.
    String r2 = withKey(key, "POST", "/v1/queues/orders/receive", "{}").json().at("/messages/0/receipt").asString();
    Res dead = withKey(key, "POST", "/v1/queues/orders/nack", "{\"receipt\":\"" + r2 + "\"}");
    assertThat(dead.json().get("status").asString()).isEqualTo("dead_lettered");
    assertThat(dead.json().has("retry_at")).isFalse();

    Res peek = withKey(key, "GET", "/v1/queues/orders-dlq/messages?limit=5", null);
    assertThat(peek.json().at("/messages/0/source_queue").asString()).isEqualTo("orders");
    assertThat(peek.json().at("/messages/0/body/id").asInt()).isEqualTo(2);
    assertThat(withKey(key, "POST", "/v1/queues/orders-dlq/redrive", null).json().get("moved").asInt()).isEqualTo(1);
    assertThat(withKey(key, "POST", "/v1/queues/orders/purge", null).json().get("deleted").asInt()).isEqualTo(1);

    Res patched = withKey(key, "PATCH", "/v1/queues/orders", "{\"visibility_timeout_seconds\":90}");
    assertThat(patched.json().get("visibility_timeout_seconds").asInt()).isEqualTo(90);
    assertThat(withKey(key, "GET", "/v1/queues", null).json().get("queues")).hasSize(2);
    assertThat(withKey(key, "GET", "/v1/usage", null).json().get("messages_published").asInt())
        .as("dead-lettering and redrive are not publishes").isEqualTo(2);
    assertThat(withKey(key, "DELETE", "/v1/queues/orders", null).status()).isEqualTo(204);
    assertThat(withKey(key, "GET", "/v1/queues", null).json().get("queues")).isEmpty();
  }

  @Test
  void errorsAndStatic() throws Exception {
    String key = signupWithKey("dev@example.com").secret();
    Res typo = withKey(key, "POST", "/v1/queues", "{\"name\":\"jobs\",\"typo\":1}");
    assertThat(typo.status()).isEqualTo(400);
    assertThat(typo.text()).contains("typo");
    assertThat(withKey(key, "POST", "/v1/queues", "{\"name\":\"jobs\"}").status()).isEqualTo(201);
    assertThat(withKey(key, "POST", "/v1/queues/jobs/messages", "{\"body\":{\"a\":1},\"messages\":[{\"body\":1}]}").status())
        .isEqualTo(400);
    Res pub = withKey(key, "POST", "/v1/queues/jobs/messages", "{\"body\":{\"a\":1}}");
    assertThat(pub.status()).isEqualTo(201);
    assertThat(pub.text()).contains("\"id\":\"msg_");
    Res recv = withKey(key, "POST", "/v1/queues/jobs/receive", "");
    assertThat(recv.status()).isEqualTo(200);
    assertThat(recv.text()).contains("\"body\":{\"a\":1}");
    Res metrics = withKey(key, "GET", "/v1/queues/jobs/metrics?minutes=10", null);
    assertThat(metrics.status()).isEqualTo(200);
    assertThat(metrics.text()).contains("\"published\":1");
    assertThat(metrics.json().get("series")).hasSize(10);

    Res nope = withKey(key, "GET", "/v1/nope", null);
    assertThat(nope.status()).isEqualTo(404);
    assertThat(nope.json().at("/error/code").asString()).isEqualTo("not_found");
    assertThat(withKey(key, "PUT", "/v1/queues", "{}").status()).isEqualTo(404);
    Res empty = withKey(key, "POST", "/v1/queues", "");
    assertThat(empty.json().at("/error/message").asString()).isEqualTo("request body is empty; send a JSON object");
    Res bad = withKey(key, "POST", "/v1/queues", "{nope");
    assertThat(bad.json().at("/error/message").asString()).startsWith("invalid JSON");
    assertThat(withKey(null, "GET", "/v1/queues", null).json().at("/error/code").asString()).isEqualTo("unauthorized");
    assertThat(withKey(key, "GET", "/v1/queues", null).raw().headers().firstValue("Cache-Control")).hasValue("no-store");

    // Bodies are JSON whatever the Content-Type says (curl -d sends form encoding).
    HttpRequest form = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/queues/jobs/messages"))
        .header("Authorization", "Bearer " + key)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .POST(HttpRequest.BodyPublishers.ofString("{\"body\":\"from curl\"}")).build();
    assertThat(send(HttpClient.newHttpClient(), form).status()).isEqualTo(201);

    for (String path : List.of("/", "/app/")) {
      Res page = withKey(null, "GET", path, null);
      assertThat(page.status()).as(path).isEqualTo(200);
      assertThat(page.raw().headers().firstValue("Content-Type").orElse("")).startsWith("text/html");
      assertThat(page.raw().headers().firstValue("Content-Security-Policy").orElse("")).contains("frame-ancestors 'none'");
    }
    Res redirect = withKey(null, "GET", "/app", null);
    assertThat(redirect.status()).isEqualTo(301);
    assertThat(withKey(null, "POST", "/", "").status()).isEqualTo(405);
    assertThat(withKey(null, "GET", "/healthz", null).json().get("status").asString()).isEqualTo("ok");
    assertThat(withKey(null, "GET", "/v1/plans", null).json().get("plans")).hasSize(3);
  }

  @Test
  void changePasswordAndDeleteAccount() throws Exception {
    Signed s = signupWithKey("dev@example.com");
    Browser b = s.browser();
    Browser other = new Browser();
    assertThat(other.call("POST", "/v1/auth/login", creds("dev@example.com", PASSWORD), false).status()).isEqualTo(200);
    assertThat(b.call("POST", "/v1/account/password",
        Map.of("current_password", "wrong one!!", "new_password", "new password 123"), true).status()).isEqualTo(403);
    assertThat(b.call("POST", "/v1/account/password",
        Map.of("current_password", PASSWORD, "new_password", "new password 123"), true).status()).isEqualTo(204);
    assertThat(b.call("GET", "/v1/account", null, false).status()).as("own session survives").isEqualTo(200);
    assertThat(other.call("GET", "/v1/account", null, false).status()).as("other sessions end").isEqualTo(401);
    assertThat(b.call("POST", "/v1/queues", Map.of("name", "jobs"), true).status()).isEqualTo(201);
    assertThat(b.call("DELETE", "/v1/account", Map.of("password", PASSWORD), true).status()).isEqualTo(403);
    assertThat(b.call("DELETE", "/v1/account", Map.of("password", "new password 123"), true).status()).isEqualTo(204);
    assertThat(withKey(s.secret(), "GET", "/v1/queues", null).status()).as("key dies with its account").isEqualTo(401);
    assertThat(new Browser().call("POST", "/v1/auth/signup", creds("dev@example.com", PASSWORD), false).status())
        .as("email is free again").isEqualTo(201);
  }

  @Test
  void abandonedLongPollDoesNotTakeMessages() throws Exception {
    String key = signupWithKey("dev@example.com").secret();
    assertThat(withKey(key, "POST", "/v1/queues", "{\"name\":\"jobs\"}").status()).isEqualTo(201);

    // A consumer starts a long poll, then goes away (a deploy, a crash).
    String req = "{\"wait_seconds\":15}";
    try (Socket s = new Socket("127.0.0.1", port)) {
      s.getOutputStream().write(("POST /v1/queues/jobs/receive HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer " + key
          + "\r\nContent-Type: application/json\r\nContent-Length: " + req.length() + "\r\n\r\n" + req)
          .getBytes(StandardCharsets.US_ASCII));
      s.getOutputStream().flush();
      Thread.sleep(1500); // let it wait, and heartbeat once
    }
    assertThat(withKey(key, "POST", "/v1/queues/jobs/messages", "{\"body\":\"work\"}").status()).isEqualTo(201);
    Thread.sleep(300);

    // The message is still there for a live consumer, on its first attempt.
    JsonNode got = withKey(key, "POST", "/v1/queues/jobs/receive", "{}").json().get("messages");
    assertThat(got).as("message leased to a gone client").hasSize(1);
    assertThat(got.get(0).get("attempt").asInt()).isEqualTo(1);
  }

  @Test
  void longPollReturnsJsonAfterWaiting() throws Exception {
    String key = signupWithKey("dev@example.com").secret();
    assertThat(withKey(key, "POST", "/v1/queues", "{\"name\":\"jobs\"}").status()).isEqualTo(201);
    CompletableFuture<Res> poll = CompletableFuture.supplyAsync(() -> {
      try {
        return withKey(key, "POST", "/v1/queues/jobs/receive", "{\"wait_seconds\":10}");
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    Thread.sleep(1500);
    long start = System.nanoTime();
    withKey(key, "POST", "/v1/queues/jobs/messages", "{\"body\":{\"n\":1}}");
    Res r = poll.get(5, TimeUnit.SECONDS);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(1));
    assertThat(r.status()).isEqualTo(200);
    assertThat(r.raw().headers().firstValue("Content-Type").orElse("")).startsWith("application/json");
    assertThat(r.json().at("/messages/0/body/n").asInt()).isEqualTo(1);

    // An empty wait still ends with valid JSON.
    Res empty = withKey(key, "POST", "/v1/queues/jobs/receive", "{\"wait_seconds\":1.5}");
    assertThat(empty.json().get("messages")).isEmpty();
  }
}
