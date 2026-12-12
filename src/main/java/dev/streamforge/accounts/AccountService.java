package dev.streamforge.accounts;

import dev.streamforge.support.ApiException;
import dev.streamforge.support.Database;
import dev.streamforge.support.Ids;
import dev.streamforge.support.Plans;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;

/** The control plane for tenants: sign-up and login, dashboard sessions, API keys and plans. */
public class AccountService {
  /** How long a dashboard login lasts. */
  public static final Duration SESSION_TTL = Duration.ofDays(30);

  /** Starts every API key, so leaked keys are easy to recognize and scan for. */
  public static final String KEY_PREFIX = "sf_live_";

  private static final Pattern EMAIL =
      Pattern.compile(
          "^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?"
              + "(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)*$");

  /** A tenant. */
  public record Account(String id, String email, String plan, Instant createdAt) {}

  /** An API key without its secret. */
  public record ApiKey(String id, String name, String prefix, Instant createdAt, Instant lastUsedAt) {}

  /** A newly created API key; the secret is shown once. */
  public record NewKey(ApiKey key, String secret) {}

  /** A new session token and when it expires. */
  public record Session(String token, Instant expires) {}

  private final Database db;
  private final Clock clock;
  private final String dummyHash;

  public AccountService(Database db, Clock clock) {
    this.db = db;
    this.clock = clock;
    this.dummyHash = Passwords.hash("not a real password");
  }

  private long now() {
    return clock.millis();
  }

  /** Creates an account on the Free plan. */
  public Account signUp(String email, String password) {
    email = email == null ? "" : email.trim();
    if (email.length() > 254 || !EMAIL.matcher(email).matches()) {
      throw ApiException.invalid("enter a valid email address");
    }
    if (password == null || password.length() < 10 || password.length() > 200) {
      throw ApiException.invalid("password must be 10-200 characters");
    }
    Account a = new Account(Ids.newId("acct"), email, "free", Instant.ofEpochMilli(now()));
    try {
      db.w()
          .update(
              "INSERT INTO accounts (id, email, password_hash, plan, created_at) VALUES (?,?,?,?,?)",
              a.id(), a.email(), Passwords.hash(password), a.plan(), a.createdAt().toEpochMilli());
    } catch (DataAccessException e) {
      if (String.valueOf(e.getMessage()).contains("UNIQUE")) {
        throw ApiException.conflict("an account with this email already exists");
      }
      throw e;
    }
    return a;
  }

  /** Checks an email and password. */
  public Account login(String email, String password) {
    List<Map<String, Object>> rows =
        db.r()
            .queryForList(
                "SELECT id, email, plan, created_at, password_hash FROM accounts WHERE email = ?",
                email == null ? "" : email.trim());
    if (rows.isEmpty()) {
      // Spend the same time as a real check, so timing does not reveal which emails have accounts.
      Passwords.check(String.valueOf(password), dummyHash);
      throw ApiException.unauthorized("incorrect email or password");
    }
    Map<String, Object> row = rows.get(0);
    if (password == null || !Passwords.check(password, (String) row.get("password_hash"))) {
      throw ApiException.unauthorized("incorrect email or password");
    }
    return account(row);
  }

  private static Account account(Map<String, Object> row) {
    return new Account(
        (String) row.get("id"),
        (String) row.get("email"),
        (String) row.get("plan"),
        Instant.ofEpochMilli(((Number) row.get("created_at")).longValue()));
  }

  public Account get(String id) {
    List<Map<String, Object>> rows =
        db.r().queryForList("SELECT id, email, plan, created_at FROM accounts WHERE id = ?", id);
    if (rows.isEmpty()) throw ApiException.notFound("account not found");
    return account(rows.get(0));
  }

  private void verifyPassword(String accountId, String password) {
    String hash =
        db.r().queryForObject("SELECT password_hash FROM accounts WHERE id = ?", String.class, accountId);
    if (password == null || !Passwords.check(password, hash)) {
      throw ApiException.forbidden("current password is incorrect");
    }
  }

  /** Sets a new password and ends every session except {@code keepSession}. */
  public void changePassword(String accountId, String current, String next, String keepSession) {
    verifyPassword(accountId, current);
    if (next == null || next.length() < 10 || next.length() > 200) {
      throw ApiException.invalid("new password must be 10-200 characters");
    }
    String hash = Passwords.hash(next);
    db.txRun(
        () -> {
          db.w().update("UPDATE accounts SET password_hash = ? WHERE id = ?", hash, accountId);
          db.w()
              .update(
                  "DELETE FROM sessions WHERE account_id = ? AND token_hash != ?",
                  accountId, Ids.hash(keepSession));
        });
  }

  /** Permanently deletes an account; foreign keys cascade to everything it owns. */
  public void delete(String accountId, String password) {
    verifyPassword(accountId, password);
    db.w().update("DELETE FROM accounts WHERE id = ?", accountId);
  }

  /** Changes an account's plan. Used by the set-plan command until billing is connected. */
  public void setPlan(String email, String plan) {
    if (!Plans.valid(plan)) throw ApiException.invalid("unknown plan \"%s\"", plan);
    if (db.w().update("UPDATE accounts SET plan = ? WHERE email = ?", plan, email) == 0) {
      throw ApiException.notFound("no account with email \"%s\"", email);
    }
  }

  // --- sessions ---

  public Session createSession(String accountId) {
    String token = "sfs_" + Ids.random(32);
    Instant expires = Instant.ofEpochMilli(now()).plus(SESSION_TTL);
    db.w()
        .update(
            "INSERT INTO sessions (token_hash, account_id, expires_at) VALUES (?,?,?)",
            Ids.hash(token), accountId, expires.toEpochMilli());
    return new Session(token, expires);
  }

  public void deleteSession(String token) {
    db.w().update("DELETE FROM sessions WHERE token_hash = ?", Ids.hash(token));
  }

  public Account authenticateSession(String token) {
    List<String> ids =
        db.r()
            .queryForList(
                "SELECT account_id FROM sessions WHERE token_hash = ? AND expires_at > ?",
                String.class, Ids.hash(token), now());
    if (ids.isEmpty()) throw ApiException.unauthorized("session expired; log in again");
    return get(ids.get(0));
  }

  // --- API keys ---

  public NewKey createKey(String accountId, String name) {
    name = name == null ? "" : name.trim();
    if (name.isEmpty()) name = "Default key";
    if (name.length() > 100) throw ApiException.invalid("key name must be at most 100 characters");
    Integer active =
        db.r()
            .queryForObject(
                "SELECT COUNT(*) FROM api_keys WHERE account_id = ? AND revoked_at IS NULL",
                Integer.class, accountId);
    if (active != null && active >= 50) {
      throw ApiException.limitExceeded("at most 50 active API keys per account");
    }
    String secret = KEY_PREFIX + Ids.random(25);
    ApiKey k =
        new ApiKey(
            Ids.newId("key"), name, secret.substring(0, KEY_PREFIX.length() + 6),
            Instant.ofEpochMilli(now()), null);
    db.w()
        .update(
            "INSERT INTO api_keys (id, account_id, name, prefix, key_hash, created_at) VALUES (?,?,?,?,?,?)",
            k.id(), accountId, k.name(), k.prefix(), Ids.hash(secret), k.createdAt().toEpochMilli());
    return new NewKey(k, secret);
  }

  public List<ApiKey> listKeys(String accountId) {
    return db.r()
        .query(
            "SELECT id, name, prefix, created_at, last_used_at FROM api_keys"
                + " WHERE account_id = ? AND revoked_at IS NULL ORDER BY created_at",
            (rs, i) -> {
              long used = rs.getLong("last_used_at");
              boolean neverUsed = rs.wasNull();
              return new ApiKey(
                  rs.getString("id"), rs.getString("name"), rs.getString("prefix"),
                  Instant.ofEpochMilli(rs.getLong("created_at")),
                  neverUsed ? null : Instant.ofEpochMilli(used));
            },
            accountId);
  }

  public void revokeKey(String accountId, String keyId) {
    int n =
        db.w()
            .update(
                "UPDATE api_keys SET revoked_at = ? WHERE id = ? AND account_id = ? AND revoked_at IS NULL",
                now(), keyId, accountId);
    if (n == 0) throw ApiException.notFound("API key not found");
  }

  public Account authenticateKey(String secret) {
    if (secret == null || !secret.startsWith(KEY_PREFIX)) {
      throw ApiException.unauthorized("invalid API key");
    }
    List<Map<String, Object>> rows =
        db.r()
            .queryForList(
                "SELECT id, account_id, last_used_at FROM api_keys WHERE key_hash = ? AND revoked_at IS NULL",
                Ids.hash(secret));
    if (rows.isEmpty()) throw ApiException.unauthorized("invalid or revoked API key");
    Map<String, Object> row = rows.get(0);
    // Record use at most once a minute, to keep writes off the hot path.
    Number lastUsed = (Number) row.get("last_used_at");
    long now = now();
    if (lastUsed == null || now - lastUsed.longValue() > 60_000) {
      db.w().update("UPDATE api_keys SET last_used_at = ? WHERE id = ?", now, row.get("id"));
    }
    return get((String) row.get("account_id"));
  }

  /** Deletes expired sessions. */
  public void sweep() {
    db.w().update("DELETE FROM sessions WHERE expires_at <= ?", now());
  }
}
