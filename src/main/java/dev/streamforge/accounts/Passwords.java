package dev.streamforge.accounts;

import dev.streamforge.support.Ids;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;

/**
 * PBKDF2-SHA256 password hashes, stored as {@code pbkdf2-sha256$<iterations>$<salt>$<key>}
 * with unpadded base64. The format matches the original Go server, so existing
 * accounts keep their passwords.
 */
public final class Passwords {
  /** OWASP 2023 guidance for PBKDF2-SHA256. Tests lower it. */
  public static int iterations = 600_000;

  private static final Base64.Encoder B64 = Base64.getEncoder().withoutPadding();
  private static final Base64.Decoder B64D = Base64.getDecoder();

  private Passwords() {}

  public static String hash(String password) {
    byte[] salt = Ids.random(16).getBytes(StandardCharsets.US_ASCII);
    byte[] key = derive(password, salt, iterations, 32);
    return "pbkdf2-sha256$" + iterations + "$" + B64.encodeToString(salt) + "$" + B64.encodeToString(key);
  }

  public static boolean check(String password, String encoded) {
    String[] parts = encoded.split("\\$");
    if (parts.length != 4 || !parts[0].equals("pbkdf2-sha256")) return false;
    try {
      int iter = Integer.parseInt(parts[1]);
      if (iter < 1) return false;
      byte[] salt = B64D.decode(parts[2]);
      byte[] want = B64D.decode(parts[3]);
      return MessageDigest.isEqual(derive(password, salt, iter, want.length), want);
    } catch (RuntimeException e) { // malformed hash, or an empty password the JDK rejects
      return false;
    }
  }

  private static byte[] derive(String password, byte[] salt, int iter, int len) {
    try {
      // The JDK encodes the password chars as UTF-8, like Go's []byte(password).
      PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iter, len * 8);
      return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }
}
