package dev.streamforge.support;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.HexFormat;

/** Random identifiers and secrets, and the hash used to store secrets. */
public final class Ids {
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final char[] ALPHABET = "abcdefghijklmnopqrstuvwxyz234567".toCharArray();

  private Ids() {}

  /** Returns n random bytes encoded as lowercase, unpadded base32. */
  public static String random(int n) {
    byte[] b = new byte[n];
    RANDOM.nextBytes(b);
    StringBuilder out = new StringBuilder((n * 8 + 4) / 5);
    int buffer = 0, bits = 0;
    for (byte value : b) {
      buffer = (buffer << 8) | (value & 0xff);
      bits += 8;
      while (bits >= 5) {
        out.append(ALPHABET[(buffer >> (bits - 5)) & 31]);
        bits -= 5;
      }
    }
    if (bits > 0) out.append(ALPHABET[(buffer << (5 - bits)) & 31]);
    return out.toString();
  }

  /** A random id with a type prefix, e.g. {@code newId("q")} gives "q_k3j...". */
  public static String newId(String prefix) {
    return prefix + "_" + random(12);
  }

  /**
   * Hex SHA-256 of s. API keys and session tokens are stored only as hashes, so a
   * database leak does not reveal them.
   */
  public static String hash(String s) {
    try {
      byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(d);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
