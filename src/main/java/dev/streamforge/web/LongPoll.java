package dev.streamforge.web;

import dev.streamforge.broker.Broker;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Tells a long-polling receive whether its client is still connected.
 *
 * <p>Servlet containers do not report a client that hangs up while its request
 * is being handled; the only reliable signal is a write that fails. So once a
 * receive has waited, its response is committed with status 200 and kept alive
 * with single spaces, which JSON parsers skip as leading whitespace. A write to
 * a closed connection draws a reset from the peer, and the next write after it
 * fails, so {@link #confirm()} writes twice, a moment apart, before messages
 * are leased.
 */
final class LongPoll implements Broker.Caller {
  /** Long enough for a reset to come back from most clients. */
  private static final long CONFIRM_GAP_MS = 25;
  private static final byte[] SPACE = " ".getBytes(StandardCharsets.US_ASCII);

  private final HttpServletResponse res;
  private boolean started;
  private boolean gone;

  LongPoll(HttpServletResponse res) {
    this.res = res;
  }

  /** Whether the response has been committed (with status 200 and JSON headers). */
  boolean started() {
    return started;
  }

  @Override
  public boolean stillWaiting() {
    return write();
  }

  @Override
  public boolean confirm() {
    if (!write()) return false;
    try {
      Thread.sleep(CONFIRM_GAP_MS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
    return write();
  }

  private boolean write() {
    if (gone) return false;
    try {
      if (!started) {
        res.setStatus(HttpServletResponse.SC_OK);
        res.setContentType("application/json");
        res.setHeader("Cache-Control", "no-store");
        started = true;
      }
      var out = res.getOutputStream();
      out.write(SPACE);
      out.flush();
      return true;
    } catch (IOException | IllegalStateException e) {
      gone = true;
      return false;
    }
  }
}
