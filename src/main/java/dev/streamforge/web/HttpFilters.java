package dev.streamforge.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Runs before everything else: request logging for the API, security headers
 * for pages, and JSON request bodies for the API whatever their Content-Type
 * says (so {@code curl -d '{...}'} works) up to {@link #MAX_BODY} bytes.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class HttpFilters extends OncePerRequestFilter {
  public static final long MAX_BODY = 5 << 20;
  private static final Logger log = LoggerFactory.getLogger("dev.streamforge.requests");
  private static final String CSP =
      "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'";

  private final Auth auth;

  public HttpFilters(Auth auth) {
    this.auth = auth;
  }

  /** Raised when a request body passes {@link #MAX_BODY}. */
  public static final class BodyTooLargeException extends IOException {
    BodyTooLargeException() {
      super("request body is larger than " + MAX_BODY + " bytes");
    }
  }

  @Override
  protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws ServletException, IOException {
    String path = req.getRequestURI();
    boolean api = path.startsWith("/v1/") || path.equals("/v1");
    if (!api) {
      if (path.equals("/healthz")) {
        res.setHeader("Cache-Control", "no-store");
      } else {
        // Pages and assets: read-only, and never framed or sniffed.
        if (!"GET".equals(req.getMethod()) && !"HEAD".equals(req.getMethod())) {
          res.setStatus(HttpServletResponse.SC_METHOD_NOT_ALLOWED);
          res.setHeader("Allow", "GET, HEAD");
          res.setContentType("text/plain;charset=utf-8");
          res.getWriter().write("method not allowed\n");
          return;
        }
        res.setHeader("Content-Security-Policy", CSP);
        res.setHeader("X-Content-Type-Options", "nosniff");
        res.setHeader("Referrer-Policy", "same-origin");
      }
      chain.doFilter(req, res);
      return;
    }
    res.setHeader("Cache-Control", "no-store");
    long start = System.nanoTime();
    try {
      chain.doFilter(new JsonRequest(req), res);
    } finally {
      log.info("request method={} path={} status={} ms={} ip={}", req.getMethod(), path, res.getStatus(),
          (System.nanoTime() - start) / 1_000_000, auth.clientIp(req));
    }
  }

  /** An API request: its body is always read as JSON, and limited in size. */
  private static final class JsonRequest extends HttpServletRequestWrapper {
    private static final String JSON = "application/json";
    private ServletInputStream in;

    JsonRequest(HttpServletRequest req) {
      super(req);
    }

    @Override
    public String getContentType() {
      return JSON;
    }

    @Override
    public String getHeader(String name) {
      return "content-type".equalsIgnoreCase(name) ? JSON : super.getHeader(name);
    }

    @Override
    public Enumeration<String> getHeaders(String name) {
      return "content-type".equalsIgnoreCase(name) ? Collections.enumeration(List.of(JSON)) : super.getHeaders(name);
    }

    @Override
    public Enumeration<String> getHeaderNames() {
      List<String> names = new ArrayList<>();
      for (Enumeration<String> e = super.getHeaderNames(); e.hasMoreElements(); ) {
        String n = e.nextElement();
        if (!"content-type".equalsIgnoreCase(n)) names.add(n);
      }
      names.add("Content-Type");
      return Collections.enumeration(names);
    }

    @Override
    public ServletInputStream getInputStream() throws IOException {
      if (getContentLengthLong() > MAX_BODY) throw new BodyTooLargeException();
      if (in == null) in = new Limited(super.getInputStream());
      return in;
    }
  }

  private static final class Limited extends ServletInputStream {
    private final ServletInputStream in;
    private long read;

    Limited(ServletInputStream in) {
      this.in = in;
    }

    private int count(int n) throws IOException {
      if (n > 0 && (read += n) > MAX_BODY) throw new BodyTooLargeException();
      return n;
    }

    @Override
    public int read() throws IOException {
      int b = in.read();
      if (b >= 0) count(1);
      return b;
    }

    @Override
    public int read(byte[] buf, int off, int len) throws IOException {
      return count(in.read(buf, off, len));
    }

    @Override
    public boolean isFinished() {
      return in.isFinished();
    }

    @Override
    public boolean isReady() {
      return in.isReady();
    }

    @Override
    public void setReadListener(ReadListener l) {
      in.setReadListener(l);
    }
  }
}
