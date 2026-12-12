package dev.streamforge.web;

import dev.streamforge.Settings;
import dev.streamforge.accounts.AccountService;
import dev.streamforge.accounts.AccountService.Account;
import dev.streamforge.support.ApiException;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.time.Duration;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseCookie;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Authenticates API calls. Every /v1 handler needs an API key or a dashboard
 * session unless marked {@link Public}; {@link SessionOnly} handlers need a
 * session. The account is passed to handlers as an {@link Account} argument.
 */
@Component
public class Auth implements HandlerInterceptor, HandlerMethodArgumentResolver {
  public static final String SESSION_COOKIE = "sf_session";
  public static final String CSRF_HEADER = "X-StreamForge-Client";
  private static final String ACCOUNT = Auth.class.getName() + ".account";

  /** No authentication. */
  @Retention(RetentionPolicy.RUNTIME)
  @Target(ElementType.METHOD)
  public @interface Public {}

  /** Dashboard session only (account and key management); API keys are refused. */
  @Retention(RetentionPolicy.RUNTIME)
  @Target(ElementType.METHOD)
  public @interface SessionOnly {}

  private final AccountService accounts;
  private final Settings settings;
  private final RateLimiter authRate = new RateLimiter(10.0 / 60, 10);
  private final RateLimiter apiRate;

  public Auth(AccountService accounts, Settings settings) {
    this.accounts = accounts;
    this.settings = settings;
    this.apiRate = new RateLimiter(settings.apiRate(), settings.apiBurst());
  }

  @Override
  public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
    if (!(handler instanceof HandlerMethod hm) || hm.hasMethodAnnotation(Public.class)) return true;
    boolean viaSession;
    Account acct;
    String header = req.getHeader(HttpHeaders.AUTHORIZATION);
    String session = sessionToken(req);
    if (header != null && !header.isEmpty()) {
      if (!header.startsWith("Bearer ")) {
        throw ApiException.unauthorized("Authorization header must be \"Bearer <api key>\"");
      }
      acct = accounts.authenticateKey(header.substring("Bearer ".length()).trim());
      viaSession = false;
    } else if (session != null) {
      acct = accounts.authenticateSession(session);
      viaSession = true;
    } else {
      throw ApiException.unauthorized("missing API key: send \"Authorization: Bearer <api key>\"");
    }
    if (hm.hasMethodAnnotation(SessionOnly.class) && !viaSession) {
      throw ApiException.forbidden("this endpoint is only available from the dashboard");
    }
    // Browsers attach cookies to cross-site requests, so a session-authenticated
    // write must carry a custom header, which cross-site pages cannot set.
    String csrf = req.getHeader(CSRF_HEADER);
    if (viaSession && !"GET".equals(req.getMethod()) && (csrf == null || csrf.isEmpty())) {
      throw ApiException.forbidden("missing %s header", CSRF_HEADER);
    }
    if (!apiRate.allow(acct.id())) {
      res.setHeader(HttpHeaders.RETRY_AFTER, "1");
      throw ApiException.tooManyRequests("too many requests; slow down");
    }
    req.setAttribute(ACCOUNT, acct);
    return true;
  }

  @Override
  public boolean supportsParameter(MethodParameter p) {
    return p.getParameterType() == Account.class;
  }

  @Override
  public Object resolveArgument(
      MethodParameter p, ModelAndViewContainer mav, NativeWebRequest req, WebDataBinderFactory binders) {
    Object a = req.getAttribute(ACCOUNT, NativeWebRequest.SCOPE_REQUEST);
    if (a == null) throw new IllegalStateException("handler takes an Account but is not authenticated");
    return a;
  }

  /** Limits sign-up, login and other password checks per client IP. */
  public void checkAuthRate(HttpServletRequest req) {
    if (!authRate.allow("auth:" + clientIp(req))) {
      throw ApiException.tooManyRequests("too many attempts; try again in a minute");
    }
  }

  public static String sessionToken(HttpServletRequest req) {
    Cookie[] cookies = req.getCookies();
    if (cookies == null) return null;
    for (Cookie c : cookies) {
      if (SESSION_COOKIE.equals(c.getName())) return c.getValue();
    }
    return null;
  }

  public String clientIp(HttpServletRequest req) {
    if (settings.trustProxy()) {
      String f = req.getHeader("X-Forwarded-For");
      if (f != null && !f.isEmpty()) return f.split(",", 2)[0].trim();
    }
    return req.getRemoteAddr();
  }

  public void setSessionCookie(HttpServletResponse res, AccountService.Session s, Duration ttl) {
    res.addHeader(HttpHeaders.SET_COOKIE, cookie(s.token(), ttl).toString());
  }

  public void clearSessionCookie(HttpServletResponse res) {
    res.addHeader(HttpHeaders.SET_COOKIE, cookie("", Duration.ZERO).toString());
  }

  private ResponseCookie cookie(String value, Duration maxAge) {
    return ResponseCookie.from(SESSION_COOKIE, value)
        .path("/")
        .maxAge(maxAge)
        .httpOnly(true)
        .secure(settings.secureCookies())
        .sameSite("Lax")
        .build();
  }
}
