package dev.streamforge.support;

/** An error with a stable machine-readable code and an HTTP status, returned to API clients. */
public class ApiException extends RuntimeException {
  private final int status;
  private final String code;

  public ApiException(int status, String code, String message) {
    super(message);
    this.status = status;
    this.code = code;
  }

  public int status() {
    return status;
  }

  public String code() {
    return code;
  }

  public static ApiException invalid(String format, Object... args) {
    return new ApiException(400, "invalid_request", String.format(format, args));
  }

  public static ApiException notFound(String format, Object... args) {
    return new ApiException(404, "not_found", String.format(format, args));
  }

  public static ApiException conflict(String format, Object... args) {
    return new ApiException(409, "conflict", String.format(format, args));
  }

  public static ApiException unauthorized(String format, Object... args) {
    return new ApiException(401, "unauthorized", String.format(format, args));
  }

  public static ApiException forbidden(String format, Object... args) {
    return new ApiException(403, "forbidden", String.format(format, args));
  }

  public static ApiException limitExceeded(String format, Object... args) {
    return new ApiException(402, "plan_limit_exceeded", String.format(format, args));
  }

  public static ApiException tooManyRequests(String format, Object... args) {
    return new ApiException(429, "rate_limited", String.format(format, args));
  }
}
