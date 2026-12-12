package dev.streamforge.web;

import dev.streamforge.support.ApiException;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpMediaTypeException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.exc.InvalidFormatException;
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.exc.UnrecognizedPropertyException;

/** Turns every failure into the API's error JSON: {"error": {"code", "message"}}. */
@RestControllerAdvice
public class Errors {
  private static final Logger log = LoggerFactory.getLogger(Errors.class);

  /** The error object. */
  public record Body(String code, String message) {}

  static ResponseEntity<Object> error(int status, String code, String message) {
    return ResponseEntity.status(status)
        .contentType(MediaType.APPLICATION_JSON)
        .header("Cache-Control", "no-store")
        .body(Map.of("error", new Body(code, message)));
  }

  @ExceptionHandler(ApiException.class)
  ResponseEntity<Object> api(ApiException e) {
    return error(e.status(), e.code(), e.getMessage());
  }

  @ExceptionHandler(HttpMessageNotReadableException.class)
  ResponseEntity<Object> unreadable(HttpMessageNotReadableException e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof HttpFilters.BodyTooLargeException) return error(400, "invalid_request", t.getMessage());
    }
    Throwable cause = e.getCause();
    if (cause == null || e.getMessage() != null && e.getMessage().startsWith("Required request body is missing")) {
      return error(400, "invalid_request", "request body is empty; send a JSON object");
    }
    return error(400, "invalid_request", "invalid JSON: " + describe(cause));
  }

  /** A short description of a JSON problem, without Jackson's source excerpts. */
  static String describe(Throwable t) {
    if (t instanceof UnrecognizedPropertyException u) {
      return "unknown field \"" + u.getPropertyName() + "\"";
    }
    if (t instanceof InvalidFormatException f) {
      return "cannot use " + f.getValue() + " for field \"" + field(f) + "\"";
    }
    if (t instanceof MismatchedInputException m && !m.getPath().isEmpty()) {
      return "wrong type for field \"" + field(m) + "\"";
    }
    if (t instanceof JacksonException j) {
      // Jackson quotes the offending input; keep messages short.
      String m = j.getOriginalMessage().replaceAll("'([^']{40})[^']+'", "'$1...'");
      var loc = j.getLocation();
      return loc != null && loc.getLineNr() > 0
          ? m + " (line " + loc.getLineNr() + ", column " + loc.getColumnNr() + ")"
          : m;
    }
    return String.valueOf(t.getMessage());
  }

  private static String field(JacksonException e) {
    StringBuilder sb = new StringBuilder();
    for (var ref : e.getPath()) {
      if (ref.getPropertyName() != null) {
        if (!sb.isEmpty()) sb.append('.');
        sb.append(ref.getPropertyName());
      } else if (ref.getIndex() >= 0) {
        sb.append('[').append(ref.getIndex()).append(']');
      }
    }
    return sb.toString();
  }

  @ExceptionHandler({NoResourceFoundException.class, HttpRequestMethodNotSupportedException.class})
  ResponseEntity<Object> noRoute(Exception e, HttpServletRequest req) {
    String path = req.getRequestURI();
    if (path.startsWith("/v1/") || path.equals("/v1")) {
      return error(404, "not_found", "no such endpoint: " + req.getMethod() + " " + path);
    }
    HttpStatus status = e instanceof NoResourceFoundException ? HttpStatus.NOT_FOUND : HttpStatus.METHOD_NOT_ALLOWED;
    String text = status == HttpStatus.NOT_FOUND ? "404 page not found\n" : "method not allowed\n";
    return ResponseEntity.status(status).contentType(MediaType.TEXT_PLAIN).body(text);
  }

  @ExceptionHandler(HttpMediaTypeException.class)
  ResponseEntity<Object> mediaType(HttpMediaTypeException e) {
    return error(400, "invalid_request", e.getMessage());
  }

  @ExceptionHandler(Exception.class)
  ResponseEntity<Object> internal(Exception e, HttpServletRequest req) {
    log.error("request failed: {} {}", req.getMethod(), req.getRequestURI(), e);
    return error(500, "internal_error", "something went wrong on our side");
  }
}
