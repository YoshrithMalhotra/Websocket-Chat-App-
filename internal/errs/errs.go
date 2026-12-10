// Package errs defines the error type StreamForge returns to API clients.
package errs

import (
	"errors"
	"fmt"
	"net/http"
)

// Error is an error with a stable machine-readable code and an HTTP status.
type Error struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func newf(status int, code, format string, args ...any) *Error {
	return &Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

// Invalid reports a bad request.
func Invalid(format string, args ...any) *Error {
	return newf(http.StatusBadRequest, "invalid_request", format, args...)
}

// NotFound reports a missing resource.
func NotFound(format string, args ...any) *Error {
	return newf(http.StatusNotFound, "not_found", format, args...)
}

// Conflict reports a resource that already exists.
func Conflict(format string, args ...any) *Error {
	return newf(http.StatusConflict, "conflict", format, args...)
}

// Unauthorized reports missing or bad credentials.
func Unauthorized(format string, args ...any) *Error {
	return newf(http.StatusUnauthorized, "unauthorized", format, args...)
}

// Forbidden reports a request that is not allowed.
func Forbidden(format string, args ...any) *Error {
	return newf(http.StatusForbidden, "forbidden", format, args...)
}

// LimitExceeded reports a plan limit being hit.
func LimitExceeded(format string, args ...any) *Error {
	return newf(http.StatusPaymentRequired, "plan_limit_exceeded", format, args...)
}

// TooManyRequests reports rate limiting.
func TooManyRequests(format string, args ...any) *Error {
	return newf(http.StatusTooManyRequests, "rate_limited", format, args...)
}

// As extracts an *Error from err, if it holds one.
func As(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
