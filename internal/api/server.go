// Package api serves StreamForge's HTTP API and dashboard.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/accounts"
	"github.com/YoshrithMalhotra/streamforge/internal/broker"
	"github.com/YoshrithMalhotra/streamforge/internal/errs"
	"github.com/YoshrithMalhotra/streamforge/internal/plans"
)

// Config configures the server.
type Config struct {
	SecureCookies bool    // set the Secure flag on the session cookie (serve over HTTPS)
	TrustProxy    bool    // take the client IP from X-Forwarded-For
	AllowSignups  bool    // allow new accounts to sign up
	APIRate       float64 // requests per second allowed per account
	APIBurst      int
	Static        fs.FS // dashboard and landing page; nil serves none
}

// Server is the HTTP handler.
type Server struct {
	cfg      Config
	accounts *accounts.Service
	broker   *broker.Broker
	log      *slog.Logger
	authRate *limiter
	apiRate  *limiter
	mux      *http.ServeMux
}

const (
	sessionCookie = "sf_session"
	csrfHeader    = "X-StreamForge-Client"
	maxBody       = 5 << 20
)

// New builds the server and its routes.
func New(cfg Config, acc *accounts.Service, b *broker.Broker, log *slog.Logger) *Server {
	if cfg.APIRate <= 0 {
		cfg.APIRate, cfg.APIBurst = 100, 200
	}
	s := &Server{cfg: cfg, accounts: acc, broker: b, log: log,
		authRate: newLimiter(10.0/60, 10), apiRate: newLimiter(cfg.APIRate, cfg.APIBurst), mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) routes() {
	m := s.mux
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("GET /v1/plans", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]any{"plans": plans.All}) })

	m.HandleFunc("POST /v1/auth/signup", s.handle(s.signup))
	m.HandleFunc("POST /v1/auth/login", s.handle(s.login))
	m.HandleFunc("POST /v1/auth/logout", s.handle(s.logout))

	m.HandleFunc("GET /v1/account", s.authed(anyAuth, s.getAccount))
	m.HandleFunc("GET /v1/usage", s.authed(anyAuth, s.getUsage))
	m.HandleFunc("POST /v1/account/password", s.authed(sessionOnly, s.changePassword))
	m.HandleFunc("DELETE /v1/account", s.authed(sessionOnly, s.deleteAccount))
	m.HandleFunc("GET /v1/keys", s.authed(sessionOnly, s.listKeys))
	m.HandleFunc("POST /v1/keys", s.authed(sessionOnly, s.createKey))
	m.HandleFunc("DELETE /v1/keys/{id}", s.authed(sessionOnly, s.revokeKey))

	m.HandleFunc("GET /v1/queues", s.authed(anyAuth, s.listQueues))
	m.HandleFunc("POST /v1/queues", s.authed(anyAuth, s.createQueue))
	m.HandleFunc("GET /v1/queues/{name}", s.authed(anyAuth, s.getQueue))
	m.HandleFunc("PATCH /v1/queues/{name}", s.authed(anyAuth, s.updateQueue))
	m.HandleFunc("DELETE /v1/queues/{name}", s.authed(anyAuth, s.deleteQueue))
	m.HandleFunc("POST /v1/queues/{name}/messages", s.authed(anyAuth, s.publish))
	m.HandleFunc("GET /v1/queues/{name}/messages", s.authed(anyAuth, s.peek))
	m.HandleFunc("POST /v1/queues/{name}/receive", s.authed(anyAuth, s.receive))
	m.HandleFunc("POST /v1/queues/{name}/ack", s.authed(anyAuth, s.ack))
	m.HandleFunc("POST /v1/queues/{name}/nack", s.authed(anyAuth, s.nack))
	m.HandleFunc("POST /v1/queues/{name}/extend", s.authed(anyAuth, s.extend))
	m.HandleFunc("POST /v1/queues/{name}/purge", s.authed(anyAuth, s.purge))
	m.HandleFunc("POST /v1/queues/{name}/redrive", s.authed(anyAuth, s.redrive))
	m.HandleFunc("GET /v1/queues/{name}/metrics", s.authed(anyAuth, s.metrics))

	m.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, &errs.Error{Status: 404, Code: "not_found", Message: "no such endpoint: " + r.Method + " " + r.URL.Path})
	})
	if s.cfg.Static != nil {
		files := http.FileServerFS(s.cfg.Static)
		m.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Referrer-Policy", "same-origin")
			if r.URL.Path == "/app" {
				http.Redirect(w, r, "/app/", http.StatusMovedPermanently)
				return
			}
			files.ServeHTTP(w, r)
		})
	}
}

// ServeHTTP adds logging and panic recovery around the routes.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &statusRecorder{ResponseWriter: w, status: 200}
	defer func() {
		if p := recover(); p != nil {
			s.log.Error("panic", "err", p, "stack", string(debug.Stack()))
			writeError(rec, errors.New("panic"))
		}
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			s.log.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.status,
				"ms", time.Since(start).Milliseconds(), "ip", s.clientIP(r))
		}
	}()
	s.mux.ServeHTTP(rec, r)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) { r.status = code; r.ResponseWriter.WriteHeader(code) }

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// --- auth ---

type authMode int

const (
	anyAuth     authMode = iota // API key or dashboard session
	sessionOnly                 // dashboard session only (account and key management)
)

type ctxKey struct{}

func accountFrom(ctx context.Context) *accounts.Account {
	return ctx.Value(ctxKey{}).(*accounts.Account)
}

type handlerFunc func(w http.ResponseWriter, r *http.Request) error

func (s *Server) handle(fn handlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := fn(w, r); err != nil {
			if _, ok := errs.As(err); !ok && !errors.Is(err, context.Canceled) {
				s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
			}
			writeError(w, err)
		}
	}
}

func (s *Server) authed(mode authMode, fn handlerFunc) http.HandlerFunc {
	return s.handle(func(w http.ResponseWriter, r *http.Request) error {
		acct, viaSession, err := s.authenticate(r)
		if err != nil {
			return err
		}
		if mode == sessionOnly && !viaSession {
			return errs.Forbidden("this endpoint is only available from the dashboard")
		}
		// Browsers attach cookies to cross-site requests, so a session-authenticated
		// write must carry a custom header, which cross-site pages cannot set.
		if viaSession && r.Method != http.MethodGet && r.Header.Get(csrfHeader) == "" {
			return errs.Forbidden("missing %s header", csrfHeader)
		}
		if !s.apiRate.allow(acct.ID) {
			w.Header().Set("Retry-After", "1")
			return errs.TooManyRequests("too many requests; slow down")
		}
		return fn(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, acct)))
	})
}

func (s *Server) authenticate(r *http.Request) (*accounts.Account, bool, error) {
	if h := r.Header.Get("Authorization"); h != "" {
		token, ok := strings.CutPrefix(h, "Bearer ")
		if !ok {
			return nil, false, errs.Unauthorized("Authorization header must be \"Bearer <api key>\"")
		}
		a, err := s.accounts.AuthenticateKey(r.Context(), strings.TrimSpace(token))
		return a, false, err
	}
	if c, err := r.Cookie(sessionCookie); err == nil {
		a, err := s.accounts.AuthenticateSession(r.Context(), c.Value)
		return a, true, err
	}
	return nil, false, errs.Unauthorized("missing API key: send \"Authorization: Bearer <api key>\"")
}

func (s *Server) clientIP(r *http.Request) string {
	if s.cfg.TrustProxy {
		if f := r.Header.Get("X-Forwarded-For"); f != "" {
			return strings.TrimSpace(strings.Split(f, ",")[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type credentials struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

func (s *Server) signup(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.AllowSignups {
		return errs.Forbidden("sign-ups are closed")
	}
	if !s.authRate.allow("auth:" + s.clientIP(r)) {
		return errs.TooManyRequests("too many attempts; try again in a minute")
	}
	var in credentials
	if err := decode(r, &in); err != nil {
		return err
	}
	a, err := s.accounts.SignUp(r.Context(), in.Email, in.Password)
	if err != nil {
		return err
	}
	if err := s.startSession(w, r, a); err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, map[string]any{"account": a})
	return nil
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) error {
	if !s.authRate.allow("auth:" + s.clientIP(r)) {
		return errs.TooManyRequests("too many attempts; try again in a minute")
	}
	var in credentials
	if err := decode(r, &in); err != nil {
		return err
	}
	a, err := s.accounts.Login(r.Context(), in.Email, in.Password)
	if err != nil {
		return err
	}
	if err := s.startSession(w, r, a); err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"account": a})
	return nil
}

func (s *Server) startSession(w http.ResponseWriter, r *http.Request, a *accounts.Account) error {
	token, expires, err := s.accounts.CreateSession(r.Context(), a.ID)
	if err != nil {
		return err
	}
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: token, Path: "/", Expires: expires,
		HttpOnly: true, Secure: s.cfg.SecureCookies, SameSite: http.SameSiteLaxMode})
	return nil
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) error {
	if c, err := r.Cookie(sessionCookie); err == nil {
		if err := s.accounts.DeleteSession(r.Context(), c.Value); err != nil {
			return err
		}
	}
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, Secure: s.cfg.SecureCookies, SameSite: http.SameSiteLaxMode})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// --- account ---

func (s *Server) getAccount(w http.ResponseWriter, r *http.Request) error {
	a := accountFrom(r.Context())
	u, err := s.broker.Usage(r.Context(), a.ID, a.Plan)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"account": a, "usage": u})
	return nil
}

func (s *Server) changePassword(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		CurrentPassword string `json:"current_password"`
		NewPassword     string `json:"new_password"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if !s.authRate.allow("auth:" + s.clientIP(r)) {
		return errs.TooManyRequests("too many attempts; try again in a minute")
	}
	c, _ := r.Cookie(sessionCookie) // sessionOnly guarantees it is present
	if err := s.accounts.ChangePassword(r.Context(), accountFrom(r.Context()).ID, in.CurrentPassword, in.NewPassword, c.Value); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) deleteAccount(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Password string `json:"password"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if !s.authRate.allow("auth:" + s.clientIP(r)) {
		return errs.TooManyRequests("too many attempts; try again in a minute")
	}
	if err := s.accounts.Delete(r.Context(), accountFrom(r.Context()).ID, in.Password); err != nil {
		return err
	}
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, Secure: s.cfg.SecureCookies, SameSite: http.SameSiteLaxMode})
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) getUsage(w http.ResponseWriter, r *http.Request) error {
	a := accountFrom(r.Context())
	u, err := s.broker.Usage(r.Context(), a.ID, a.Plan)
	if err != nil {
		return err
	}
	writeJSON(w, 200, u)
	return nil
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request) error {
	keys, err := s.accounts.ListKeys(r.Context(), accountFrom(r.Context()).ID)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"keys": keys})
	return nil
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Name string `json:"name"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	k, secret, err := s.accounts.CreateKey(r.Context(), accountFrom(r.Context()).ID, in.Name)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, map[string]any{"key": k, "secret": secret})
	return nil
}

func (s *Server) revokeKey(w http.ResponseWriter, r *http.Request) error {
	if err := s.accounts.RevokeKey(r.Context(), accountFrom(r.Context()).ID, r.PathValue("id")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// --- queues ---

func (s *Server) listQueues(w http.ResponseWriter, r *http.Request) error {
	qs, err := s.broker.ListQueues(r.Context(), accountFrom(r.Context()).ID)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"queues": qs})
	return nil
}

func (s *Server) createQueue(w http.ResponseWriter, r *http.Request) error {
	var in broker.CreateQueueInput
	if err := decode(r, &in); err != nil {
		return err
	}
	a := accountFrom(r.Context())
	q, err := s.broker.CreateQueue(r.Context(), a.ID, a.Plan, in)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, q)
	return nil
}

func (s *Server) getQueue(w http.ResponseWriter, r *http.Request) error {
	q, err := s.broker.GetQueue(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"))
	if err != nil {
		return err
	}
	writeJSON(w, 200, q)
	return nil
}

func (s *Server) updateQueue(w http.ResponseWriter, r *http.Request) error {
	var in broker.UpdateQueueInput
	if err := decode(r, &in); err != nil {
		return err
	}
	a := accountFrom(r.Context())
	q, err := s.broker.UpdateQueue(r.Context(), a.ID, a.Plan, r.PathValue("name"), in)
	if err != nil {
		return err
	}
	writeJSON(w, 200, q)
	return nil
}

func (s *Server) deleteQueue(w http.ResponseWriter, r *http.Request) error {
	if err := s.broker.DeleteQueue(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) publish(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		broker.PublishInput
		Messages []broker.PublishInput `json:"messages"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	msgs := in.Messages
	if len(in.Body) > 0 {
		if len(msgs) > 0 {
			return errs.Invalid("send either body or messages, not both")
		}
		msgs = []broker.PublishInput{in.PublishInput}
	}
	a := accountFrom(r.Context())
	out, err := s.broker.Publish(r.Context(), a.ID, a.Plan, r.PathValue("name"), msgs)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, map[string]any{"messages": out})
	return nil
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		MaxMessages       int     `json:"max_messages"`
		WaitSeconds       float64 `json:"wait_seconds"`
		VisibilityTimeout *int64  `json:"visibility_timeout_seconds"`
	}
	if err := decodeOptional(r, &in); err != nil {
		return err
	}
	ri := broker.ReceiveInput{MaxMessages: in.MaxMessages, Wait: time.Duration(in.WaitSeconds * float64(time.Second))}
	if in.VisibilityTimeout != nil {
		d := time.Duration(*in.VisibilityTimeout) * time.Second
		ri.VisibilityTimeout = &d
	}
	msgs, err := s.broker.Receive(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), ri)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"messages": msgs})
	return nil
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Receipt  string   `json:"receipt"`
		Receipts []string `json:"receipts"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Receipt != "" {
		in.Receipts = append(in.Receipts, in.Receipt)
	}
	res, err := s.broker.Ack(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), in.Receipts)
	if err != nil {
		return err
	}
	writeJSON(w, 200, res)
	return nil
}

func (s *Server) nack(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Receipt      string   `json:"receipt"`
		DelaySeconds *float64 `json:"delay_seconds"`
		Error        string   `json:"error"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Receipt == "" {
		return errs.Invalid("receipt is required")
	}
	var delay *time.Duration
	if in.DelaySeconds != nil {
		d := time.Duration(*in.DelaySeconds * float64(time.Second))
		delay = &d
	}
	res, err := s.broker.Nack(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), in.Receipt, delay, in.Error)
	if err != nil {
		return err
	}
	writeJSON(w, 200, res)
	return nil
}

func (s *Server) extend(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Receipt           string `json:"receipt"`
		VisibilityTimeout int64  `json:"visibility_timeout_seconds"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Receipt == "" {
		return errs.Invalid("receipt is required")
	}
	until, err := s.broker.Extend(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), in.Receipt,
		time.Duration(in.VisibilityTimeout)*time.Second)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"visible_until": until})
	return nil
}

func (s *Server) peek(w http.ResponseWriter, r *http.Request) error {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	msgs, err := s.broker.Peek(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), limit)
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"messages": msgs})
	return nil
}

func (s *Server) purge(w http.ResponseWriter, r *http.Request) error {
	n, err := s.broker.Purge(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"))
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"deleted": n})
	return nil
}

func (s *Server) redrive(w http.ResponseWriter, r *http.Request) error {
	n, err := s.broker.Redrive(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"))
	if err != nil {
		return err
	}
	writeJSON(w, 200, map[string]any{"moved": n})
	return nil
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) error {
	minutes, _ := strconv.Atoi(r.URL.Query().Get("minutes"))
	m, err := s.broker.Metrics(r.Context(), accountFrom(r.Context()).ID, r.PathValue("name"), minutes)
	if err != nil {
		return err
	}
	writeJSON(w, 200, m)
	return nil
}

// --- JSON helpers ---

func decode(r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(nil, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig):
			return errs.Invalid("request body is larger than %d bytes", maxBody)
		case errors.Is(err, io.EOF):
			return errs.Invalid("request body is empty; send a JSON object")
		default:
			return errs.Invalid("invalid JSON: %s", strings.TrimPrefix(err.Error(), "json: "))
		}
	}
	return nil
}

// decodeOptional is decode, but an empty body is allowed.
func decodeOptional(r *http.Request, v any) error {
	if r.ContentLength == 0 {
		return nil
	}
	err := decode(r, v)
	if e, ok := errs.As(err); ok && strings.HasPrefix(e.Message, "request body is empty") {
		return nil
	}
	return err
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, err error) {
	e, ok := errs.As(err)
	if !ok {
		e = &errs.Error{Status: 500, Code: "internal_error", Message: "something went wrong on our side"}
	}
	writeJSON(w, e.Status, map[string]any{"error": e})
}
