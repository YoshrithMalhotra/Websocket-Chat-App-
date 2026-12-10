package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/accounts"
	"github.com/YoshrithMalhotra/streamforge/internal/api"
	"github.com/YoshrithMalhotra/streamforge/internal/broker"
	"github.com/YoshrithMalhotra/streamforge/internal/testutil"
	"github.com/YoshrithMalhotra/streamforge/sdk/go/streamforge"
	"github.com/YoshrithMalhotra/streamforge/web"
)

func init() { accounts.PasswordIterations = 1000 }

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	d := testutil.DB(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := api.New(api.Config{AllowSignups: true, Static: web.Static()}, accounts.New(d), broker.New(d, log), log)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts
}

// browser is a dashboard user with a cookie jar.
type browser struct {
	t    *testing.T
	base string
	c    *http.Client
}

func newBrowser(t *testing.T, base string) *browser {
	jar, _ := cookiejar.New(nil)
	return &browser{t: t, base: base, c: &http.Client{Jar: jar}}
}

func (b *browser) call(method, path string, in any, csrf bool) (int, map[string]any) {
	b.t.Helper()
	var body io.Reader
	if in != nil {
		j, _ := json.Marshal(in)
		body = bytes.NewReader(j)
	}
	req, _ := http.NewRequest(method, b.base+path, body)
	if csrf {
		req.Header.Set("X-StreamForge-Client", "dashboard")
	}
	resp, err := b.c.Do(req)
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func signupWithKey(t *testing.T, base, email string) (*browser, string) {
	b := newBrowser(t, base)
	if code, out := b.call("POST", "/v1/auth/signup", map[string]string{"email": email, "password": "correct horse battery"}, false); code != 201 {
		t.Fatalf("signup: %d %v", code, out)
	}
	code, out := b.call("POST", "/v1/keys", map[string]string{"name": "ci"}, true)
	if code != 201 {
		t.Fatalf("create key: %d %v", code, out)
	}
	return b, out["secret"].(string)
}

func TestAuthFlow(t *testing.T) {
	ts := newServer(t)
	b := newBrowser(t, ts.URL)
	if code, _ := b.call("GET", "/v1/account", nil, false); code != 401 {
		t.Fatalf("unauthenticated account: %d", code)
	}
	if code, _ := b.call("POST", "/v1/auth/signup", map[string]string{"email": "nope", "password": "correct horse battery"}, false); code != 400 {
		t.Fatalf("bad email: %d", code)
	}
	if code, _ := b.call("POST", "/v1/auth/signup", map[string]string{"email": "dev@example.com", "password": "short"}, false); code != 400 {
		t.Fatalf("short password: %d", code)
	}
	if code, _ := b.call("POST", "/v1/auth/signup", map[string]string{"email": "dev@example.com", "password": "correct horse battery"}, false); code != 201 {
		t.Fatalf("signup: %d", code)
	}
	code, out := b.call("GET", "/v1/account", nil, false)
	if code != 200 || out["account"].(map[string]any)["plan"] != "free" {
		t.Fatalf("account: %d %v", code, out)
	}
	// Session writes need the CSRF header.
	if code, _ := b.call("POST", "/v1/queues", map[string]string{"name": "jobs"}, false); code != 403 {
		t.Fatalf("write without csrf header: %d", code)
	}
	if code, _ := b.call("POST", "/v1/queues", map[string]string{"name": "jobs"}, true); code != 201 {
		t.Fatalf("write with csrf header: %d", code)
	}
	b.call("POST", "/v1/auth/logout", nil, false)
	if code, _ := b.call("GET", "/v1/account", nil, false); code != 401 {
		t.Fatalf("after logout: %d", code)
	}

	b2 := newBrowser(t, ts.URL)
	if code, _ := b2.call("POST", "/v1/auth/login", map[string]string{"email": "dev@example.com", "password": "wrong password!"}, false); code != 401 {
		t.Fatalf("wrong password: %d", code)
	}
	if code, _ := b2.call("POST", "/v1/auth/login", map[string]string{"email": "DEV@example.com", "password": "correct horse battery"}, false); code != 200 {
		t.Fatalf("login: %d", code)
	}
	if code, _ := b2.call("POST", "/v1/auth/signup", map[string]string{"email": "dev@example.com", "password": "correct horse battery"}, false); code != 409 {
		t.Fatalf("duplicate signup: %d", code)
	}
}

func TestAPIKeys(t *testing.T) {
	ts := newServer(t)
	b, secret := signupWithKey(t, ts.URL, "dev@example.com")
	if !strings.HasPrefix(secret, "sf_live_") {
		t.Fatalf("secret = %q", secret)
	}
	keyCall := func(method, path string) int {
		req, _ := http.NewRequest(method, ts.URL+path, nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := keyCall("GET", "/v1/queues"); code != 200 {
		t.Fatalf("key auth: %d", code)
	}
	if code := keyCall("GET", "/v1/keys"); code != 403 {
		t.Fatalf("keys must not manage keys: %d", code)
	}
	_, out := b.call("GET", "/v1/keys", nil, false)
	keys := out["keys"].([]any)
	if len(keys) != 1 || keys[0].(map[string]any)["last_used_at"] == nil {
		t.Fatalf("keys = %v", keys)
	}
	id := keys[0].(map[string]any)["id"].(string)
	if code, _ := b.call("DELETE", "/v1/keys/"+id, nil, true); code != 204 {
		t.Fatalf("revoke: %d", code)
	}
	if code := keyCall("GET", "/v1/queues"); code != 401 {
		t.Fatalf("revoked key still works: %d", code)
	}
}

func TestSDKEndToEnd(t *testing.T) {
	ts := newServer(t)
	_, secret := signupWithKey(t, ts.URL, "dev@example.com")
	ctx := context.Background()
	c := streamforge.New(secret, streamforge.WithBaseURL(ts.URL))

	info, err := c.CreateQueue(ctx, streamforge.QueueConfig{Name: "orders", MaxAttempts: 2, RetryDelay: time.Second, VisibilityTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if *info.DeadLetterQueue != "orders-dlq" || info.MaxAttempts != 2 {
		t.Fatalf("queue = %+v", info)
	}
	q := c.Queue("orders")
	type order struct {
		ID    int  `json:"id"`
		Fails bool `json:"fails"`
	}
	if _, err := q.Publish(ctx, order{ID: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.PublishBatch(ctx, []streamforge.OutgoingMessage{
		{Body: order{ID: 2}, Attributes: map[string]string{"source": "test"}},
		{Body: order{ID: 3, Fails: true}},
	}); err != nil {
		t.Fatal(err)
	}

	var processed, failures atomic.Int32
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error)
	go func() {
		done <- q.Consume(cctx, func(ctx context.Context, m *streamforge.Message) error {
			var o order
			if err := m.Decode(&o); err != nil {
				return err
			}
			if o.Fails {
				failures.Add(1)
				return errors.New("payment declined")
			}
			processed.Add(1)
			return nil
		}, streamforge.ConsumeOptions{Concurrency: 3, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	}()

	// Order 3 fails twice (max_attempts 2, 1s backoff) and lands in the DLQ.
	dlq := c.Queue("orders-dlq")
	deadline := time.Now().Add(15 * time.Second)
	for {
		qi, err := dlq.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if qi.Depth.Total == 1 && processed.Load() == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("processed=%d failures=%d dlq=%+v", processed.Load(), failures.Load(), qi.Depth)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if failures.Load() != 2 {
		t.Fatalf("failures = %d", failures.Load())
	}
	msgs, err := dlq.Receive(ctx, streamforge.ReceiveOptions{MaxMessages: 10})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("dlq receive: %v %v", msgs, err)
	}
	if _, err := msgs[0].RetryAfter(ctx, 0, nil); err != nil {
		t.Fatal(err)
	}
	if n, err := dlq.Redrive(ctx); err != nil || n != 1 {
		t.Fatalf("redrive = %d %v", n, err)
	}
	again, err := q.Receive(ctx, streamforge.ReceiveOptions{Wait: time.Second})
	if err != nil || len(again) != 1 || again[0].Attempt != 1 {
		t.Fatalf("after redrive: %+v %v", again, err)
	}
	if err := again[0].Extend(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := again[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := again[0].Ack(ctx); !streamforge.IsNotFound(err) {
		t.Fatalf("double ack: %v", err)
	}

	_, err = c.Queue("missing").Publish(ctx, "x")
	if !streamforge.IsNotFound(err) {
		t.Fatalf("missing queue: %v", err)
	}
	qs, err := c.ListQueues(ctx)
	if err != nil || len(qs) != 2 {
		t.Fatalf("list: %v %v", qs, err)
	}
	if err := c.DeleteQueue(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	if qs, _ := c.ListQueues(ctx); len(qs) != 0 {
		t.Fatalf("queues after delete: %+v", qs)
	}
}

func TestConsumeExtendsLongJobs(t *testing.T) {
	ts := newServer(t)
	_, secret := signupWithKey(t, ts.URL, "dev@example.com")
	ctx := context.Background()
	c := streamforge.New(secret, streamforge.WithBaseURL(ts.URL))
	if _, err := c.CreateQueue(ctx, streamforge.QueueConfig{Name: "slow", VisibilityTimeout: 3 * time.Second}); err != nil {
		t.Fatal(err)
	}
	q := c.Queue("slow")
	q.Publish(ctx, "long job")
	var calls atomic.Int32
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error)
	go func() {
		done <- q.Consume(cctx, func(ctx context.Context, m *streamforge.Message) error {
			calls.Add(1)
			time.Sleep(5 * time.Second) // longer than the 3s visibility timeout
			return nil
		}, streamforge.ConsumeOptions{Concurrency: 2})
	}()
	time.Sleep(6 * time.Second)
	cancel()
	<-done
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times; the lease was not extended", calls.Load())
	}
	if info, _ := q.Info(ctx); info.Depth.Total != 0 {
		t.Fatalf("message not acknowledged: %+v", info.Depth)
	}
}

func TestErrorsAndStatic(t *testing.T) {
	ts := newServer(t)
	_, secret := signupWithKey(t, ts.URL, "dev@example.com")
	do := func(method, path, body string) (int, string) {
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := do("POST", "/v1/queues", `{"name":"jobs","typo":1}`); code != 400 || !strings.Contains(body, "typo") {
		t.Fatalf("unknown field: %d %s", code, body)
	}
	if code, _ := do("POST", "/v1/queues", `{"name":"jobs"}`); code != 201 {
		t.Fatal(code)
	}
	if code, body := do("POST", "/v1/queues/jobs/messages", `{"body":{"a":1},"messages":[{"body":1}]}`); code != 400 {
		t.Fatalf("body+messages: %d %s", code, body)
	}
	if code, body := do("POST", "/v1/queues/jobs/messages", `{"body":{"a":1}}`); code != 201 || !strings.Contains(body, `"id":"msg_`) {
		t.Fatalf("publish: %d %s", code, body)
	}
	if code, body := do("POST", "/v1/queues/jobs/receive", ``); code != 200 || !strings.Contains(body, `"body":{"a":1}`) {
		t.Fatalf("receive with empty body: %d %s", code, body)
	}
	if code, body := do("GET", "/v1/queues/jobs/metrics?minutes=10", ``); code != 200 || !strings.Contains(body, `"published":1`) {
		t.Fatalf("metrics: %d %s", code, body)
	}
	if code, body := do("GET", "/v1/nope", ``); code != 404 || !strings.Contains(body, "not_found") {
		t.Fatalf("unknown endpoint: %d %s", code, body)
	}
	for _, path := range []string{"/", "/app/"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, resp.Header.Get("Content-Type"))
		}
	}
}

func TestChangePasswordAndDeleteAccount(t *testing.T) {
	ts := newServer(t)
	b, secret := signupWithKey(t, ts.URL, "dev@example.com")
	other := newBrowser(t, ts.URL)
	if code, _ := other.call("POST", "/v1/auth/login", map[string]string{"email": "dev@example.com", "password": "correct horse battery"}, false); code != 200 {
		t.Fatal(code)
	}
	if code, _ := b.call("POST", "/v1/account/password", map[string]string{"current_password": "wrong one!!", "new_password": "new password 123"}, true); code != 403 {
		t.Fatalf("wrong current password: %d", code)
	}
	if code, _ := b.call("POST", "/v1/account/password", map[string]string{"current_password": "correct horse battery", "new_password": "new password 123"}, true); code != 204 {
		t.Fatalf("change password: %d", code)
	}
	if code, _ := b.call("GET", "/v1/account", nil, false); code != 200 {
		t.Fatalf("own session should survive: %d", code)
	}
	if code, _ := other.call("GET", "/v1/account", nil, false); code != 401 {
		t.Fatalf("other sessions should end: %d", code)
	}
	if code, _ := b.call("POST", "/v1/queues", map[string]string{"name": "jobs"}, true); code != 201 {
		t.Fatal(code)
	}
	if code, _ := b.call("DELETE", "/v1/account", map[string]string{"password": "correct horse battery"}, true); code != 403 {
		t.Fatalf("delete with old password: %d", code)
	}
	if code, _ := b.call("DELETE", "/v1/account", map[string]string{"password": "new password 123"}, true); code != 204 {
		t.Fatalf("delete: %d", code)
	}
	req, _ := http.NewRequest("GET", ts.URL+"/v1/queues", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("key should die with its account: %d", resp.StatusCode)
	}
	if code, _ := newBrowser(t, ts.URL).call("POST", "/v1/auth/signup", map[string]string{"email": "dev@example.com", "password": "correct horse battery"}, false); code != 201 {
		t.Fatalf("email should be free again: %d", code)
	}
}
