package streamforge_test

// Integration tests: start a real StreamForge server and drive it with the SDK.
// Uses STREAMFORGE_BIN if set, otherwise ../../../bin/streamforge (build the
// server first with ./mvnw package at the repository root).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YoshrithMalhotra/streamforge/sdk/go/streamforge"
)

// startServer runs a server on a free port with a fresh database and returns
// its base URL and an API key.
func startServer(t *testing.T) (string, string) {
	t.Helper()
	bin := os.Getenv("STREAMFORGE_BIN")
	if bin == "" {
		bin, _ = filepath.Abs("../../../bin/streamforge")
		if _, err := os.Stat("../../../target/streamforge.jar"); err != nil {
			t.Skip("server not built: run ./mvnw package at the repository root, or set STREAMFORGE_BIN")
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(bin, "serve")
	cmd.Env = append(os.Environ(), "STREAMFORGE_ADDR="+addr, "STREAMFORGE_DB="+filepath.Join(t.TempDir(), "test.db"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	base := "http://" + addr
	for i := 0; ; i++ {
		if resp, err := http.Get(base + "/healthz"); err == nil {
			resp.Body.Close()
			break
		}
		if i == 300 { // the JVM takes a few seconds to start
			t.Fatal("server did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Sign up through the dashboard API and create a key, as a user would.
	post := func(path, cookie string, in any) *http.Response {
		j, _ := json.Marshal(in)
		req, _ := http.NewRequest("POST", base+path, bytes.NewReader(j))
		req.Header.Set("Content-Type", "application/json")
		if cookie != "" {
			req.Header.Set("Cookie", cookie)
			req.Header.Set("X-StreamForge-Client", "go-tests")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := post("/v1/auth/signup", "", map[string]string{"email": "go@example.com", "password": "correct horse battery"})
	resp.Body.Close()
	if resp.StatusCode != 201 {
		t.Fatalf("signup: %d", resp.StatusCode)
	}
	cookie := strings.Split(resp.Header.Get("Set-Cookie"), ";")[0]
	resp = post("/v1/keys", cookie, map[string]string{"name": "go tests"})
	defer resp.Body.Close()
	var key struct{ Secret string }
	if err := json.NewDecoder(resp.Body).Decode(&key); err != nil || key.Secret == "" {
		t.Fatalf("create key: %d %v", resp.StatusCode, err)
	}
	return base, key.Secret
}

func TestEndToEnd(t *testing.T) {
	base, secret := startServer(t)
	ctx := context.Background()
	c := streamforge.New(secret, streamforge.WithBaseURL(base))

	info, err := c.CreateQueue(ctx, streamforge.QueueConfig{Name: "orders", MaxAttempts: 2, RetryDelay: time.Second, VisibilityTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if info.DeadLetterQueue == nil || *info.DeadLetterQueue != "orders-dlq" || info.MaxAttempts != 2 {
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
	base, secret := startServer(t)
	ctx := context.Background()
	c := streamforge.New(secret, streamforge.WithBaseURL(base))
	if _, err := c.CreateQueue(ctx, streamforge.QueueConfig{Name: "slow", VisibilityTimeout: 3 * time.Second}); err != nil {
		t.Fatal(err)
	}
	q := c.Queue("slow")
	if _, err := q.Publish(ctx, "long job"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error)
	go func() {
		done <- q.Consume(cctx, func(ctx context.Context, m *streamforge.Message) error {
			calls.Add(1)
			time.Sleep(5 * time.Second) // longer than the 3s visibility timeout
			return nil
		}, streamforge.ConsumeOptions{Concurrency: 2, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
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
