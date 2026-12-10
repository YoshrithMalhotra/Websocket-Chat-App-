package broker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/errs"
	"github.com/YoshrithMalhotra/streamforge/internal/testutil"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func setup(t *testing.T) (*Broker, *clock, string) {
	t.Helper()
	d := testutil.DB(t)
	acct := testutil.Account(t, d, "acct1", "free")
	b := New(d, nil)
	c := &clock{t: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	b.SetClock(c.now)
	return b, c, acct
}

func ptr[T any](v T) *T { return &v }

func body(s string) json.RawMessage { b, _ := json.Marshal(s); return b }

func mustCreate(t *testing.T, b *Broker, acct string, in CreateQueueInput) *Queue {
	t.Helper()
	q, err := b.CreateQueue(context.Background(), acct, "free", in)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func mustPublish(t *testing.T, b *Broker, acct, queue string, bodies ...string) []Published {
	t.Helper()
	var in []PublishInput
	for _, s := range bodies {
		in = append(in, PublishInput{Body: body(s)})
	}
	out, err := b.Publish(context.Background(), acct, "free", queue, in)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustReceive(t *testing.T, b *Broker, acct, queue string, n int) []Message {
	t.Helper()
	out, err := b.Receive(context.Background(), acct, queue, ReceiveInput{MaxMessages: n})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func errCode(err error) string {
	if e, ok := errs.As(err); ok {
		return e.Code
	}
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestCreateQueueMakesDeadLetterQueue(t *testing.T) {
	b, _, acct := setup(t)
	q := mustCreate(t, b, acct, CreateQueueInput{Name: "emails"})
	if q.DeadLetterQueue == nil || *q.DeadLetterQueue != "emails-dlq" {
		t.Fatalf("dead letter queue = %v", q.DeadLetterQueue)
	}
	if q.VisibilityTimeoutSeconds != 30 || q.MaxAttempts != 5 || q.RetentionSeconds != 3*24*3600 {
		t.Fatalf("unexpected defaults: %+v", q)
	}
	qs, err := b.ListQueues(context.Background(), acct)
	if err != nil {
		t.Fatal(err)
	}
	if len(qs) != 2 || qs[0].Name != "emails" || !qs[1].IsDeadLetter {
		t.Fatalf("queues = %+v", qs)
	}
	if _, err := b.CreateQueue(context.Background(), acct, "free", CreateQueueInput{Name: "emails"}); errCode(err) != "conflict" {
		t.Fatalf("duplicate: %v", err)
	}
	if _, err := b.CreateQueue(context.Background(), acct, "free", CreateQueueInput{Name: "bad name!"}); errCode(err) != "invalid_request" {
		t.Fatalf("bad name: %v", err)
	}
	noDLQ := mustCreate(t, b, acct, CreateQueueInput{Name: "plain", DeadLetter: ptr(false)})
	if noDLQ.DeadLetterQueue != nil {
		t.Fatal("expected no dead letter queue")
	}
	if err := b.DeleteQueue(context.Background(), acct, "emails"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.GetQueue(context.Background(), acct, "emails-dlq"); errCode(err) != "not_found" {
		t.Fatalf("dlq should be deleted with its queue: %v", err)
	}
}

func TestQueueLimit(t *testing.T) {
	b, _, acct := setup(t)
	for i := 0; i < 10; i++ {
		mustCreate(t, b, acct, CreateQueueInput{Name: "q" + string(rune('a'+i))})
	}
	if _, err := b.CreateQueue(context.Background(), acct, "free", CreateQueueInput{Name: "one-more"}); errCode(err) != "plan_limit_exceeded" {
		t.Fatalf("expected plan limit, got %v", err)
	}
	if _, err := b.CreateQueue(context.Background(), acct, "pro", CreateQueueInput{Name: "one-more"}); err != nil {
		t.Fatalf("pro plan should allow more queues: %v", err)
	}
}

func TestPublishReceiveAck(t *testing.T) {
	b, c, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs"})
	mustPublish(t, b, acct, "jobs", "a", "b", "c")

	got := mustReceive(t, b, acct, "jobs", 2)
	if len(got) != 2 || string(got[0].Body) != `"a"` || string(got[1].Body) != `"b"` || got[0].Attempt != 1 {
		t.Fatalf("received %+v", got)
	}
	q, _ := b.GetQueue(ctx, acct, "jobs")
	if q.Depth.Available != 1 || q.Depth.InFlight != 2 {
		t.Fatalf("depth = %+v", q.Depth)
	}
	c.advance(1500 * time.Millisecond)
	res, err := b.Ack(ctx, acct, "jobs", []string{got[0].Receipt, got[1].Receipt, "rcpt_bogus"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Acked != 2 || len(res.NotFound) != 1 {
		t.Fatalf("ack = %+v", res)
	}
	m, err := b.Metrics(ctx, acct, "jobs", 5)
	if err != nil {
		t.Fatal(err)
	}
	if m.Totals.Published != 3 || m.Totals.Delivered != 2 || m.Totals.Acked != 2 || *m.Totals.AvgLatencyMS != 1500 {
		t.Fatalf("totals = %+v", m.Totals)
	}
	if m.Depth.Available != 1 || m.OldestAvailableAgeSecs == nil {
		t.Fatalf("metrics depth = %+v", m)
	}
	u, err := b.Usage(ctx, acct, "free")
	if err != nil {
		t.Fatal(err)
	}
	if u.MessagesPublished != 3 || u.Queues != 1 || u.StoredMessages != 1 {
		t.Fatalf("usage = %+v", u)
	}
}

func TestVisibilityTimeoutRedelivers(t *testing.T) {
	b, c, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs", VisibilityTimeoutSeconds: ptr(int64(10))})
	mustPublish(t, b, acct, "jobs", "x")
	first := mustReceive(t, b, acct, "jobs", 1)
	if len(mustReceive(t, b, acct, "jobs", 1)) != 0 {
		t.Fatal("message should be invisible while in flight")
	}
	c.advance(5 * time.Second)
	if _, err := b.Extend(ctx, acct, "jobs", first[0].Receipt, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	c.advance(6 * time.Second) // 11s after receive, but extended to 15s
	if len(mustReceive(t, b, acct, "jobs", 1)) != 0 {
		t.Fatal("extend should keep the message invisible")
	}
	c.advance(5 * time.Second)
	second := mustReceive(t, b, acct, "jobs", 1)
	if len(second) != 1 || second[0].ID != first[0].ID || second[0].Attempt != 2 {
		t.Fatalf("redelivery = %+v", second)
	}
	res, _ := b.Ack(ctx, acct, "jobs", []string{first[0].Receipt})
	if res.Acked != 0 {
		t.Fatal("stale receipt must not ack a redelivered message")
	}
}

func TestNackRetriesThenDeadLetters(t *testing.T) {
	b, c, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs", MaxAttempts: ptr(3), RetryDelaySeconds: ptr(int64(2))})
	mustPublish(t, b, acct, "jobs", "boom")

	wantDelays := []time.Duration{2 * time.Second, 4 * time.Second}
	for i, delay := range wantDelays {
		m := mustReceive(t, b, acct, "jobs", 1)
		if len(m) != 1 || m[0].Attempt != i+1 {
			t.Fatalf("attempt %d: %+v", i+1, m)
		}
		res, err := b.Nack(ctx, acct, "jobs", m[0].Receipt, nil, "failed")
		if err != nil {
			t.Fatal(err)
		}
		if res.Status != "retrying" || res.RetryAt.Sub(c.now()) != delay {
			t.Fatalf("nack %d = %+v", i+1, res)
		}
		c.advance(delay - time.Millisecond)
		if len(mustReceive(t, b, acct, "jobs", 1)) != 0 {
			t.Fatal("message visible before its backoff ended")
		}
		c.advance(time.Millisecond)
	}
	m := mustReceive(t, b, acct, "jobs", 1)
	res, err := b.Nack(ctx, acct, "jobs", m[0].Receipt, nil, "still failing")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "dead_lettered" {
		t.Fatalf("final nack = %+v", res)
	}
	peek, err := b.Peek(ctx, acct, "jobs-dlq", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(peek) != 1 || *peek[0].LastError != "still failing" || *peek[0].SourceQueue != "jobs" {
		t.Fatalf("dlq peek = %+v", peek)
	}
	n, err := b.Redrive(ctx, acct, "jobs-dlq")
	if err != nil || n != 1 {
		t.Fatalf("redrive = %d, %v", n, err)
	}
	again := mustReceive(t, b, acct, "jobs", 1)
	if len(again) != 1 || again[0].Attempt != 1 {
		t.Fatalf("after redrive = %+v", again)
	}
	mt, _ := b.Metrics(ctx, acct, "jobs", 5)
	if mt.Totals.Retried != 2 || mt.Totals.DeadLettered != 1 {
		t.Fatalf("metrics = %+v", mt.Totals)
	}
}

func TestTimedOutLastAttemptIsDeadLettered(t *testing.T) {
	b, c, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs", MaxAttempts: ptr(1), VisibilityTimeoutSeconds: ptr(int64(5))})
	mustPublish(t, b, acct, "jobs", "crashy")
	mustReceive(t, b, acct, "jobs", 1)
	c.advance(6 * time.Second)
	if err := b.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mustReceive(t, b, acct, "jobs-dlq", 1); len(got) != 1 || string(got[0].Body) != `"crashy"` {
		t.Fatalf("dlq = %+v", got)
	}
	if got := mustReceive(t, b, acct, "jobs", 1); len(got) != 0 {
		t.Fatalf("source should be empty: %+v", got)
	}
}

func TestNoDeadLetterQueueDiscards(t *testing.T) {
	b, _, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs", MaxAttempts: ptr(1), DeadLetter: ptr(false)})
	mustPublish(t, b, acct, "jobs", "x")
	m := mustReceive(t, b, acct, "jobs", 1)
	res, err := b.Nack(ctx, acct, "jobs", m[0].Receipt, nil, "")
	if err != nil || res.Status != "discarded" {
		t.Fatalf("nack = %+v, %v", res, err)
	}
}

func TestDelayAndRetention(t *testing.T) {
	b, c, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs", RetentionSeconds: ptr(int64(120))})
	if _, err := b.Publish(ctx, acct, "free", "jobs", []PublishInput{{Body: body("later"), DelaySeconds: 30}}); err != nil {
		t.Fatal(err)
	}
	q, _ := b.GetQueue(ctx, acct, "jobs")
	if q.Depth.Delayed != 1 {
		t.Fatalf("depth = %+v", q.Depth)
	}
	if len(mustReceive(t, b, acct, "jobs", 1)) != 0 {
		t.Fatal("delayed message delivered early")
	}
	c.advance(30 * time.Second)
	m := mustReceive(t, b, acct, "jobs", 1)
	if len(m) != 1 {
		t.Fatal("delayed message not delivered")
	}
	b.Nack(ctx, acct, "jobs", m[0].Receipt, ptr(time.Duration(0)), "")
	c.advance(2 * time.Minute)
	if err := b.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	q, _ = b.GetQueue(ctx, acct, "jobs")
	if q.Depth.Total != 0 {
		t.Fatalf("expired message kept: %+v", q.Depth)
	}
	if _, err := b.CreateQueue(ctx, acct, "free", CreateQueueInput{Name: "long", RetentionSeconds: ptr(int64(30 * 24 * 3600))}); errCode(err) != "invalid_request" {
		t.Fatalf("retention above plan max: %v", err)
	}
}

func TestMonthlyMessageLimit(t *testing.T) {
	b, _, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs"})
	if _, err := b.db.W.Exec(`INSERT INTO usage (account_id, period, messages_published) VALUES (?, '2026-12', 99999)`, acct); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, b, acct, "jobs", "last one")
	if _, err := b.Publish(ctx, acct, "free", "jobs", []PublishInput{{Body: body("over")}}); errCode(err) != "plan_limit_exceeded" {
		t.Fatalf("expected limit, got %v", err)
	}
}

func TestPublishValidation(t *testing.T) {
	b, _, acct := setup(t)
	ctx := context.Background()
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs"})
	cases := []PublishInput{
		{Body: nil},
		{Body: json.RawMessage(`null`)},
		{Body: json.RawMessage(`{bad`)},
		{Body: body("x"), DelaySeconds: 901},
		{Body: json.RawMessage(`"` + string(make([]byte, 0)) + `"`), Attributes: map[string]string{"": "v"}},
	}
	for i, in := range cases {
		if _, err := b.Publish(ctx, acct, "free", "jobs", []PublishInput{in}); errCode(err) != "invalid_request" {
			t.Errorf("case %d: expected invalid_request, got %v", i, err)
		}
	}
	if _, err := b.Publish(ctx, acct, "free", "missing", []PublishInput{{Body: body("x")}}); errCode(err) != "not_found" {
		t.Errorf("missing queue: %v", err)
	}
	out, err := b.Publish(ctx, acct, "free", "jobs", []PublishInput{{Body: json.RawMessage(`{ "order": 42 }`), Attributes: map[string]string{"type": "order"}}})
	if err != nil {
		t.Fatal(err)
	}
	m := mustReceive(t, b, acct, "jobs", 1)
	if m[0].ID != out[0].ID || string(m[0].Body) != `{"order":42}` || m[0].Attributes["type"] != "order" {
		t.Fatalf("round trip = %+v", m[0])
	}
}

func TestLongPollWakesOnPublish(t *testing.T) {
	b, _, acct := setup(t)
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs"})
	done := make(chan []Message)
	start := time.Now()
	go func() {
		m, err := b.Receive(context.Background(), acct, "jobs", ReceiveInput{MaxMessages: 1, Wait: 10 * time.Second})
		if err != nil {
			t.Error(err)
		}
		done <- m
	}()
	time.Sleep(100 * time.Millisecond)
	mustPublish(t, b, acct, "jobs", "wake")
	select {
	case m := <-done:
		if len(m) != 1 {
			t.Fatalf("got %+v", m)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatal("long poll was not woken promptly")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll never returned")
	}
}

func TestAccountsAreIsolated(t *testing.T) {
	b, _, acct := setup(t)
	other := testutil.Account(t, b.db, "acct2", "free")
	mustCreate(t, b, acct, CreateQueueInput{Name: "jobs"})
	mustPublish(t, b, acct, "jobs", "secret")
	if _, err := b.Receive(context.Background(), other, "jobs", ReceiveInput{MaxMessages: 1}); errCode(err) != "not_found" {
		t.Fatalf("other account reached queue: %v", err)
	}
	mustCreate(t, b, other, CreateQueueInput{Name: "jobs"})
	if got := mustReceive(t, b, other, "jobs", 10); len(got) != 0 {
		t.Fatalf("other account saw messages: %+v", got)
	}
}

func TestBackoffCaps(t *testing.T) {
	if got := backoff(10*time.Second, 1); got != 10*time.Second {
		t.Fatal(got)
	}
	if got := backoff(10*time.Second, 4); got != 80*time.Second {
		t.Fatal(got)
	}
	if got := backoff(10*time.Second, 60); got != MaxRetryDelay {
		t.Fatal(got)
	}
}
