// Package streamforge is the Go SDK for StreamForge, a managed message queue.
//
//	client := streamforge.New(os.Getenv("STREAMFORGE_API_KEY"))
//	emails := client.Queue("emails")
//
//	// Producer
//	_, err := emails.Publish(ctx, map[string]string{"to": "ana@example.com"})
//
//	// Consumer: acknowledges on nil, retries on error
//	err = emails.Consume(ctx, func(ctx context.Context, m *streamforge.Message) error {
//		var job struct{ To string }
//		if err := m.Decode(&job); err != nil {
//			return err
//		}
//		return sendEmail(job.To)
//	}, streamforge.ConsumeOptions{Concurrency: 5})
package streamforge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// DefaultBaseURL is used when neither WithBaseURL nor STREAMFORGE_URL is set.
const DefaultBaseURL = "http://localhost:8080"

// Client talks to the StreamForge API. It is safe for concurrent use.
type Client struct {
	apiKey     string
	baseURL    string
	http       *http.Client
	maxRetries int
}

// Option configures a Client.
type Option func(*Client)

// WithBaseURL points the client at another StreamForge server, such as a self-hosted one.
func WithBaseURL(u string) Option { return func(c *Client) { c.baseURL = strings.TrimRight(u, "/") } }

// WithHTTPClient replaces the HTTP client. Its timeout must exceed 20s to allow long polling.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithMaxRetries sets how often a request is retried after a network error,
// a 429 or a 5xx response. The default is 3.
func WithMaxRetries(n int) Option { return func(c *Client) { c.maxRetries = n } }

// New returns a client authenticated with an API key from the dashboard.
// It connects to STREAMFORGE_URL, or DefaultBaseURL if that is unset;
// WithBaseURL overrides both.
func New(apiKey string, opts ...Option) *Client {
	c := &Client{apiKey: apiKey, baseURL: DefaultBaseURL, http: &http.Client{Timeout: 60 * time.Second}, maxRetries: 3}
	if u := os.Getenv("STREAMFORGE_URL"); u != "" {
		c.baseURL = strings.TrimRight(u, "/")
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// APIError is an error response from StreamForge.
type APIError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("streamforge: %s (%d %s)", e.Message, e.Status, e.Code)
}

// IsNotFound reports whether err is a 404 from StreamForge.
func IsNotFound(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			wait := time.Duration(100*(1<<attempt))*time.Millisecond + time.Duration(rand.IntN(100))*time.Millisecond
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		retry, err := c.once(ctx, method, path, body, out)
		if err == nil || !retry {
			return err
		}
		lastErr = err
	}
	return lastErr
}

func (c *Client) once(ctx context.Context, method, path string, body []byte, out any) (retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("User-Agent", "streamforge-go/"+Version)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return ctx.Err() == nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return true, err
	}
	if resp.StatusCode >= 400 {
		var env struct {
			Error *APIError `json:"error"`
		}
		if json.Unmarshal(data, &env) != nil || env.Error == nil {
			env.Error = &APIError{Code: "http_error", Message: strings.TrimSpace(string(data))}
		}
		env.Error.Status = resp.StatusCode
		return resp.StatusCode == 429 || resp.StatusCode >= 500, env.Error
	}
	if out != nil && len(data) > 0 {
		return false, json.Unmarshal(data, out)
	}
	return false, nil
}

// Version is the SDK version.
const Version = "0.1.0"

// --- queues ---

// QueueConfig configures a queue. Zero values take the server's defaults.
type QueueConfig struct {
	Name              string
	VisibilityTimeout time.Duration // how long a received message stays hidden (default 30s)
	MaxAttempts       int           // deliveries before dead-lettering (default 5)
	RetryDelay        time.Duration // base of the exponential retry backoff (default 10s)
	Retention         time.Duration // how long unprocessed messages are kept
	NoDeadLetterQueue bool          // discard messages that use up their attempts
	DeadLetterQueue   string        // use this existing queue instead of creating "<name>-dlq"
}

// QueueInfo describes a queue.
type QueueInfo struct {
	ID                       string    `json:"id"`
	Name                     string    `json:"name"`
	VisibilityTimeoutSeconds int64     `json:"visibility_timeout_seconds"`
	MaxAttempts              int       `json:"max_attempts"`
	RetryDelaySeconds        int64     `json:"retry_delay_seconds"`
	RetentionSeconds         int64     `json:"retention_seconds"`
	DeadLetterQueue          *string   `json:"dead_letter_queue"`
	IsDeadLetter             bool      `json:"is_dead_letter"`
	CreatedAt                time.Time `json:"created_at"`
	Depth                    struct {
		Available int64 `json:"available"`
		InFlight  int64 `json:"in_flight"`
		Delayed   int64 `json:"delayed"`
		Total     int64 `json:"total"`
	} `json:"depth"`
}

func seconds(d time.Duration) *int64 {
	if d == 0 {
		return nil
	}
	s := int64(d / time.Second)
	return &s
}

// CreateQueue creates a queue.
func (c *Client) CreateQueue(ctx context.Context, cfg QueueConfig) (*QueueInfo, error) {
	in := map[string]any{"name": cfg.Name}
	if v := seconds(cfg.VisibilityTimeout); v != nil {
		in["visibility_timeout_seconds"] = *v
	}
	if v := seconds(cfg.RetryDelay); v != nil {
		in["retry_delay_seconds"] = *v
	}
	if v := seconds(cfg.Retention); v != nil {
		in["retention_seconds"] = *v
	}
	if cfg.MaxAttempts > 0 {
		in["max_attempts"] = cfg.MaxAttempts
	}
	if cfg.NoDeadLetterQueue {
		in["dead_letter"] = false
	}
	if cfg.DeadLetterQueue != "" {
		in["dead_letter_queue"] = cfg.DeadLetterQueue
	}
	var out QueueInfo
	return &out, c.do(ctx, "POST", "/v1/queues", in, &out)
}

// ListQueues lists the account's queues.
func (c *Client) ListQueues(ctx context.Context) ([]QueueInfo, error) {
	var out struct {
		Queues []QueueInfo `json:"queues"`
	}
	err := c.do(ctx, "GET", "/v1/queues", nil, &out)
	return out.Queues, err
}

// DeleteQueue deletes a queue and its messages.
func (c *Client) DeleteQueue(ctx context.Context, name string) error {
	return c.do(ctx, "DELETE", "/v1/queues/"+url.PathEscape(name), nil, nil)
}

// Queue returns a handle for publishing to and consuming from a queue.
// It does not contact the server.
func (c *Client) Queue(name string) *Queue { return &Queue{c: c, name: name} }

// Queue is a handle on one queue.
type Queue struct {
	c    *Client
	name string
}

// Name returns the queue's name.
func (q *Queue) Name() string { return q.name }

func (q *Queue) path(suffix string) string { return "/v1/queues/" + url.PathEscape(q.name) + suffix }

// Info fetches the queue's settings and depth.
func (q *Queue) Info(ctx context.Context) (*QueueInfo, error) {
	var out QueueInfo
	return &out, q.c.do(ctx, "GET", q.path(""), nil, &out)
}

// OutgoingMessage is a message to publish.
type OutgoingMessage struct {
	Body       any               // encoded as JSON
	Attributes map[string]string // optional metadata, e.g. a content type or trace id
	Delay      time.Duration     // hide the message for this long (max 15m)
}

type outgoing struct {
	Body         json.RawMessage   `json:"body"`
	Attributes   map[string]string `json:"attributes,omitempty"`
	DelaySeconds int64             `json:"delay_seconds,omitempty"`
}

// Published identifies a stored message.
type Published struct {
	ID          string    `json:"id"`
	AvailableAt time.Time `json:"available_at"`
}

// Publish sends one message whose body is v encoded as JSON, and returns its id.
func (q *Queue) Publish(ctx context.Context, v any) (string, error) {
	out, err := q.PublishBatch(ctx, []OutgoingMessage{{Body: v}})
	if err != nil {
		return "", err
	}
	return out[0].ID, nil
}

// PublishBatch sends up to 100 messages in one request. Either all are stored or none.
func (q *Queue) PublishBatch(ctx context.Context, msgs []OutgoingMessage) ([]Published, error) {
	in := make([]outgoing, len(msgs))
	for i, m := range msgs {
		b, err := json.Marshal(m.Body)
		if err != nil {
			return nil, fmt.Errorf("streamforge: encode message %d: %w", i, err)
		}
		in[i] = outgoing{Body: b, Attributes: m.Attributes, DelaySeconds: int64(m.Delay / time.Second)}
	}
	var out struct {
		Messages []Published `json:"messages"`
	}
	err := q.c.do(ctx, "POST", q.path("/messages"), map[string]any{"messages": in}, &out)
	return out.Messages, err
}

// ReceiveOptions controls Receive.
type ReceiveOptions struct {
	MaxMessages       int           // 1-100, default 1
	Wait              time.Duration // long-poll up to this long when the queue is empty (max 20s)
	VisibilityTimeout time.Duration // override the queue's visibility timeout
}

// Receive leases messages. Acknowledge each with Ack once processed, or it
// will be delivered again after its visibility timeout.
func (q *Queue) Receive(ctx context.Context, opts ReceiveOptions) ([]*Message, error) {
	in := map[string]any{"max_messages": max(opts.MaxMessages, 1), "wait_seconds": opts.Wait.Seconds()}
	if v := seconds(opts.VisibilityTimeout); v != nil {
		in["visibility_timeout_seconds"] = *v
	}
	var out struct {
		Messages []*Message `json:"messages"`
	}
	if err := q.c.do(ctx, "POST", q.path("/receive"), in, &out); err != nil {
		return nil, err
	}
	now := time.Now()
	for _, m := range out.Messages {
		m.q, m.receivedAt = q, now
	}
	return out.Messages, nil
}

// Purge deletes every message on the queue.
func (q *Queue) Purge(ctx context.Context) (int64, error) {
	var out struct {
		Deleted int64 `json:"deleted"`
	}
	err := q.c.do(ctx, "POST", q.path("/purge"), map[string]any{}, &out)
	return out.Deleted, err
}

// Redrive moves this dead-letter queue's messages back to the queues they came from.
func (q *Queue) Redrive(ctx context.Context) (int64, error) {
	var out struct {
		Moved int64 `json:"moved"`
	}
	err := q.c.do(ctx, "POST", q.path("/redrive"), map[string]any{}, &out)
	return out.Moved, err
}

// Message is a received message.
type Message struct {
	ID           string            `json:"id"`
	Body         json.RawMessage   `json:"body"`
	Attributes   map[string]string `json:"attributes"`
	Attempt      int               `json:"attempt"` // 1 on first delivery
	Receipt      string            `json:"receipt"`
	EnqueuedAt   time.Time         `json:"enqueued_at"`
	VisibleUntil time.Time         `json:"visible_until"`

	q          *Queue
	receivedAt time.Time
}

// Decode unmarshals the message body into v.
func (m *Message) Decode(v any) error { return json.Unmarshal(m.Body, v) }

// Ack acknowledges the message, deleting it from the queue.
func (m *Message) Ack(ctx context.Context) error {
	var out struct {
		Acked int `json:"acked"`
	}
	if err := m.q.c.do(ctx, "POST", m.q.path("/ack"), map[string]any{"receipt": m.Receipt}, &out); err != nil {
		return err
	}
	if out.Acked == 0 {
		return &APIError{Status: 404, Code: "not_found", Message: "receipt expired: the message was already acknowledged or re-delivered"}
	}
	return nil
}

// NackResult reports what happened to a failed message.
type NackResult struct {
	Status  string     `json:"status"` // retrying, dead_lettered or discarded
	RetryAt *time.Time `json:"retry_at"`
}

// Nack reports that processing failed. The message is retried with the
// queue's backoff, or dead-lettered after its last attempt. reason is stored
// with the message and shown in the dashboard.
func (m *Message) Nack(ctx context.Context, reason error) (*NackResult, error) {
	in := map[string]any{"receipt": m.Receipt}
	if reason != nil {
		in["error"] = reason.Error()
	}
	var out NackResult
	return &out, m.q.c.do(ctx, "POST", m.q.path("/nack"), in, &out)
}

// RetryAfter is Nack with an explicit delay instead of the queue's backoff.
func (m *Message) RetryAfter(ctx context.Context, delay time.Duration, reason error) (*NackResult, error) {
	in := map[string]any{"receipt": m.Receipt, "delay_seconds": delay.Seconds()}
	if reason != nil {
		in["error"] = reason.Error()
	}
	var out NackResult
	return &out, m.q.c.do(ctx, "POST", m.q.path("/nack"), in, &out)
}

// Extend keeps the message hidden for d more, counted from now.
func (m *Message) Extend(ctx context.Context, d time.Duration) error {
	var out struct {
		VisibleUntil time.Time `json:"visible_until"`
	}
	err := m.q.c.do(ctx, "POST", m.q.path("/extend"),
		map[string]any{"receipt": m.Receipt, "visibility_timeout_seconds": int64(max(d/time.Second, 1))}, &out)
	if err == nil {
		m.VisibleUntil = out.VisibleUntil
	}
	return err
}
