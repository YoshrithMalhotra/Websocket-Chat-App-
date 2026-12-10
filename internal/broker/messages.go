package broker

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/errs"
	"github.com/YoshrithMalhotra/streamforge/internal/ids"
	"github.com/YoshrithMalhotra/streamforge/internal/plans"
)

// PublishInput is one message to publish.
type PublishInput struct {
	Body         json.RawMessage   `json:"body"`
	Attributes   map[string]string `json:"attributes,omitempty"`
	DelaySeconds int64             `json:"delay_seconds,omitempty"`
}

// Published identifies a message that was stored.
type Published struct {
	ID          string    `json:"id"`
	AvailableAt time.Time `json:"available_at"`
}

// Message is a message delivered to a consumer.
type Message struct {
	ID           string            `json:"id"`
	Body         json.RawMessage   `json:"body"`
	Attributes   map[string]string `json:"attributes"`
	Attempt      int               `json:"attempt"` // 1 on first delivery
	Receipt      string            `json:"receipt"`
	EnqueuedAt   time.Time         `json:"enqueued_at"`
	VisibleUntil time.Time         `json:"visible_until"`
	seq          int64
}

// ReceiveInput controls a receive call.
type ReceiveInput struct {
	MaxMessages       int
	Wait              time.Duration  // long-poll for up to this long when the queue is empty
	VisibilityTimeout *time.Duration // overrides the queue's default for these messages
}

// PeekedMessage is a message as seen by the dashboard, without leasing it.
type PeekedMessage struct {
	ID          string            `json:"id"`
	Body        json.RawMessage   `json:"body"`
	Attributes  map[string]string `json:"attributes"`
	State       string            `json:"state"` // available, in_flight or delayed
	Attempts    int               `json:"attempts"`
	EnqueuedAt  time.Time         `json:"enqueued_at"`
	VisibleAt   time.Time         `json:"visible_at"`
	LastError   *string           `json:"last_error"`
	SourceQueue *string           `json:"source_queue"`
}

// AckResult reports which receipts were acknowledged.
type AckResult struct {
	Acked    int      `json:"acked"`
	NotFound []string `json:"not_found"`
}

// NackResult reports what happened to a negatively acknowledged message.
type NackResult struct {
	Status  string     `json:"status"` // "retrying", "dead_lettered" or "discarded"
	RetryAt *time.Time `json:"retry_at,omitempty"`
}

func validateMessage(i int, m *PublishInput) error {
	prefix := ""
	if i >= 0 {
		prefix = "messages[" + strconv.Itoa(i) + "]."
	}
	body := strings.TrimSpace(string(m.Body))
	if body == "" || body == "null" {
		return errs.Invalid("%sbody is required", prefix)
	}
	if !json.Valid(m.Body) {
		return errs.Invalid("%sbody must be valid JSON", prefix)
	}
	if len(m.Body) > MaxMessageBytes {
		return errs.Invalid("%sbody is %d bytes; the limit is %d", prefix, len(m.Body), MaxMessageBytes)
	}
	if len(m.Attributes) > MaxAttributes {
		return errs.Invalid("%sattributes: at most %d allowed", prefix, MaxAttributes)
	}
	for k, v := range m.Attributes {
		if k == "" || len(k) > 128 || len(v) > 1024 {
			return errs.Invalid("%sattributes: keys must be 1-128 bytes and values at most 1024 bytes", prefix)
		}
	}
	if m.DelaySeconds < 0 || time.Duration(m.DelaySeconds)*time.Second > MaxDelay {
		return errs.Invalid("%sdelay_seconds must be between 0 and %d", prefix, int64(MaxDelay/time.Second))
	}
	return nil
}

func usagePeriod(t time.Time) string { return t.UTC().Format("2006-01") }

// Publish stores messages on a queue. It counts toward the account's monthly
// message allowance and fails, storing nothing, if the batch would exceed it.
func (b *Broker) Publish(ctx context.Context, accountID, planID, queue string, msgs []PublishInput) ([]Published, error) {
	if len(msgs) == 0 {
		return nil, errs.Invalid("no messages to publish")
	}
	if len(msgs) > MaxBatch {
		return nil, errs.Invalid("at most %d messages per request", MaxBatch)
	}
	for i := range msgs {
		idx := i
		if len(msgs) == 1 {
			idx = -1
		}
		if err := validateMessage(idx, &msgs[i]); err != nil {
			return nil, err
		}
	}
	plan := plans.Get(planID)
	now := b.now()
	nowMS := now.UnixMilli()
	out := make([]Published, 0, len(msgs))
	var queueID string
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		queueID = q.ID
		period := usagePeriod(now)
		var used int64
		err = tx.QueryRowContext(ctx, `SELECT messages_published FROM usage WHERE account_id=? AND period=?`, accountID, period).Scan(&used)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if used+int64(len(msgs)) > plan.MessagesPerMonth {
			return errs.LimitExceeded("the %s plan allows %d messages a month and %d have been published in %s",
				plan.Name, plan.MessagesPerMonth, used, period)
		}
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO messages (id, queue_id, body, attributes, visible_at, enqueued_at, expires_at)
			VALUES (?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, m := range msgs {
			var attrs any
			if len(m.Attributes) > 0 {
				a, _ := json.Marshal(m.Attributes)
				attrs = string(a)
			}
			visible := nowMS + m.DelaySeconds*1000
			id := ids.New("msg")
			if _, err := stmt.ExecContext(ctx, id, q.ID, compactJSON(m.Body), attrs, visible, nowMS, nowMS+q.retentionMS); err != nil {
				return err
			}
			out = append(out, Published{ID: id, AvailableAt: time.UnixMilli(visible).UTC()})
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO usage (account_id, period, messages_published) VALUES (?,?,?)
			ON CONFLICT(account_id, period) DO UPDATE SET messages_published = messages_published + excluded.messages_published`,
			accountID, period, len(msgs)); err != nil {
			return err
		}
		return bumpStats(ctx, tx, q.ID, nowMS, statDelta{published: int64(len(msgs))})
	})
	if err != nil {
		return nil, err
	}
	b.notify.signal(queueID)
	return out, nil
}

func compactJSON(raw json.RawMessage) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return string(raw)
	}
	return buf.String()
}

// Receive leases up to MaxMessages available messages. Each stays invisible
// to other consumers until its visibility timeout passes; acknowledge it with
// Ack before then or it will be delivered again. With Wait > 0, Receive
// long-polls until a message arrives, the wait ends, or ctx is done.
func (b *Broker) Receive(ctx context.Context, accountID, queue string, in ReceiveInput) ([]Message, error) {
	if in.MaxMessages <= 0 {
		in.MaxMessages = 1
	}
	if in.MaxMessages > MaxReceive {
		return nil, errs.Invalid("max_messages must be between 1 and %d", MaxReceive)
	}
	if in.Wait < 0 || in.Wait > MaxWait {
		return nil, errs.Invalid("wait_seconds must be between 0 and %d", int64(MaxWait/time.Second))
	}
	if in.VisibilityTimeout != nil && (*in.VisibilityTimeout < time.Second || *in.VisibilityTimeout > MaxVisibilityTimeout) {
		return nil, errs.Invalid("visibility_timeout_seconds must be between 1 and %d", int64(MaxVisibilityTimeout/time.Second))
	}
	q, err := getQueue(ctx, b.db.R, accountID, queue)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(in.Wait)
	for {
		wake := b.notify.wait(q.ID)
		msgs, err := b.receiveOnce(ctx, accountID, queue, in)
		if err != nil || len(msgs) > 0 || in.Wait == 0 {
			return msgs, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return msgs, nil
		}
		// Messages can also become available as delays and visibility
		// timeouts pass, which nothing signals, so re-check every second.
		t := time.NewTimer(min(remaining, time.Second))
		select {
		case <-wake:
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return []Message{}, nil
		}
		t.Stop()
	}
}

func (b *Broker) receiveOnce(ctx context.Context, accountID, queue string, in ReceiveInput) ([]Message, error) {
	now := b.nowMS()
	out := []Message{}
	var dlq string
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		vis := q.visibilityMS
		if in.VisibilityTimeout != nil {
			vis = in.VisibilityTimeout.Milliseconds()
		}
		moved, err := b.deadLetter(ctx, tx, q, now, `visible_at <= ? AND attempts >= ?`, now, q.MaxAttempts)
		if err != nil {
			return err
		}
		if moved > 0 {
			dlq = q.deadLetterQueueID
		}
		rows, err := tx.QueryContext(ctx, `UPDATE messages
			SET receipt = 'rcpt_' || lower(hex(randomblob(16))), attempts = attempts + 1, visible_at = ?, received_at = ?
			WHERE seq IN (
				SELECT seq FROM messages
				WHERE queue_id = ? AND visible_at <= ? AND expires_at > ? AND attempts < ?
				ORDER BY visible_at, seq LIMIT ?)
			RETURNING seq, id, body, attributes, attempts, receipt, enqueued_at, visible_at`,
			now+vis, now, q.ID, now, now, q.MaxAttempts, in.MaxMessages)
		if err != nil {
			return err
		}
		for rows.Next() {
			var m Message
			var attrs sql.NullString
			var body string
			var enq, vis int64
			if err := rows.Scan(&m.seq, &m.ID, &body, &attrs, &m.Attempt, &m.Receipt, &enq, &vis); err != nil {
				rows.Close()
				return err
			}
			m.Body = json.RawMessage(body)
			m.Attributes = map[string]string{}
			if attrs.Valid {
				_ = json.Unmarshal([]byte(attrs.String), &m.Attributes)
			}
			m.EnqueuedAt = time.UnixMilli(enq).UTC()
			m.VisibleUntil = time.UnixMilli(vis).UTC()
			out = append(out, m)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(out) == 0 {
			return nil
		}
		return bumpStats(ctx, tx, q.ID, now, statDelta{delivered: int64(len(out))})
	})
	if dlq != "" {
		b.notify.signal(dlq)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out, err
}

// deadLetter moves the queue's messages matching cond to its dead-letter
// queue, or deletes them if it has none, and returns how many it moved.
func (b *Broker) deadLetter(ctx context.Context, tx *sql.Tx, q *Queue, now int64, cond string, args ...any) (int64, error) {
	var res sql.Result
	var err error
	if q.deadLetterQueueID != "" {
		res, err = tx.ExecContext(ctx, `UPDATE messages SET
			queue_id = ?, source_queue_id = ?, attempts = 0, receipt = NULL, received_at = NULL, visible_at = ?,
			expires_at = ? + (SELECT retention_ms FROM queues WHERE id = ?)
			WHERE queue_id = ? AND `+cond,
			append([]any{q.deadLetterQueueID, q.ID, now, now, q.deadLetterQueueID, q.ID}, args...)...)
	} else {
		res, err = tx.ExecContext(ctx, `DELETE FROM messages WHERE queue_id = ? AND `+cond, append([]any{q.ID}, args...)...)
	}
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return 0, nil
	}
	if err := bumpStats(ctx, tx, q.ID, now, statDelta{deadLettered: n}); err != nil {
		return 0, err
	}
	if q.deadLetterQueueID != "" {
		if err := bumpStats(ctx, tx, q.deadLetterQueueID, now, statDelta{published: n}); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// Ack acknowledges messages, deleting them. A receipt is valid until the
// message is delivered again.
func (b *Broker) Ack(ctx context.Context, accountID, queue string, receipts []string) (*AckResult, error) {
	if len(receipts) == 0 {
		return nil, errs.Invalid("no receipts given")
	}
	if len(receipts) > MaxReceive {
		return nil, errs.Invalid("at most %d receipts per request", MaxReceive)
	}
	now := b.nowMS()
	res := &AckResult{NotFound: []string{}}
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		var latSum int64
		for _, r := range receipts {
			var received sql.NullInt64
			err := tx.QueryRowContext(ctx, `DELETE FROM messages WHERE queue_id = ? AND receipt = ? RETURNING received_at`, q.ID, r).Scan(&received)
			if errors.Is(err, sql.ErrNoRows) {
				res.NotFound = append(res.NotFound, r)
				continue
			}
			if err != nil {
				return err
			}
			res.Acked++
			if received.Valid {
				latSum += now - received.Int64
			}
		}
		if res.Acked == 0 {
			return nil
		}
		return bumpStats(ctx, tx, q.ID, now, statDelta{acked: int64(res.Acked), latencySum: latSum, latencyCount: int64(res.Acked)})
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// Nack reports that processing failed. The message is retried after delay
// (or the queue's exponential backoff when delay is nil), or dead-lettered
// once it has used all its attempts.
func (b *Broker) Nack(ctx context.Context, accountID, queue, receipt string, delay *time.Duration, reason string) (*NackResult, error) {
	if delay != nil && (*delay < 0 || *delay > MaxDelay) {
		return nil, errs.Invalid("delay_seconds must be between 0 and %d", int64(MaxDelay/time.Second))
	}
	if len(reason) > 2048 {
		reason = reason[:2048]
	}
	now := b.nowMS()
	res := &NackResult{}
	var signal string
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		var seq int64
		var attempts int
		err = tx.QueryRowContext(ctx, `SELECT seq, attempts FROM messages WHERE queue_id = ? AND receipt = ?`, q.ID, receipt).Scan(&seq, &attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return errs.NotFound("receipt not found: the message was acknowledged, re-delivered or removed")
		}
		if err != nil {
			return err
		}
		var errText any
		if reason != "" {
			errText = reason
		}
		if attempts >= q.MaxAttempts {
			if _, err := tx.ExecContext(ctx, `UPDATE messages SET last_error = ? WHERE seq = ?`, errText, seq); err != nil {
				return err
			}
			if _, err := b.deadLetter(ctx, tx, q, now, `seq = ?`, seq); err != nil {
				return err
			}
			if q.deadLetterQueueID != "" {
				res.Status, signal = "dead_lettered", q.deadLetterQueueID
			} else {
				res.Status = "discarded"
			}
			return nil
		}
		wait := backoff(time.Duration(q.retryDelayMS)*time.Millisecond, attempts)
		if delay != nil {
			wait = *delay
		}
		retryAt := now + wait.Milliseconds()
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET receipt = NULL, received_at = NULL, visible_at = ?, last_error = ? WHERE seq = ?`,
			retryAt, errText, seq); err != nil {
			return err
		}
		t := time.UnixMilli(retryAt).UTC()
		res.Status, res.RetryAt = "retrying", &t
		if wait == 0 {
			signal = q.ID
		}
		return bumpStats(ctx, tx, q.ID, now, statDelta{retried: 1})
	})
	if err != nil {
		return nil, err
	}
	if signal != "" {
		b.notify.signal(signal)
	}
	return res, nil
}

// backoff returns base * 2^(attempt-1), capped at MaxRetryDelay.
func backoff(base time.Duration, attempt int) time.Duration {
	d := base
	for i := 1; i < attempt && d < MaxRetryDelay; i++ {
		d *= 2
	}
	return min(d, MaxRetryDelay)
}

// Extend pushes back an in-flight message's visibility timeout, for work
// that takes longer than expected. The new timeout counts from now.
func (b *Broker) Extend(ctx context.Context, accountID, queue, receipt string, timeout time.Duration) (time.Time, error) {
	if timeout < time.Second || timeout > MaxVisibilityTimeout {
		return time.Time{}, errs.Invalid("visibility_timeout_seconds must be between 1 and %d", int64(MaxVisibilityTimeout/time.Second))
	}
	now := b.nowMS()
	until := now + timeout.Milliseconds()
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `UPDATE messages SET visible_at = ? WHERE queue_id = ? AND receipt = ? AND visible_at > ?`,
			until, q.ID, receipt, now)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return errs.NotFound("receipt not found or its visibility timeout has already passed")
		}
		return nil
	})
	return time.UnixMilli(until).UTC(), err
}

// Peek lists a queue's oldest messages without leasing them.
func (b *Broker) Peek(ctx context.Context, accountID, queue string, limit int) ([]PeekedMessage, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	q, err := getQueue(ctx, b.db.R, accountID, queue)
	if err != nil {
		return nil, err
	}
	now := b.nowMS()
	rows, err := b.db.R.QueryContext(ctx, `SELECT m.id, m.body, m.attributes, m.attempts, m.visible_at, m.receipt IS NOT NULL,
		m.enqueued_at, m.last_error, s.name
		FROM messages m LEFT JOIN queues s ON s.id = m.source_queue_id
		WHERE m.queue_id = ? AND m.expires_at > ? ORDER BY m.seq LIMIT ?`, q.ID, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PeekedMessage{}
	for rows.Next() {
		var p PeekedMessage
		var body string
		var attrs, lastErr, source sql.NullString
		var vis, enq int64
		var leased bool
		if err := rows.Scan(&p.ID, &body, &attrs, &p.Attempts, &vis, &leased, &enq, &lastErr, &source); err != nil {
			return nil, err
		}
		p.Body = json.RawMessage(body)
		p.Attributes = map[string]string{}
		if attrs.Valid {
			_ = json.Unmarshal([]byte(attrs.String), &p.Attributes)
		}
		switch {
		case vis <= now:
			p.State = "available"
		case leased:
			p.State = "in_flight"
		default:
			p.State = "delayed"
		}
		p.EnqueuedAt, p.VisibleAt = time.UnixMilli(enq).UTC(), time.UnixMilli(vis).UTC()
		if lastErr.Valid {
			p.LastError = &lastErr.String
		}
		if source.Valid {
			p.SourceQueue = &source.String
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Purge deletes every message on a queue and returns how many it deleted.
func (b *Broker) Purge(ctx context.Context, accountID, queue string) (int64, error) {
	var n int64
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE queue_id = ?`, q.ID)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return nil
	})
	return n, err
}

// Redrive moves messages from a dead-letter queue back to the queues they
// failed on, with their attempts reset. Messages being processed are skipped.
func (b *Broker) Redrive(ctx context.Context, accountID, queue string) (int64, error) {
	var n int64
	var sources []string
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, queue)
		if err != nil {
			return err
		}
		now := b.nowMS()
		rows, err := tx.QueryContext(ctx, `SELECT DISTINCT source_queue_id FROM messages
			WHERE queue_id = ? AND source_queue_id IN (SELECT id FROM queues WHERE account_id = ?)`, q.ID, accountID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				rows.Close()
				return err
			}
			sources = append(sources, s)
		}
		rows.Close()
		res, err := tx.ExecContext(ctx, `UPDATE messages SET
			queue_id = source_queue_id, source_queue_id = NULL, attempts = 0, receipt = NULL, received_at = NULL,
			visible_at = ?, last_error = NULL,
			expires_at = ? + (SELECT retention_ms FROM queues s WHERE s.id = messages.source_queue_id)
			WHERE queue_id = ? AND source_queue_id IN (SELECT id FROM queues WHERE account_id = ?)
			AND NOT (receipt IS NOT NULL AND visible_at > ?)`, now, now, q.ID, accountID, now)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return nil
	})
	for _, s := range sources {
		b.notify.signal(s)
	}
	return n, err
}
