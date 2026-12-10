package broker

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/plans"
)

type statDelta struct {
	published, delivered, acked, retried, deadLettered, latencySum, latencyCount int64
}

func bumpStats(ctx context.Context, tx *sql.Tx, queueID string, nowMS int64, d statDelta) error {
	minute := nowMS / 60000 * 60000
	_, err := tx.ExecContext(ctx, `INSERT INTO queue_stats
		(queue_id, minute, published, delivered, acked, retried, dead_lettered, latency_ms_sum, latency_count)
		VALUES (?,?,?,?,?,?,?,?,?)
		ON CONFLICT(queue_id, minute) DO UPDATE SET
			published = published + excluded.published,
			delivered = delivered + excluded.delivered,
			acked = acked + excluded.acked,
			retried = retried + excluded.retried,
			dead_lettered = dead_lettered + excluded.dead_lettered,
			latency_ms_sum = latency_ms_sum + excluded.latency_ms_sum,
			latency_count = latency_count + excluded.latency_count`,
		queueID, minute, d.published, d.delivered, d.acked, d.retried, d.deadLettered, d.latencySum, d.latencyCount)
	return err
}

// MetricPoint is one minute of a queue's activity.
type MetricPoint struct {
	Time         time.Time `json:"time"`
	Published    int64     `json:"published"`
	Delivered    int64     `json:"delivered"`
	Acked        int64     `json:"acked"`
	Retried      int64     `json:"retried"`
	DeadLettered int64     `json:"dead_lettered"`
	AvgLatencyMS *int64    `json:"avg_processing_ms"` // null when nothing was acknowledged
}

// Metrics is a queue's recent activity and current state.
type Metrics struct {
	Queue                  string        `json:"queue"`
	WindowMinutes          int           `json:"window_minutes"`
	Series                 []MetricPoint `json:"series"`
	Totals                 MetricPoint   `json:"totals"`
	Depth                  QueueDepth    `json:"depth"`
	OldestAvailableAgeSecs *int64        `json:"oldest_available_age_seconds"`
}

// Metrics returns per-minute activity for the last `minutes` minutes (1-1440).
func (b *Broker) Metrics(ctx context.Context, accountID, queue string, minutes int) (*Metrics, error) {
	if minutes <= 0 || minutes > 1440 {
		minutes = 60
	}
	q, err := b.GetQueue(ctx, accountID, queue)
	if err != nil {
		return nil, err
	}
	now := b.nowMS()
	end := now / 60000 * 60000
	start := end - int64(minutes-1)*60000
	rows, err := b.db.R.QueryContext(ctx, `SELECT minute, published, delivered, acked, retried, dead_lettered, latency_ms_sum, latency_count
		FROM queue_stats WHERE queue_id = ? AND minute >= ? ORDER BY minute`, q.ID, start)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := &Metrics{Queue: q.Name, WindowMinutes: minutes, Depth: *q.Depth, Series: make([]MetricPoint, minutes)}
	for i := range m.Series {
		m.Series[i].Time = time.UnixMilli(start + int64(i)*60000).UTC()
	}
	var latSum, latCount int64
	for rows.Next() {
		var minute, ls, lc int64
		var p MetricPoint
		if err := rows.Scan(&minute, &p.Published, &p.Delivered, &p.Acked, &p.Retried, &p.DeadLettered, &ls, &lc); err != nil {
			return nil, err
		}
		i := int((minute - start) / 60000)
		if i < 0 || i >= minutes {
			continue
		}
		p.Time = m.Series[i].Time
		if lc > 0 {
			avg := ls / lc
			p.AvgLatencyMS = &avg
		}
		m.Series[i] = p
		m.Totals.Published += p.Published
		m.Totals.Delivered += p.Delivered
		m.Totals.Acked += p.Acked
		m.Totals.Retried += p.Retried
		m.Totals.DeadLettered += p.DeadLettered
		latSum, latCount = latSum+ls, latCount+lc
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	m.Totals.Time = time.UnixMilli(start).UTC()
	if latCount > 0 {
		avg := latSum / latCount
		m.Totals.AvgLatencyMS = &avg
	}
	var oldest sql.NullInt64
	err = b.db.R.QueryRowContext(ctx, `SELECT MIN(enqueued_at) FROM messages WHERE queue_id = ? AND visible_at <= ? AND expires_at > ?`,
		q.ID, now, now).Scan(&oldest)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if oldest.Valid {
		age := (now - oldest.Int64) / 1000
		m.OldestAvailableAgeSecs = &age
	}
	return m, nil
}

// Usage is an account's consumption against its plan this month.
type Usage struct {
	Period            string     `json:"period"`
	Plan              plans.Plan `json:"plan"`
	MessagesPublished int64      `json:"messages_published"`
	Queues            int        `json:"queues"`
	StoredMessages    int64      `json:"stored_messages"`
	StoredBytes       int64      `json:"stored_bytes"`
}

// Usage reports the account's usage for the current month.
func (b *Broker) Usage(ctx context.Context, accountID, planID string) (*Usage, error) {
	now := b.now()
	u := &Usage{Period: usagePeriod(now), Plan: plans.Get(planID)}
	err := b.db.R.QueryRowContext(ctx, `SELECT messages_published FROM usage WHERE account_id=? AND period=?`, accountID, u.Period).
		Scan(&u.MessagesPublished)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err := b.db.R.QueryRowContext(ctx, `SELECT COUNT(*) FROM queues WHERE account_id=? AND is_dead_letter=0`, accountID).Scan(&u.Queues); err != nil {
		return nil, err
	}
	err = b.db.R.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(LENGTH(m.body) + COALESCE(LENGTH(m.attributes), 0)), 0)
		FROM messages m JOIN queues q ON q.id = m.queue_id WHERE q.account_id = ? AND m.expires_at > ?`,
		accountID, now.UnixMilli()).Scan(&u.StoredMessages, &u.StoredBytes)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// Sweep does periodic maintenance: deletes messages past their retention,
// dead-letters messages whose last attempt timed out, and drops old metrics.
func (b *Broker) Sweep(ctx context.Context) error {
	now := b.nowMS()
	if _, err := b.db.W.ExecContext(ctx, `DELETE FROM messages WHERE seq IN
		(SELECT seq FROM messages WHERE expires_at <= ? LIMIT 10000)`, now); err != nil {
		return err
	}
	rows, err := b.db.R.QueryContext(ctx, `SELECT DISTINCT q.account_id, q.name FROM messages m JOIN queues q ON q.id = m.queue_id
		WHERE m.visible_at <= ? AND m.attempts >= q.max_attempts LIMIT 1000`, now)
	if err != nil {
		return err
	}
	type ref struct{ account, name string }
	var exhausted []ref
	for rows.Next() {
		var r ref
		if err := rows.Scan(&r.account, &r.name); err != nil {
			rows.Close()
			return err
		}
		exhausted = append(exhausted, r)
	}
	rows.Close()
	for _, r := range exhausted {
		var dlq string
		err := b.tx(ctx, func(tx *sql.Tx) error {
			q, err := getQueue(ctx, tx, r.account, r.name)
			if err != nil {
				return err
			}
			n, err := b.deadLetter(ctx, tx, q, now, `visible_at <= ? AND attempts >= ?`, now, q.MaxAttempts)
			if n > 0 {
				dlq = q.deadLetterQueueID
			}
			return err
		})
		if err != nil {
			b.log.Warn("sweep: dead-lettering failed", "queue", r.name, "err", err)
		}
		if dlq != "" {
			b.notify.signal(dlq)
		}
	}
	_, err = b.db.W.ExecContext(ctx, `DELETE FROM queue_stats WHERE minute < ?`, now-8*24*time.Hour.Milliseconds())
	return err
}

// RunSweeper calls Sweep every interval until ctx is done.
func (b *Broker) RunSweeper(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := b.Sweep(ctx); err != nil && ctx.Err() == nil {
				b.log.Error("sweep failed", "err", err)
			}
		}
	}
}

// notifier wakes long-polling receivers when a queue gets messages.
type notifier struct {
	mu    sync.Mutex
	chans map[string]chan struct{}
}

func newNotifier() *notifier { return &notifier{chans: map[string]chan struct{}{}} }

// wait returns a channel that is closed at the queue's next signal.
func (n *notifier) wait(queueID string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	ch, ok := n.chans[queueID]
	if !ok {
		ch = make(chan struct{})
		n.chans[queueID] = ch
	}
	return ch
}

func (n *notifier) signal(queueID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ch, ok := n.chans[queueID]; ok {
		close(ch)
		delete(n.chans, queueID)
	}
}
