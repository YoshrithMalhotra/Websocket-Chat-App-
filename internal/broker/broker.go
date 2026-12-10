// Package broker is StreamForge's message broker: queues, durable message
// storage, at-least-once delivery with visibility timeouts, retries with
// exponential backoff, dead-letter queues, and per-queue metrics.
package broker

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/db"
	"github.com/YoshrithMalhotra/streamforge/internal/errs"
	"github.com/YoshrithMalhotra/streamforge/internal/ids"
	"github.com/YoshrithMalhotra/streamforge/internal/plans"
)

// Limits on queue settings and messages.
const (
	DefaultVisibilityTimeout = 30 * time.Second
	MaxVisibilityTimeout     = 12 * time.Hour
	DefaultMaxAttempts       = 5
	MaxMaxAttempts           = 100
	DefaultRetryDelay        = 10 * time.Second
	MaxRetryDelay            = 15 * time.Minute
	DefaultRetention         = 4 * 24 * time.Hour
	MinRetention             = time.Minute
	MaxDelay                 = 15 * time.Minute
	MaxMessageBytes          = 256 * 1024
	MaxBatch                 = 100
	MaxReceive               = 100
	MaxWait                  = 20 * time.Second
	MaxAttributes            = 20
	DeadLetterSuffix         = "-dlq"
)

var nameRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

// Broker implements the queue operations. It is safe for concurrent use.
type Broker struct {
	db     *db.DB
	now    func() time.Time
	notify *notifier
	log    *slog.Logger
}

// New returns a Broker backed by d.
func New(d *db.DB, log *slog.Logger) *Broker {
	if log == nil {
		log = slog.Default()
	}
	return &Broker{db: d, now: time.Now, notify: newNotifier(), log: log}
}

// SetClock replaces the broker's clock. For tests.
func (b *Broker) SetClock(now func() time.Time) { b.now = now }

func (b *Broker) nowMS() int64 { return b.now().UnixMilli() }

// Queue is a queue's configuration, plus its current depth when listed.
type Queue struct {
	ID                       string      `json:"id"`
	Name                     string      `json:"name"`
	VisibilityTimeoutSeconds int64       `json:"visibility_timeout_seconds"`
	MaxAttempts              int         `json:"max_attempts"`
	RetryDelaySeconds        int64       `json:"retry_delay_seconds"`
	RetentionSeconds         int64       `json:"retention_seconds"`
	DeadLetterQueue          *string     `json:"dead_letter_queue"`
	IsDeadLetter             bool        `json:"is_dead_letter"`
	CreatedAt                time.Time   `json:"created_at"`
	Depth                    *QueueDepth `json:"depth,omitempty"`

	deadLetterQueueID string
	visibilityMS      int64
	retryDelayMS      int64
	retentionMS       int64
}

// QueueDepth counts a queue's messages by state.
type QueueDepth struct {
	Available int64 `json:"available"`
	InFlight  int64 `json:"in_flight"`
	Delayed   int64 `json:"delayed"`
	Total     int64 `json:"total"`
}

// CreateQueueInput configures a new queue. Nil fields take defaults.
type CreateQueueInput struct {
	Name                     string  `json:"name"`
	VisibilityTimeoutSeconds *int64  `json:"visibility_timeout_seconds"`
	MaxAttempts              *int    `json:"max_attempts"`
	RetryDelaySeconds        *int64  `json:"retry_delay_seconds"`
	RetentionSeconds         *int64  `json:"retention_seconds"`
	DeadLetter               *bool   `json:"dead_letter"`       // default true: create "<name>-dlq"
	DeadLetterQueue          *string `json:"dead_letter_queue"` // use an existing queue instead
}

// UpdateQueueInput changes a queue's settings. Nil fields are left as they are.
type UpdateQueueInput struct {
	VisibilityTimeoutSeconds *int64 `json:"visibility_timeout_seconds"`
	MaxAttempts              *int   `json:"max_attempts"`
	RetryDelaySeconds        *int64 `json:"retry_delay_seconds"`
	RetentionSeconds         *int64 `json:"retention_seconds"`
}

type settings struct {
	visibilityMS, retryDelayMS, retentionMS int64
	maxAttempts                             int
}

func validateSettings(s *settings, vis, retry, ret *int64, attempts *int, plan plans.Plan) error {
	if vis != nil {
		d := time.Duration(*vis) * time.Second
		if d < time.Second || d > MaxVisibilityTimeout {
			return errs.Invalid("visibility_timeout_seconds must be between 1 and %d", int64(MaxVisibilityTimeout/time.Second))
		}
		s.visibilityMS = d.Milliseconds()
	}
	if retry != nil {
		d := time.Duration(*retry) * time.Second
		if d < 0 || d > MaxRetryDelay {
			return errs.Invalid("retry_delay_seconds must be between 0 and %d", int64(MaxRetryDelay/time.Second))
		}
		s.retryDelayMS = d.Milliseconds()
	}
	if ret != nil {
		d := time.Duration(*ret) * time.Second
		if d < MinRetention || d > plan.MaxRetention {
			return errs.Invalid("retention_seconds must be between %d and %d on the %s plan",
				int64(MinRetention/time.Second), plan.MaxRetentionSecond, plan.Name)
		}
		s.retentionMS = d.Milliseconds()
	}
	if attempts != nil {
		if *attempts < 1 || *attempts > MaxMaxAttempts {
			return errs.Invalid("max_attempts must be between 1 and %d", MaxMaxAttempts)
		}
		s.maxAttempts = *attempts
	}
	return nil
}

func defaultSettings(plan plans.Plan) settings {
	ret := DefaultRetention
	if ret > plan.MaxRetention {
		ret = plan.MaxRetention
	}
	return settings{
		visibilityMS: DefaultVisibilityTimeout.Milliseconds(),
		retryDelayMS: DefaultRetryDelay.Milliseconds(),
		retentionMS:  ret.Milliseconds(),
		maxAttempts:  DefaultMaxAttempts,
	}
}

// CreateQueue creates a queue and, unless told otherwise, its dead-letter queue.
func (b *Broker) CreateQueue(ctx context.Context, accountID, planID string, in CreateQueueInput) (*Queue, error) {
	plan := plans.Get(planID)
	in.Name = strings.TrimSpace(in.Name)
	if !nameRE.MatchString(in.Name) {
		return nil, errs.Invalid("queue name must be 1-80 letters, digits, '-' or '_'")
	}
	s := defaultSettings(plan)
	if err := validateSettings(&s, in.VisibilityTimeoutSeconds, in.RetryDelaySeconds, in.RetentionSeconds, in.MaxAttempts, plan); err != nil {
		return nil, err
	}
	wantDLQ := in.DeadLetter == nil || *in.DeadLetter
	if in.DeadLetterQueue != nil && !wantDLQ {
		return nil, errs.Invalid("dead_letter_queue cannot be set when dead_letter is false")
	}

	err := b.tx(ctx, func(tx *sql.Tx) error {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM queues WHERE account_id=? AND is_dead_letter=0`, accountID).Scan(&n); err != nil {
			return err
		}
		if n >= plan.MaxQueues {
			return errs.LimitExceeded("the %s plan allows %d queues (dead-letter queues are not counted)", plan.Name, plan.MaxQueues)
		}
		if exists, err := queueExists(ctx, tx, accountID, in.Name); err != nil {
			return err
		} else if exists {
			return errs.Conflict("queue %q already exists", in.Name)
		}
		now := b.nowMS()
		var dlqID any
		if wantDLQ {
			if in.DeadLetterQueue != nil {
				dq, err := getQueue(ctx, tx, accountID, *in.DeadLetterQueue)
				if err != nil {
					return err
				}
				dlqID = dq.ID
			} else {
				dlqName := in.Name + DeadLetterSuffix
				if exists, err := queueExists(ctx, tx, accountID, dlqName); err != nil {
					return err
				} else if exists {
					return errs.Conflict("queue %q already exists; pass dead_letter_queue to use it as this queue's dead-letter queue", dlqName)
				}
				id := ids.New("q")
				d := defaultSettings(plan)
				d.retentionMS = plan.MaxRetention.Milliseconds() // keep failures as long as the plan allows
				if _, err := tx.ExecContext(ctx, `INSERT INTO queues
					(id, account_id, name, visibility_timeout_ms, max_attempts, retry_delay_ms, retention_ms, is_dead_letter, created_at)
					VALUES (?,?,?,?,?,?,?,1,?)`,
					id, accountID, dlqName, d.visibilityMS, d.maxAttempts, d.retryDelayMS, d.retentionMS, now); err != nil {
					return err
				}
				dlqID = id
			}
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO queues
			(id, account_id, name, visibility_timeout_ms, max_attempts, retry_delay_ms, retention_ms, dead_letter_queue_id, created_at)
			VALUES (?,?,?,?,?,?,?,?,?)`,
			ids.New("q"), accountID, in.Name, s.visibilityMS, s.maxAttempts, s.retryDelayMS, s.retentionMS, dlqID, now)
		return err
	})
	if err != nil {
		return nil, err
	}
	return b.GetQueue(ctx, accountID, in.Name)
}

// GetQueue returns a queue with its depth.
func (b *Broker) GetQueue(ctx context.Context, accountID, name string) (*Queue, error) {
	q, err := getQueue(ctx, b.db.R, accountID, name)
	if err != nil {
		return nil, err
	}
	depths, err := b.depths(ctx, accountID, q.ID)
	if err != nil {
		return nil, err
	}
	q.Depth = depths[q.ID]
	if q.Depth == nil {
		q.Depth = &QueueDepth{}
	}
	return q, nil
}

// ListQueues returns all of an account's queues with their depths.
func (b *Broker) ListQueues(ctx context.Context, accountID string) ([]*Queue, error) {
	rows, err := b.db.R.QueryContext(ctx, queueSelect+` WHERE q.account_id=? ORDER BY q.is_dead_letter, q.name`, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*Queue{}
	for rows.Next() {
		q, err := scanQueue(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	depths, err := b.depths(ctx, accountID, "")
	if err != nil {
		return nil, err
	}
	for _, q := range out {
		q.Depth = depths[q.ID]
		if q.Depth == nil {
			q.Depth = &QueueDepth{}
		}
	}
	return out, nil
}

func (b *Broker) depths(ctx context.Context, accountID, queueID string) (map[string]*QueueDepth, error) {
	now := b.nowMS()
	query := `SELECT m.queue_id,
		COALESCE(SUM(m.visible_at <= ?), 0),
		COALESCE(SUM(m.receipt IS NOT NULL AND m.visible_at > ?), 0),
		COALESCE(SUM(m.receipt IS NULL AND m.visible_at > ?), 0),
		COUNT(*)
		FROM messages m JOIN queues q ON q.id = m.queue_id
		WHERE q.account_id = ? AND m.expires_at > ?`
	args := []any{now, now, now, accountID, now}
	if queueID != "" {
		query += ` AND m.queue_id = ?`
		args = append(args, queueID)
	}
	rows, err := b.db.R.QueryContext(ctx, query+` GROUP BY m.queue_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*QueueDepth{}
	for rows.Next() {
		var id string
		d := &QueueDepth{}
		if err := rows.Scan(&id, &d.Available, &d.InFlight, &d.Delayed, &d.Total); err != nil {
			return nil, err
		}
		out[id] = d
	}
	return out, rows.Err()
}

// UpdateQueue changes a queue's settings.
func (b *Broker) UpdateQueue(ctx context.Context, accountID, planID, name string, in UpdateQueueInput) (*Queue, error) {
	plan := plans.Get(planID)
	err := b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, name)
		if err != nil {
			return err
		}
		s := settings{visibilityMS: q.visibilityMS, retryDelayMS: q.retryDelayMS, retentionMS: q.retentionMS, maxAttempts: q.MaxAttempts}
		if err := validateSettings(&s, in.VisibilityTimeoutSeconds, in.RetryDelaySeconds, in.RetentionSeconds, in.MaxAttempts, plan); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE queues SET visibility_timeout_ms=?, max_attempts=?, retry_delay_ms=?, retention_ms=? WHERE id=?`,
			s.visibilityMS, s.maxAttempts, s.retryDelayMS, s.retentionMS, q.ID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return b.GetQueue(ctx, accountID, name)
}

// DeleteQueue deletes a queue and its messages. A dead-letter queue that was
// created for it, and is used by no other queue, is deleted with it.
func (b *Broker) DeleteQueue(ctx context.Context, accountID, name string) error {
	return b.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, accountID, name)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM queues WHERE id=?`, q.ID); err != nil {
			return err
		}
		if q.deadLetterQueueID != "" {
			_, err = tx.ExecContext(ctx, `DELETE FROM queues WHERE id=? AND is_dead_letter=1
				AND NOT EXISTS (SELECT 1 FROM queues WHERE dead_letter_queue_id=?)`, q.deadLetterQueueID, q.deadLetterQueueID)
		}
		return err
	})
}

// --- helpers ---

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

const queueSelect = `SELECT q.id, q.name, q.visibility_timeout_ms, q.max_attempts, q.retry_delay_ms, q.retention_ms,
	COALESCE(q.dead_letter_queue_id, ''), d.name, q.is_dead_letter, q.created_at
	FROM queues q LEFT JOIN queues d ON d.id = q.dead_letter_queue_id`

type scanner interface{ Scan(dest ...any) error }

func scanQueue(s scanner) (*Queue, error) {
	q := &Queue{}
	var dlqName sql.NullString
	var created int64
	if err := s.Scan(&q.ID, &q.Name, &q.visibilityMS, &q.MaxAttempts, &q.retryDelayMS, &q.retentionMS,
		&q.deadLetterQueueID, &dlqName, &q.IsDeadLetter, &created); err != nil {
		return nil, err
	}
	if dlqName.Valid {
		q.DeadLetterQueue = &dlqName.String
	}
	q.CreatedAt = time.UnixMilli(created).UTC()
	q.VisibilityTimeoutSeconds = q.visibilityMS / 1000
	q.RetryDelaySeconds = q.retryDelayMS / 1000
	q.RetentionSeconds = q.retentionMS / 1000
	return q, nil
}

func getQueue(ctx context.Context, qr querier, accountID, name string) (*Queue, error) {
	q, err := scanQueue(qr.QueryRowContext(ctx, queueSelect+` WHERE q.account_id=? AND q.name=?`, accountID, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.NotFound("queue %q not found", name)
	}
	return q, err
}

func queueExists(ctx context.Context, qr querier, accountID, name string) (bool, error) {
	var one int
	err := qr.QueryRowContext(ctx, `SELECT 1 FROM queues WHERE account_id=? AND name=?`, accountID, name).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// tx runs fn in a write transaction.
func (b *Broker) tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := b.db.W.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}
