// Package db opens StreamForge's SQLite database and applies its schema.
//
// StreamForge keeps two handles on the same database file: a single-connection
// writer, so every write transaction is serialized and never hits SQLITE_BUSY,
// and a small pool of readers, which WAL mode lets run alongside the writer.
package db

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

// DB holds the writer and reader handles.
type DB struct {
	W *sql.DB // all writes: one connection, IMMEDIATE transactions
	R *sql.DB // reads only
}

// Open opens (creating if needed) the database at path and migrates it.
func Open(path string) (*DB, error) {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create data dir: %w", err)
		}
	}
	pragmas := url.Values{}
	for _, p := range []string{"journal_mode(WAL)", "busy_timeout(10000)", "foreign_keys(1)", "synchronous(NORMAL)"} {
		pragmas.Add("_pragma", p)
	}
	w, err := sql.Open("sqlite", "file:"+path+"?"+pragmas.Encode()+"&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	if _, err := w.Exec(schema); err != nil {
		w.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	r, err := sql.Open("sqlite", "file:"+path+"?"+pragmas.Encode())
	if err != nil {
		w.Close()
		return nil, err
	}
	r.SetMaxOpenConns(8)
	return &DB{W: w, R: r}, nil
}

// Close closes both handles.
func (d *DB) Close() error {
	err1 := d.R.Close()
	err2 := d.W.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

const schema = `
CREATE TABLE IF NOT EXISTS accounts (
  id            TEXT PRIMARY KEY,
  email         TEXT NOT NULL UNIQUE COLLATE NOCASE,
  password_hash TEXT NOT NULL,
  plan          TEXT NOT NULL DEFAULT 'free',
  created_at    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  token_hash TEXT PRIMARY KEY,
  account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS api_keys (
  id           TEXT PRIMARY KEY,
  account_id   TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  name         TEXT NOT NULL,
  prefix       TEXT NOT NULL,
  key_hash     TEXT NOT NULL UNIQUE,
  created_at   INTEGER NOT NULL,
  last_used_at INTEGER,
  revoked_at   INTEGER
);
CREATE INDEX IF NOT EXISTS api_keys_account ON api_keys(account_id);

CREATE TABLE IF NOT EXISTS queues (
  id                    TEXT PRIMARY KEY,
  account_id            TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  name                  TEXT NOT NULL,
  visibility_timeout_ms INTEGER NOT NULL,
  max_attempts          INTEGER NOT NULL,
  retry_delay_ms        INTEGER NOT NULL,
  retention_ms          INTEGER NOT NULL,
  dead_letter_queue_id  TEXT REFERENCES queues(id) ON DELETE SET NULL,
  is_dead_letter        INTEGER NOT NULL DEFAULT 0,
  created_at            INTEGER NOT NULL,
  UNIQUE(account_id, name)
);

-- A message is available when visible_at <= now, in flight when it holds a
-- receipt and visible_at > now, and delayed when it has no receipt and
-- visible_at > now. Acknowledged messages are deleted.
CREATE TABLE IF NOT EXISTS messages (
  seq             INTEGER PRIMARY KEY AUTOINCREMENT,
  id              TEXT NOT NULL UNIQUE,
  queue_id        TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  body            TEXT NOT NULL,
  attributes      TEXT,
  attempts        INTEGER NOT NULL DEFAULT 0,
  visible_at      INTEGER NOT NULL,
  receipt         TEXT UNIQUE,
  received_at     INTEGER,
  enqueued_at     INTEGER NOT NULL,
  expires_at      INTEGER NOT NULL,
  last_error      TEXT,
  source_queue_id TEXT
);
CREATE INDEX IF NOT EXISTS messages_queue_visible ON messages(queue_id, visible_at, seq);
CREATE INDEX IF NOT EXISTS messages_expires ON messages(expires_at);

CREATE TABLE IF NOT EXISTS queue_stats (
  queue_id       TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  minute         INTEGER NOT NULL,
  published      INTEGER NOT NULL DEFAULT 0,
  delivered      INTEGER NOT NULL DEFAULT 0,
  acked          INTEGER NOT NULL DEFAULT 0,
  retried        INTEGER NOT NULL DEFAULT 0,
  dead_lettered  INTEGER NOT NULL DEFAULT 0,
  latency_ms_sum INTEGER NOT NULL DEFAULT 0,
  latency_count  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (queue_id, minute)
);

CREATE TABLE IF NOT EXISTS usage (
  account_id         TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  period             TEXT NOT NULL,
  messages_published INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, period)
);
`
