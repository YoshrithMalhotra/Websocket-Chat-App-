// Package accounts is StreamForge's control plane for tenants: sign-up and
// login, dashboard sessions, API keys, and plans.
package accounts

import (
	"context"
	"crypto/pbkdf2"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/mail"
	"strconv"
	"strings"
	"time"

	"github.com/YoshrithMalhotra/streamforge/internal/db"
	"github.com/YoshrithMalhotra/streamforge/internal/errs"
	"github.com/YoshrithMalhotra/streamforge/internal/ids"
	"github.com/YoshrithMalhotra/streamforge/internal/plans"
)

// SessionTTL is how long a dashboard login lasts.
const SessionTTL = 30 * 24 * time.Hour

// KeyPrefix starts every API key, so leaked keys are easy to recognize and scan for.
const KeyPrefix = "sf_live_"

// PasswordIterations is the PBKDF2-SHA256 work factor (OWASP 2023 guidance).
// Tests lower it.
var PasswordIterations = 600_000

// Account is a tenant.
type Account struct {
	ID        string    `json:"id"`
	Email     string    `json:"email"`
	Plan      string    `json:"plan"`
	CreatedAt time.Time `json:"created_at"`
}

// APIKey describes a key without its secret.
type APIKey struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at"`
}

// Service implements account operations.
type Service struct {
	db  *db.DB
	now func() time.Time
}

// New returns a Service backed by d.
func New(d *db.DB) *Service { return &Service{db: d, now: time.Now} }

// SignUp creates an account on the Free plan.
func (s *Service) SignUp(ctx context.Context, email, password string) (*Account, error) {
	email = strings.TrimSpace(email)
	if a, err := mail.ParseAddress(email); err != nil || a.Address != email || len(email) > 254 {
		return nil, errs.Invalid("enter a valid email address")
	}
	if len(password) < 10 || len(password) > 200 {
		return nil, errs.Invalid("password must be 10-200 characters")
	}
	hash, err := hashPassword(password)
	if err != nil {
		return nil, err
	}
	a := &Account{ID: ids.New("acct"), Email: email, Plan: "free", CreatedAt: s.now().UTC()}
	_, err = s.db.W.ExecContext(ctx, `INSERT INTO accounts (id, email, password_hash, plan, created_at) VALUES (?,?,?,?,?)`,
		a.ID, a.Email, hash, a.Plan, a.CreatedAt.UnixMilli())
	if err != nil && strings.Contains(err.Error(), "UNIQUE") {
		return nil, errs.Conflict("an account with this email already exists")
	}
	if err != nil {
		return nil, err
	}
	return a, nil
}

// Login checks an email and password.
func (s *Service) Login(ctx context.Context, email, password string) (*Account, error) {
	var hash string
	var created int64
	a := &Account{}
	err := s.db.R.QueryRowContext(ctx, `SELECT id, email, plan, created_at, password_hash FROM accounts WHERE email = ?`,
		strings.TrimSpace(email)).Scan(&a.ID, &a.Email, &a.Plan, &created, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		// Spend the same time as a real check so response time does not reveal which emails have accounts.
		checkPassword(password, dummyHash)
		return nil, errs.Unauthorized("incorrect email or password")
	}
	if err != nil {
		return nil, err
	}
	if !checkPassword(password, hash) {
		return nil, errs.Unauthorized("incorrect email or password")
	}
	a.CreatedAt = time.UnixMilli(created).UTC()
	return a, nil
}

// Get returns an account by id.
func (s *Service) Get(ctx context.Context, id string) (*Account, error) {
	a := &Account{}
	var created int64
	err := s.db.R.QueryRowContext(ctx, `SELECT id, email, plan, created_at FROM accounts WHERE id = ?`, id).
		Scan(&a.ID, &a.Email, &a.Plan, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.NotFound("account not found")
	}
	if err != nil {
		return nil, err
	}
	a.CreatedAt = time.UnixMilli(created).UTC()
	return a, nil
}

// verifyPassword checks an account's current password.
func (s *Service) verifyPassword(ctx context.Context, accountID, password string) error {
	var hash string
	if err := s.db.R.QueryRowContext(ctx, `SELECT password_hash FROM accounts WHERE id = ?`, accountID).Scan(&hash); err != nil {
		return err
	}
	if !checkPassword(password, hash) {
		return errs.Forbidden("current password is incorrect")
	}
	return nil
}

// ChangePassword sets a new password and ends every session except keep.
func (s *Service) ChangePassword(ctx context.Context, accountID, current, next, keepSession string) error {
	if err := s.verifyPassword(ctx, accountID, current); err != nil {
		return err
	}
	if len(next) < 10 || len(next) > 200 {
		return errs.Invalid("new password must be 10-200 characters")
	}
	hash, err := hashPassword(next)
	if err != nil {
		return err
	}
	tx, err := s.db.W.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE accounts SET password_hash = ? WHERE id = ?`, hash, accountID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE account_id = ? AND token_hash != ?`, accountID, ids.Hash(keepSession)); err != nil {
		return err
	}
	return tx.Commit()
}

// Delete permanently deletes an account with its queues, messages, keys and sessions.
func (s *Service) Delete(ctx context.Context, accountID, password string) error {
	if err := s.verifyPassword(ctx, accountID, password); err != nil {
		return err
	}
	// Foreign keys cascade from accounts to everything the account owns.
	_, err := s.db.W.ExecContext(ctx, `DELETE FROM accounts WHERE id = ?`, accountID)
	return err
}

// SetPlan changes an account's plan. Used by the admin command until billing is connected.
func (s *Service) SetPlan(ctx context.Context, email, plan string) error {
	if !plans.Valid(plan) {
		return errs.Invalid("unknown plan %q", plan)
	}
	res, err := s.db.W.ExecContext(ctx, `UPDATE accounts SET plan = ? WHERE email = ?`, plan, email)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errs.NotFound("no account with email %q", email)
	}
	return nil
}

// CreateSession starts a dashboard session and returns its secret token.
func (s *Service) CreateSession(ctx context.Context, accountID string) (string, time.Time, error) {
	token := "sfs_" + ids.Random(32)
	expires := s.now().Add(SessionTTL)
	_, err := s.db.W.ExecContext(ctx, `INSERT INTO sessions (token_hash, account_id, expires_at) VALUES (?,?,?)`,
		ids.Hash(token), accountID, expires.UnixMilli())
	return token, expires, err
}

// DeleteSession ends a session.
func (s *Service) DeleteSession(ctx context.Context, token string) error {
	_, err := s.db.W.ExecContext(ctx, `DELETE FROM sessions WHERE token_hash = ?`, ids.Hash(token))
	return err
}

// AuthenticateSession returns the account a session token belongs to.
func (s *Service) AuthenticateSession(ctx context.Context, token string) (*Account, error) {
	var id string
	err := s.db.R.QueryRowContext(ctx, `SELECT account_id FROM sessions WHERE token_hash = ? AND expires_at > ?`,
		ids.Hash(token), s.now().UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.Unauthorized("session expired; log in again")
	}
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, id)
}

// CreateKey makes an API key and returns it with its secret, which is shown only once.
func (s *Service) CreateKey(ctx context.Context, accountID, name string) (*APIKey, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "Default key"
	}
	if len(name) > 100 {
		return nil, "", errs.Invalid("key name must be at most 100 characters")
	}
	var n int
	if err := s.db.R.QueryRowContext(ctx, `SELECT COUNT(*) FROM api_keys WHERE account_id = ? AND revoked_at IS NULL`, accountID).Scan(&n); err != nil {
		return nil, "", err
	}
	if n >= 50 {
		return nil, "", errs.LimitExceeded("at most 50 active API keys per account")
	}
	secret := KeyPrefix + ids.Random(25)
	k := &APIKey{ID: ids.New("key"), Name: name, Prefix: secret[:len(KeyPrefix)+6], CreatedAt: s.now().UTC()}
	_, err := s.db.W.ExecContext(ctx, `INSERT INTO api_keys (id, account_id, name, prefix, key_hash, created_at) VALUES (?,?,?,?,?,?)`,
		k.ID, accountID, k.Name, k.Prefix, ids.Hash(secret), k.CreatedAt.UnixMilli())
	if err != nil {
		return nil, "", err
	}
	return k, secret, nil
}

// ListKeys lists an account's active keys.
func (s *Service) ListKeys(ctx context.Context, accountID string) ([]APIKey, error) {
	rows, err := s.db.R.QueryContext(ctx, `SELECT id, name, prefix, created_at, last_used_at FROM api_keys
		WHERE account_id = ? AND revoked_at IS NULL ORDER BY created_at`, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []APIKey{}
	for rows.Next() {
		var k APIKey
		var created int64
		var used sql.NullInt64
		if err := rows.Scan(&k.ID, &k.Name, &k.Prefix, &created, &used); err != nil {
			return nil, err
		}
		k.CreatedAt = time.UnixMilli(created).UTC()
		if used.Valid {
			t := time.UnixMilli(used.Int64).UTC()
			k.LastUsedAt = &t
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// RevokeKey revokes a key immediately.
func (s *Service) RevokeKey(ctx context.Context, accountID, keyID string) error {
	res, err := s.db.W.ExecContext(ctx, `UPDATE api_keys SET revoked_at = ? WHERE id = ? AND account_id = ? AND revoked_at IS NULL`,
		s.now().UnixMilli(), keyID, accountID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errs.NotFound("API key not found")
	}
	return nil
}

// AuthenticateKey returns the account an API key belongs to.
func (s *Service) AuthenticateKey(ctx context.Context, secret string) (*Account, error) {
	if !strings.HasPrefix(secret, KeyPrefix) {
		return nil, errs.Unauthorized("invalid API key")
	}
	var keyID, accountID string
	var lastUsed sql.NullInt64
	err := s.db.R.QueryRowContext(ctx, `SELECT id, account_id, last_used_at FROM api_keys WHERE key_hash = ? AND revoked_at IS NULL`,
		ids.Hash(secret)).Scan(&keyID, &accountID, &lastUsed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.Unauthorized("invalid or revoked API key")
	}
	if err != nil {
		return nil, err
	}
	// Record use at most once a minute, to keep writes off the hot path.
	now := s.now().UnixMilli()
	if !lastUsed.Valid || now-lastUsed.Int64 > 60_000 {
		_, _ = s.db.W.ExecContext(ctx, `UPDATE api_keys SET last_used_at = ? WHERE id = ?`, now, keyID)
	}
	return s.Get(ctx, accountID)
}

// Sweep deletes expired sessions.
func (s *Service) Sweep(ctx context.Context) error {
	_, err := s.db.W.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at <= ?`, s.now().UnixMilli())
	return err
}

// --- passwords ---

var dummyHash, _ = hashPassword("not a real password")

func hashPassword(pw string) (string, error) {
	salt := []byte(ids.Random(16))
	key, err := pbkdf2.Key(sha256.New, pw, salt, PasswordIterations, 32)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("pbkdf2-sha256$%d$%s$%s", PasswordIterations,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key)), nil
}

func checkPassword(pw, encoded string) bool {
	parts := strings.Split(encoded, "$")
	if len(parts) != 4 || parts[0] != "pbkdf2-sha256" {
		return false
	}
	iter, err := strconv.Atoi(parts[1])
	if err != nil || iter < 1 {
		return false
	}
	salt, err1 := base64.RawStdEncoding.DecodeString(parts[2])
	want, err2 := base64.RawStdEncoding.DecodeString(parts[3])
	if err1 != nil || err2 != nil {
		return false
	}
	got, err := pbkdf2.Key(sha256.New, pw, salt, iter, len(want))
	return err == nil && subtle.ConstantTimeCompare(got, want) == 1
}
