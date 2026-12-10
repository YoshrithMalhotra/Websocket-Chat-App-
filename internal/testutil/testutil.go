// Package testutil has helpers shared by StreamForge's tests.
package testutil

import (
	"path/filepath"
	"testing"

	"github.com/YoshrithMalhotra/streamforge/internal/db"
)

// DB opens a fresh database in a temporary directory.
func DB(t testing.TB) *db.DB {
	t.Helper()
	d, err := db.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// Account inserts an account row and returns its id.
func Account(t testing.TB, d *db.DB, id, plan string) string {
	t.Helper()
	if _, err := d.W.Exec(`INSERT INTO accounts (id, email, password_hash, plan, created_at) VALUES (?,?,?,?,0)`,
		id, id+"@example.com", "x", plan); err != nil {
		t.Fatal(err)
	}
	return id
}
