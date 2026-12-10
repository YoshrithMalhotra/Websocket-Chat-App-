// Package ids generates random identifiers and secrets.
package ids

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
)

var enc = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// Random returns n random bytes encoded as lowercase base32.
func Random(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return enc.EncodeToString(b)
}

// New returns a random id with the given prefix, e.g. New("q") -> "q_k3j...".
func New(prefix string) string { return prefix + "_" + Random(12) }

// Hash returns the hex SHA-256 of s. Used to store secrets (API keys, session
// tokens) so that a database leak does not reveal them.
func Hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
