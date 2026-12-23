package core

import (
	"crypto/rand"
	"encoding/hex"
)

// NewMsgID returns an opaque m_-prefixed ID with 128 bits of randomness.
// A 32-bit random ID has an appreciable collision probability even at 10,000
// messages. Existing persisted IDs retain their original values.
func NewMsgID() string {
	var b [16]byte
	// With this workspace's Go version, rand.Read fills b or terminates on
	// entropy failure; it never returns a recoverable error.
	_, _ = rand.Read(b[:])
	return "m_" + hex.EncodeToString(b[:])
}
