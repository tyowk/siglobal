// Package message validates, normalizes and durably accepts messages sent by
// gateways.
package message

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"
)

// discordEpochMillis is the start of Discord's snowflake clock (2015-01-01).
const discordEpochMillis = 1420070400000

// ParseSnowflake parses a Discord ID.
func ParseSnowflake(s string) (uint64, bool) {
	if len(s) == 0 || len(s) > 20 {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	return n, true
}

// SnowflakeTime returns the creation time encoded in a Discord ID.
func SnowflakeTime(s string) (time.Time, bool) {
	n, ok := ParseSnowflake(s)
	if !ok {
		return time.Time{}, false
	}
	return time.UnixMilli(int64(n>>22) + discordEpochMillis), true
}

// NewGlobalID returns a UUIDv7: a time-ordered ID, so new messages cluster at
// the end of the primary-key index, with 74 random bits so IDs cannot be
// guessed.
func NewGlobalID(now time.Time) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[6:]); err != nil {
		return "", fmt.Errorf("generate message id: %w", err)
	}
	ms := uint64(now.UnixMilli())
	b[0], b[1], b[2], b[3], b[4], b[5] = byte(ms>>40), byte(ms>>32), byte(ms>>24), byte(ms>>16), byte(ms>>8), byte(ms)
	b[6] = b[6]&0x0f | 0x70 // version 7
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}

// ValidGlobalID reports whether s looks like an ID from NewGlobalID.
func ValidGlobalID(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
