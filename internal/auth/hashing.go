// Package auth implements SiGlobal's credentials: the runtime master key,
// permanent API keys and the permission model.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
)

// Token prefixes identify the credential type at a glance.
const (
	RESTAPIKeyPrefix = "sg_rest_"
	GatewayKeyPrefix = "sg_gateway_"
	MasterKeyPrefix  = "sg_master_"
	GatewayIDPrefix  = "gwid_"

	// maxTokenLen bounds how much of a presented credential is ever processed.
	maxTokenLen = 128
)

// randomToken returns prefix plus 256 bits from the OS CSPRNG, base64url
// encoded.
func randomToken(prefix string) (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// HashToken returns the hex SHA-256 of a credential. The credentials are 256
// bits of randomness, so a plain fast hash is appropriate (unlike passwords);
// the hash is what gets stored, never the credential.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func equalHash(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
