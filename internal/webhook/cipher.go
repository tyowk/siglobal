// Package webhook manages the Discord webhook pools used to deliver messages:
// encrypted token storage, registration, rotation, health detection and repair
// requests.
package webhook

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

// SecretString holds a webhook token. It never reveals itself through fmt,
// logging or JSON; call Reveal at the single point where the token is used.
type SecretString string

const redacted = "[REDACTED]"

func (SecretString) String() string               { return redacted }
func (SecretString) GoString() string             { return redacted }
func (SecretString) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }
func (SecretString) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// Reveal returns the token.
func (s SecretString) Reveal() string { return string(s) }

const (
	cipherVersion = 1
	nonceSize     = 12
	aadPrefix     = "siglobal:webhook:v1:"
)

// Cipher encrypts webhook tokens with AES-256-GCM.
//
// Stored form: version byte | 12-byte random nonce | ciphertext+tag. The
// webhook ID is bound in as additional authenticated data, so a ciphertext
// copied onto another webhook's row fails to decrypt.
type Cipher struct {
	aead cipher.AEAD
}

// NewCipher creates a cipher from a 32-byte key.
func NewCipher(key []byte) (*Cipher, error) {
	if len(key) != 32 {
		return nil, errors.New("encryption key must be 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("init cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("init gcm: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

// Seal encrypts plaintext for the given webhook ID.
func (c *Cipher) Seal(webhookID string, plaintext []byte) ([]byte, error) {
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	out := make([]byte, 0, 1+nonceSize+len(plaintext)+c.aead.Overhead())
	out = append(out, cipherVersion)
	out = append(out, nonce...)
	return c.aead.Seal(out, nonce, plaintext, []byte(aadPrefix+webhookID)), nil
}

// Open decrypts a value produced by Seal for the same webhook ID.
func (c *Cipher) Open(webhookID string, blob []byte) ([]byte, error) {
	if len(blob) < 1+nonceSize+c.aead.Overhead() || blob[0] != cipherVersion {
		return nil, errors.New("malformed encrypted token")
	}
	nonce := blob[1 : 1+nonceSize]
	pt, err := c.aead.Open(nil, nonce, blob[1+nonceSize:], []byte(aadPrefix+webhookID))
	if err != nil {
		return nil, errors.New("could not decrypt token") // never include details
	}
	return pt, nil
}

// SelfTest round-trips a value; it backs the readiness check.
func (c *Cipher) SelfTest() error {
	blob, err := c.Seal("selftest", []byte("ok"))
	if err != nil {
		return err
	}
	pt, err := c.Open("selftest", blob)
	if err != nil || string(pt) != "ok" {
		return errors.New("encryption self-test failed")
	}
	return nil
}
