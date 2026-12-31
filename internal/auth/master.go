package auth

// MasterKey is the runtime master key. It is regenerated on every
// start, so a restart invalidates it.
type MasterKey struct {
	hash   string
	secret string
}

// NewMasterKey generates a fresh key and retains it only in process memory for
// trusted local administrative operations.
func NewMasterKey() (*MasterKey, string, error) {
	token, err := randomToken(MasterKeyPrefix)
	if err != nil {
		return nil, "", err
	}
	return &MasterKey{hash: HashToken(token), secret: token}, token, nil
}

// Verify reports whether token is the master key, in constant time.
func (m *MasterKey) Verify(token string) bool {
	if m == nil || len(token) > maxTokenLen {
		return false
	}
	return equalHash(HashToken(token), m.hash)
}

func (*MasterKey) String() string   { return "[REDACTED]" }
func (*MasterKey) GoString() string { return "[REDACTED]" }
