package auth

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidCredentials is returned for every credential failure (unknown,
	// revoked, expired, malformed) so callers cannot tell the cases apart.
	ErrInvalidCredentials = errors.New("invalid credentials")
	// ErrNotFound means the requested resource does not exist.
	ErrNotFound = errors.New("not found")
	// ErrForbidden means the caller may not perform the requested change, for
	// example granting a permission they do not hold.
	ErrForbidden = errors.New("forbidden")
)

// InvalidInputError carries a client-safe validation message.
type InvalidInputError struct{ Message string }

func (e *InvalidInputError) Error() string { return e.Message }

func invalid(format string, args ...any) error {
	return &InvalidInputError{Message: fmt.Sprintf(format, args...)}
}

// ConflictError means the request clashes with existing state, for example
// registering something that is already registered. The message is client-safe.
type ConflictError struct{ Message string }

func (e *ConflictError) Error() string { return e.Message }
