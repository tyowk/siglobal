package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/rs/zerolog"
)

type closer struct {
	name string
	fn   func(ctx context.Context) error
}

// shutdownStack runs registered closers in reverse registration order, so
// components are stopped before the things they depend on (for example the
// HTTP server before the database). It runs at most once.
type shutdownStack struct {
	log     zerolog.Logger
	mu      sync.Mutex
	closers []closer
	once    sync.Once
	err     error
}

func newShutdownStack(log zerolog.Logger) *shutdownStack {
	return &shutdownStack{log: log}
}

func (s *shutdownStack) add(name string, fn func(ctx context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closers = append(s.closers, closer{name: name, fn: fn})
}

// run executes every closer, continuing past failures, and returns the joined
// errors. Later calls return the first call's result.
func (s *shutdownStack) run(ctx context.Context) error {
	s.once.Do(func() {
		s.mu.Lock()
		closers := append([]closer(nil), s.closers...)
		s.mu.Unlock()

		var errs []error
		for _, c := range slices.Backward(closers) {

			if err := c.fn(ctx); err != nil {
				s.log.Error().
					Str("component", "shutdown").
					Str("operation", "stop").
					Str("target", c.name).
					Str("result", "error").
					Err(err).
					Msg("shutdown step failed")
				errs = append(errs, fmt.Errorf("%s: %w", c.name, err))
				continue
			}
			s.log.Info().
				Str("component", "shutdown").
				Str("operation", "stop").
				Str("target", c.name).
				Str("result", "ok").
				Msg("shutdown step complete")
		}
		s.err = errors.Join(errs...)
	})
	return s.err
}
