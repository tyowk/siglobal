package auth

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// LocalMasterKeySocket exposes the runtime key only through a permission-
// restricted local Unix socket, never through a public HTTP endpoint or file.
type LocalMasterKeySocket struct {
	path     string
	listener net.Listener
	secret   string
	done     chan struct{}
	cancel   context.CancelFunc
	once     sync.Once
}

// StartLocalMasterKeySocket starts a local-only retrieval socket.
func (m *MasterKey) StartLocalMasterKeySocket(ctx context.Context, path string) (*LocalMasterKeySocket, error) {
	if m == nil || m.secret == "" {
		return nil, errors.New("runtime master key is unavailable")
	}
	if path == "" || path == "-" {
		return nil, errors.New("master key socket path is disabled")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create master key socket directory: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("master key socket path exists and is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, errors.New("master key socket is already active")
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove stale master key socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect master key socket path: %w", err)
	}

	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen on master key socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("restrict master key socket permissions: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	s := &LocalMasterKeySocket{path: path, listener: listener, secret: m.secret, done: make(chan struct{}), cancel: cancel}
	go s.serve(runCtx)
	return s, nil
}

func (s *LocalMasterKeySocket) serve(ctx context.Context) {
	defer close(s.done)
	go func() {
		<-ctx.Done()
		_ = s.listener.Close()
	}()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.serveConn(conn)
	}
}

func (s *LocalMasterKeySocket) serveConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	command, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || strings.TrimSpace(command) != "GET MASTER KEY" {
		return
	}
	_, _ = fmt.Fprintln(conn, s.secret)
}

// Close stops the socket and removes its filesystem entry.
func (s *LocalMasterKeySocket) Close(ctx context.Context) error {
	var closeErr error
	s.once.Do(func() {
		s.cancel()
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = err
		}
		select {
		case <-s.done:
		case <-ctx.Done():
			closeErr = errors.Join(closeErr, ctx.Err())
		}
		if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			closeErr = errors.Join(closeErr, err)
		}
	})
	return closeErr
}

// ReadLocalMasterKey retrieves the runtime credential through the local socket.
func ReadLocalMasterKey(path string) (string, error) {
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		return "", fmt.Errorf("connect to master key socket: %w", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintln(conn, "GET MASTER KEY"); err != nil {
		return "", fmt.Errorf("request master key: %w", err)
	}
	secret, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read master key: %w", err)
	}
	secret = strings.TrimSpace(secret)
	if !strings.HasPrefix(secret, MasterKeyPrefix) || len(secret) > maxTokenLen {
		return "", errors.New("master key socket returned an invalid credential")
	}
	return secret, nil
}
