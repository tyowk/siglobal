package logging

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestNewWritesJSONAndHonorsLevel(t *testing.T) {
	var buf bytes.Buffer
	log, err := New("warn", &buf)
	if err != nil {
		t.Fatal(err)
	}
	log.Info().Msg("hidden")
	if buf.Len() != 0 {
		t.Fatalf("info logged at warn level: %s", buf.String())
	}
	child := Component(log, "test")
	child.Warn().Str("operation", "op").Msg("shown")

	var m map[string]any
	if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
		t.Fatalf("not JSON: %v: %s", err, buf.String())
	}
	for _, k := range []string{"time", "level", "component", "operation", "message", "service"} {
		if _, ok := m[k]; !ok {
			t.Errorf("missing field %q in %s", k, buf.String())
		}
	}
}

func TestNewRejectsBadLevel(t *testing.T) {
	for _, lvl := range []string{"", "loud", "disabled "} {
		if _, err := New(lvl, &bytes.Buffer{}); err == nil {
			t.Errorf("level %q accepted", lvl)
		}
	}
}

func TestNewForEnvironment(t *testing.T) {
	t.Run("development is JSON", func(t *testing.T) {
		var buf bytes.Buffer
		log, err := NewForEnvironment("development", "info", &buf, false)
		if err != nil {
			t.Fatal(err)
		}
		log.Info().Str("component", "gateway").Msg("ready")
		var event map[string]any
		if err := json.Unmarshal(buf.Bytes(), &event); err != nil {
			t.Fatalf("development log is not JSON: %v: %s", err, buf.String())
		}
		if timestamp, ok := event["time"].(string); !ok || !strings.HasSuffix(timestamp, "Z") {
			t.Fatalf("timestamp is not UTC: %#v", event["time"])
		}
	})

	t.Run("production is readable and can disable color", func(t *testing.T) {
		var buf bytes.Buffer
		log, err := NewForEnvironment("production", "info", &buf, false)
		if err != nil {
			t.Fatal(err)
		}
		log.Info().Str("component", "gateway").Msg("ready")
		out := buf.String()
		if !bytes.Contains([]byte(out), []byte("INF")) || !bytes.Contains([]byte(out), []byte("gateway")) {
			t.Fatalf("unexpected production output: %q", out)
		}
		if bytes.Contains([]byte(out), []byte("\x1b[")) {
			t.Fatalf("color was not disabled: %q", out)
		}
	})

	t.Run("unknown environment rejected", func(t *testing.T) {
		if _, err := NewForEnvironment("staging", "info", &bytes.Buffer{}, false); err == nil {
			t.Fatal("unknown environment accepted")
		}
	})

	t.Run("production JSON override remains machine-readable", func(t *testing.T) {
		var buf bytes.Buffer
		log, err := NewWithFormat("production", "json", "info", &buf, false)
		if err != nil {
			t.Fatal(err)
		}
		log.Info().Msg("ready")
		var event map[string]any
		if err := json.Unmarshal(buf.Bytes(), &event); err != nil {
			t.Fatalf("production JSON override is not JSON: %v: %s", err, buf.String())
		}
	})
}
