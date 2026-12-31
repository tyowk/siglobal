// Package logging builds the environment-aware logger used by every component.
package logging

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

func init() {
	zerolog.TimestampFunc = func() time.Time { return time.Now().UTC() }
}

// New returns a JSON logger writing to w at the given level.
//
// Callers must never log secrets: API keys, webhook
// tokens, encryption keys, or message content.
func New(level string, w io.Writer) (zerolog.Logger, error) {
	return NewForEnvironment("development", level, w, false)
}

// NewForEnvironment centrally selects the process log format.
// Production uses a readable console writer; development and test use JSON.
func NewForEnvironment(environment, level string, w io.Writer, color bool) (zerolog.Logger, error) {
	return NewWithFormat(environment, "auto", level, w, color)
}

// NewWithFormat allows production operators to select JSON for log collectors.
// The auto format uses pretty console output only in production.
func NewWithFormat(environment, format, level string, w io.Writer, color bool) (zerolog.Logger, error) {
	lvl, err := zerolog.ParseLevel(level)
	if err != nil {
		return zerolog.Logger{}, fmt.Errorf("invalid log level %q: %w", level, err)
	}
	if lvl == zerolog.NoLevel {
		return zerolog.Logger{}, fmt.Errorf("invalid log level %q", level)
	}
	environment = strings.ToLower(environment)
	format = strings.ToLower(format)
	if format == "" {
		format = "auto"
	}
	if format != "auto" && format != "json" {
		return zerolog.Logger{}, fmt.Errorf("invalid log format %q: expected auto or json", format)
	}
	if environment != "production" && environment != "development" && environment != "test" {
		return zerolog.Logger{}, fmt.Errorf("invalid environment %q", environment)
	}
	var output io.Writer = w
	if environment == "production" && format == "auto" {
		output = zerolog.ConsoleWriter{
			Out:        w,
			TimeFormat: time.RFC3339,
			NoColor:    !color,
			FormatLevel: func(i any) string {
				levelName := strings.ToUpper(fmt.Sprint(i))
				switch levelName {
				case "DEBUG", "TRACE":
					return levelName
				case "INFO":
					return "INF"
				case "WARN":
					return "WRN"
				case "ERROR", "FATAL", "PANIC":
					return "ERR"
				default:
					return levelName
				}
			},
		}
	}
	return zerolog.New(output).Level(lvl).With().Timestamp().Str("service", "siglobal").Logger(), nil
}

// Component returns a child logger tagged with the component name.
func Component(l zerolog.Logger, name string) zerolog.Logger {
	return l.With().Str("component", name).Logger()
}
