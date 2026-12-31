// Command siglobal runs the SiGlobal backend.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/tyowk/siglobal/internal/app"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/config"
	"github.com/tyowk/siglobal/internal/logging"
)

func main() { os.Exit(run()) }

func run() int {
	if len(os.Args) > 1 && os.Args[1] == "master-key" {
		path := "./data/master.sock"
		if len(os.Args) == 3 {
			path = os.Args[2]
		} else if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: siglobal master-key [socket-path]")
			return 2
		}
		secret, err := auth.ReadLocalMasterKey(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "siglobal: %v\n", err)
			return 1
		}
		fmt.Fprintln(os.Stdout, secret)
		return 0
	}

	if err := config.LoadDotEnv(".env"); err != nil {
		fmt.Fprintf(os.Stderr, "siglobal: %v\n", err)
		return 2
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "siglobal: invalid configuration:\n%v\n", err)
		return 2
	}

	log, err := logging.NewWithFormat(cfg.Env, cfg.LogFormat, cfg.LogLevel, os.Stdout, cfg.LogColor)
	if err != nil {
		fmt.Fprintf(os.Stderr, "siglobal: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a, err := app.New(ctx, cfg, log)
	if err != nil {
		log.Error().Str("operation", "startup").Str("result", "error").Err(err).Msg("startup failed")
		return 1
	}
	if err := a.Run(ctx); err != nil {
		log.Error().Str("operation", "run").Str("result", "error").Err(err).Msg("server stopped with error")
		return 1
	}
	log.Info().Str("operation", "run").Str("result", "ok").Msg("stopped cleanly")
	return 0
}
