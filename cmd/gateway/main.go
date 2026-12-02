package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"go_gateway/internal/gateway"
	"go_gateway/migrations"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("gateway_failed", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	command := "serve"
	args := os.Args[1:]
	if len(args) > 0 && len(args[0]) > 0 && args[0][0] != '-' {
		command, args = args[0], args[1:]
	}
	flags := flag.NewFlagSet("gateway "+command, flag.ContinueOnError)
	configPath := flags.String("config", "config.yaml", "YAML configuration path")
	channel := flags.String("channel", "codex", "channel ID for login")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: gateway [serve|check|login|migrate] [-config config.yaml] [-channel codex]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if command == "migrate" {
		if os.Getenv("DATABASE_URL") == "" {
			return fmt.Errorf("DATABASE_URL is required")
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			return fmt.Errorf("connect for migration: %w", err)
		}
		defer conn.Close(context.Background())
		if _, err := conn.Exec(ctx, migrations.Schema); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
		log.Info("schema_applied")
		return nil
	}
	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	switch command {
	case "check":
		log.Info("configuration_valid", "config_version", cfg.Version, "models", len(cfg.Models), "channels", len(cfg.Channels))
		return nil
	case "login":
		for _, ch := range cfg.Channels {
			if ch.ID == *channel {
				if ch.Protocol != "codex" {
					return fmt.Errorf("channel %s uses an API key, not OAuth", ch.ID)
				}
				return gateway.Login(ctx, ch.CredentialFile, os.Stdout)
			}
		}
		return fmt.Errorf("unknown channel %q", *channel)
	case "serve":
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	store, err := gateway.OpenStore(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer store.Close()
	app, err := gateway.NewServer(cfg, store, log)
	if err != nil {
		return err
	}
	requests, cancelRequests := context.WithCancel(context.Background())
	defer cancelRequests()
	server := &http.Server{Addr: cfg.Server.Listen, Handler: app.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32 << 10, BaseContext: func(net.Listener) context.Context { return requests }}
	listener, err := net.Listen("tcp", cfg.Server.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	log.Info("gateway_started", "listen", listener.Addr().String(), "config_version", cfg.Version)
	select {
	case err := <-result:
		app.Drain()
		cancelRequests()
		app.Wait()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	app.Drain()
	drain, cancel := context.WithTimeout(context.Background(), cfg.Server.Shutdown)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		log.Warn("shutdown_deadline_reached", "error", err)
		cancelRequests()
		if err := server.Close(); err != nil {
			log.Warn("close_server_failed", "error", err)
		}
	}
	app.Wait()
	log.Info("gateway_stopped")
	return nil
}
