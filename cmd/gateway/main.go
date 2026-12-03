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
	"runtime/debug"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"go_gateway/internal/gateway"
	"go_gateway/migrations"
)

var buildVersion string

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
	legacyApp := flags.String("application", "", "permanent application ID for convert-config")
	previous := flags.Bool("previous-key", false, "include the previous service key in the converted config")
	checkEnv := flags.Bool("env", false, "check credentials and database schema")
	channel := flags.String("channel", "codex", "channel ID for login")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: gateway [serve|check|login|migrate|convert-config] [-config config.yaml] [-channel codex]")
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
	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	if (command == "check" || command == "serve") && cfg.SchemaVersion != 2 {
		return fmt.Errorf("%s requires config_schema_version 2; see docs/migration-v2.md", command)
	}
	dbEnv := cfg.Database.URLEnv
	if dbEnv == "" {
		dbEnv = "DATABASE_URL"
	}
	if command == "migrate" {
		if os.Getenv(dbEnv) == "" {
			return fmt.Errorf("%s is required", dbEnv)
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, os.Getenv(dbEnv))
		if err != nil {
			return fmt.Errorf("connect for migration: %w", err)
		}
		defer conn.Close(context.Background())
		if _, err := conn.Exec(ctx, migrations.All()); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
		log.Info("schema_applied")
		return nil
	}
	switch command {
	case "convert-config":
		converted, err := cfg.ConvertLegacy(*legacyApp, *previous)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(converted)
		return err
	case "check":
		if *checkEnv {
			store, err := gateway.OpenStore(ctx, os.Getenv(dbEnv))
			if err != nil {
				return err
			}
			defer store.Close()
			app, err := gateway.NewServer(cfg, store, log)
			if err != nil {
				return err
			}
			defer app.Wait()
			check, cancel := context.WithTimeout(ctx, cfg.Timeouts.Persist)
			defer cancel()
			if err := store.Ping(check); err != nil {
				return err
			}
			if !app.Ready() {
				return fmt.Errorf("no local route is ready")
			}
		}
		log.Info("configuration_valid", "config_version", cfg.Version, "models", len(cfg.Routes)+len(cfg.Models), "channels", len(cfg.Channels))
		return nil
	case "login":
		for _, ch := range cfg.Channels {
			if ch.ID == *channel {
				if !ch.Enabled || ch.Protocol != "codex" {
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
	store, err := gateway.OpenStore(ctx, os.Getenv(dbEnv))
	if err != nil {
		return err
	}

	app, err := gateway.NewServer(cfg, store, log)
	if err != nil {
		return err
	}
	requests, cancelRequests := context.WithCancelCause(context.Background())
	defer cancelRequests(gateway.ErrShutdown)
	server := &http.Server{Addr: cfg.Server.Listen, Handler: app.Handler(), ReadHeaderTimeout: cfg.Timeouts.ReadHeaders, IdleTimeout: 90 * time.Second, MaxHeaderBytes: cfg.Server.MaxHeaderBytes, BaseContext: func(net.Listener) context.Context { return requests }}
	listener, err := net.Listen("tcp", cfg.Server.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	finish := func() error {
		done := make(chan struct{})
		go func() { app.Wait(); store.Close(); close(done) }()
		select {
		case <-done:
			return nil
		case <-time.After(cfg.Timeouts.Persist + 2*time.Second):
			return errors.New("shutdown cleanup deadline reached; usage records may be missing")
		}
	}
	version := buildVersion
	if version == "" {
		if info, ok := debug.ReadBuildInfo(); ok {
			version = info.Main.Version
			dirty := false
			for _, v := range info.Settings {
				switch v.Key {
				case "vcs.revision":
					version = v.Value
				case "vcs.modified":
					dirty = v.Value == "true"
				}
			}
			if dirty {
				version += "-modified"
			}
		}
	}
	log.Info("gateway_started", "build_version", version, "adapter_version", "1", "listen", listener.Addr().String(), "config_version", cfg.Version)
	select {
	case err := <-result:
		app.Drain()
		cancelRequests(gateway.ErrShutdown)
		if err := finish(); err != nil {
			return err
		}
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
		cancelRequests(gateway.ErrShutdown)
		if err := server.Close(); err != nil {
			log.Warn("close_server_failed", "error", err)
		}
	}
	if err := finish(); err != nil {
		return err
	}
	log.Info("gateway_stopped")
	return nil
}
