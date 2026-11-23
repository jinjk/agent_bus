package main

import (
	"agentbus/registry/internal/api"
	"agentbus/registry/internal/config"
	"agentbus/registry/internal/migrations"
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/s3x"
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if e := run(); e != nil {
		slog.Error("startup failed", "error", e)
		os.Exit(1)
	}
}
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	c, e := config.Load()
	if e != nil {
		return e
	}
	db, e := pgxpool.New(ctx, c.DatabaseURL)
	if e != nil {
		return e
	}
	defer db.Close()
	if e = migrations.Apply(ctx, db); e != nil {
		return e
	}
	objects, e := s3x.New(ctx, c)
	if e != nil {
		return e
	}
	if e = objects.Bootstrap(ctx); e != nil {
		return e
	}
	bus, e := natsx.New(c)
	if e != nil {
		return e
	}
	defer bus.Conn.Close()
	path := os.Getenv("STREAMS_FILE")
	if path == "" {
		path = "../deploy/nats/streams.json"
	}
	if e = bus.Bootstrap(path); e != nil {
		return e
	}
	service := &api.Server{DB: db, S3: objects, Bus: bus, Config: c}
	go service.Background(ctx)
	httpServer := &http.Server{Addr: c.Listen, Handler: service.Router(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 60 * time.Second, WriteTimeout: 65 * time.Second, IdleTimeout: 60 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- httpServer.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdown)
	case e = <-errCh:
		if e == http.ErrServerClosed {
			return nil
		}
		return e
	}
}
