// Command telemetry: HTTP ingest -> Kafka, and the windowed rollup runner -> Postgres. gRPC query lands in Task 7.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/seatlock/telemetry/internal/ingest"
	"github.com/seatlock/telemetry/internal/logx"
	"github.com/seatlock/telemetry/internal/rollup"
	"github.com/seatlock/telemetry/internal/store"
	"github.com/seatlock/telemetry/internal/window"
)

// idleAfter: close a partition's open windows after 2x window + lateness of wall time without accepted events.
const idleAfter = (2*window.WindowMs + window.LatenessMs) * time.Millisecond

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "telemetry:", err)
		os.Exit(1)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func run() error {
	log, closeLog, err := logx.New(os.Getenv("LOG_DIR"))
	if err != nil {
		return err
	}
	defer func() { _ = closeLog() }()
	slog.SetDefault(log)

	brokers, pgURL := os.Getenv("KAFKA_BROKERS"), os.Getenv("POSTGRES_URL")
	if brokers == "" || pgURL == "" {
		return errors.New("KAFKA_BROKERS and POSTGRES_URL are required")
	}
	port := env("TELEMETRY_HTTP_PORT", "3005")
	topic := env("TELEMETRY_TOPIC", "seatlock.telemetry.v1")
	schema := env("TELEMETRY_PG_SCHEMA", "public")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cl, err := ingest.NewClient(strings.Split(brokers, ","))
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer cl.Close()
	if err := ingest.EnsureTopic(ctx, cl, topic); err != nil {
		return err
	}
	st, err := store.Open(ctx, pgURL, schema)
	if err != nil {
		return err
	}
	defer st.Close()

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           ingest.NewHandler(ingest.NewProduceFn(cl, topic), ingest.TopicPartitions, time.Now, log),
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			httpErr <- fmt.Errorf("http: %w", err)
		}
	}()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	runErr := make(chan error, 1)
	go func() { runErr <- rollup.Run(runCtx, cl, st, topic, ingest.TopicPartitions, idleAfter) }()
	log.Info("telemetry started", "httpPort", port, "topic", topic, "schema", schema)

	var fatal error
	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case fatal = <-httpErr:
	case fatal = <-runErr:
		runErr = nil // already returned
		if fatal == nil {
			fatal = errors.New("rollup runner stopped unexpectedly")
		}
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		fatal = errors.Join(fatal, fmt.Errorf("http shutdown: %w", err))
	}
	cancelRun()
	if runErr != nil {
		fatal = errors.Join(fatal, <-runErr)
	}
	if fatal != nil {
		log.Error("telemetry stopped", "err", fatal.Error())
	}
	return fatal
}
