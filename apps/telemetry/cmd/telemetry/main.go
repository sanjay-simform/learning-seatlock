// Command telemetry: HTTP ingest -> Kafka, the windowed rollup runner -> Postgres, and the gRPC query API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/grpcapi"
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
	grpcPort := env("TELEMETRY_GRPC_PORT", "50051")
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

	// ponytail: ingest (HTTP) and query (gRPC) are unauthenticated, plaintext and bind all interfaces — a documented
	// Phase 7 gap. Add auth/TLS (or bind to an internal interface) before anything acts on bot scores.
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           ingest.NewHandler(ingest.NewProduceFn(cl, topic), ingest.TopicPartitions, time.Now, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second, // bounds a slow body holding a connection open
	}
	httpErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			httpErr <- fmt.Errorf("http: %w", err)
		}
	}()
	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}
	gs := grpc.NewServer()
	gen.RegisterTelemetryQueryServer(gs, grpcapi.New(st, log))
	grpcErr := make(chan error, 1)
	go func() {
		if err := gs.Serve(lis); err != nil {
			grpcErr <- fmt.Errorf("grpc: %w", err)
		}
	}()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	runErr := make(chan error, 1)
	go func() { runErr <- rollup.Run(runCtx, cl, st, topic, ingest.TopicPartitions, idleAfter, log) }()
	log.Info("telemetry started", "httpPort", port, "grpcPort", grpcPort, "topic", topic, "schema", schema)

	var fatal error
	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case fatal = <-httpErr:
	case fatal = <-grpcErr:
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
	stopped := make(chan struct{})
	go func() { gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-shutCtx.Done():
		gs.Stop()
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
