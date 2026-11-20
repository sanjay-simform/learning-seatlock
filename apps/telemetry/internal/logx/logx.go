// Package logx sets up the service's slog JSON logger: stdout plus
// $LOG_DIR/telemetry.jsonl when LOG_DIR is set.
package logx

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

type ctxKey struct{}

type ids struct{ correlation, causation string }

// WithIDs stores correlation/causation ids for the handler to stamp on records.
func WithIDs(ctx context.Context, correlationID, causationID string) context.Context {
	return context.WithValue(ctx, ctxKey{}, ids{correlationID, causationID})
}

type idHandler struct{ slog.Handler }

func (h idHandler) Handle(ctx context.Context, r slog.Record) error {
	v, _ := ctx.Value(ctxKey{}).(ids)
	r.AddAttrs(slog.String("correlationId", v.correlation), slog.String("causationId", v.causation))
	return h.Handler.Handle(ctx, r)
}

func (h idHandler) WithAttrs(a []slog.Attr) slog.Handler { return idHandler{h.Handler.WithAttrs(a)} }
func (h idHandler) WithGroup(n string) slog.Handler      { return idHandler{h.Handler.WithGroup(n)} }

// New returns the logger and a close func for the file sink. Use the *Context
// methods (InfoContext...) with WithIDs to carry ids; otherwise they are "".
func New(logDir string) (*slog.Logger, func() error, error) {
	var w io.Writer = os.Stdout
	closeFn := func() error { return nil }
	if logDir != "" {
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("log dir: %w", err)
		}
		f, err := os.OpenFile(filepath.Join(logDir, "telemetry.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, nil, fmt.Errorf("open log file: %w", err)
		}
		w = io.MultiWriter(os.Stdout, f)
		closeFn = f.Close
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{})
	return slog.New(idHandler{h}).With("service", "telemetry"), closeFn, nil
}
