// Package ingest is the HTTP firehose: validate a batch, wrap each event in an
// Envelope, produce one Kafka record per event.
package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/logx"
	"github.com/seatlock/telemetry/internal/partition"
	"google.golang.org/protobuf/proto"
)

const (
	maxEvents   = 500
	maxBody     = 256 << 10
	maxAge      = time.Hour
	maxSkew     = 60 * time.Second
	payloadType = "seatlock.v1.TelemetryEvent"
)

// ValidID reports whether s is a legal session/performance/correlation id.
func ValidID(s string) bool { return idRe.MatchString(s) }

var (
	idRe  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	kinds = map[string]gen.EventKind{
		"VIEW_SEATMAP": gen.EventKind_VIEW_SEATMAP,
		"HOLD_ATTEMPT": gen.EventKind_HOLD_ATTEMPT,
		"QUEUE_JOIN":   gen.EventKind_QUEUE_JOIN,
		"PAGE_VIEW":    gen.EventKind_PAGE_VIEW,
	}
)

// Record is one Kafka record bound for an explicit partition.
type Record struct {
	Partition int32
	Key       string
	Headers   map[string]string
	Value     []byte
}

// ProduceFn sends a whole batch in one call. A mid-batch failure can leave a
// prefix of the batch in Kafka; the client gets 503 and may retry. Event ids
// are minted per request, so a retry can duplicate that prefix (at-least-once).
type ProduceFn func(ctx context.Context, recs []Record) error

type inEvent struct {
	SessionID     string `json:"sessionId"`
	PerformanceID string `json:"performanceId"`
	Kind          string `json:"kind"`
	TsMs          int64  `json:"tsMs"`
	UserAgent     string `json:"userAgent"`
}

type request struct {
	Events []inEvent `json:"events"`
}

func NewHandler(produce ProduceFn, topicPartitions int32, now func() time.Time, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /v1/events", func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, produce, topicPartitions, now(), log)
	})
	return mux
}

func handle(w http.ResponseWriter, r *http.Request, produce ProduceFn, parts int32, now time.Time, log *slog.Logger) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	var req request
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) { // reject trailing garbage / oversize tail
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if err := validate(req.Events, now); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	corr := r.Header.Get("X-Correlation-Id")
	if !idRe.MatchString(corr) {
		corr = uuid.NewString()
	}
	ip := clientIP(r)
	sum := sha256.Sum256([]byte(ip))
	ipHash := hex.EncodeToString(sum[:])[:16]

	recs := make([]Record, 0, len(req.Events))
	for _, e := range req.Events {
		eventID, err := uuid.NewV7()
		if err != nil {
			fail(w, r, log, corr, "uuid", err, http.StatusInternalServerError)
			return
		}
		id := eventID.String()
		payload, err := proto.Marshal(&gen.TelemetryEvent{
			SessionId: e.SessionID, PerformanceId: e.PerformanceID, Kind: kinds[e.Kind],
			TsMs: e.TsMs, UserAgent: e.UserAgent, IpHash: ipHash,
		})
		if err != nil {
			fail(w, r, log, corr, "marshal event", err, http.StatusInternalServerError)
			return
		}
		value, err := proto.Marshal(&gen.Envelope{
			EventId: id, CorrelationId: corr, CausationId: id,
			OccurredAtMs: e.TsMs, Type: payloadType, Payload: payload,
		})
		if err != nil {
			fail(w, r, log, corr, "marshal envelope", err, http.StatusInternalServerError)
			return
		}
		recs = append(recs, Record{
			Partition: partition.PartitionForKey(e.SessionID, parts), Key: e.SessionID,
			Headers: map[string]string{"eventId": id, "correlationId": corr, "causationId": id}, Value: value,
		})
	}
	if err := produce(r.Context(), recs); err != nil {
		fail(w, r, log, corr, "produce", err, http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = fmt.Fprintf(w, "{\"accepted\":%d}\n", len(req.Events))
}

func validate(evs []inEvent, now time.Time) error {
	if len(evs) == 0 || len(evs) > maxEvents {
		return fmt.Errorf("events must be 1..%d", maxEvents)
	}
	lo, hi := now.Add(-maxAge).UnixMilli(), now.Add(maxSkew).UnixMilli()
	for i, e := range evs {
		switch {
		case !idRe.MatchString(e.SessionID):
			return fmt.Errorf("event %d: bad sessionId", i)
		case e.PerformanceID != "" && !idRe.MatchString(e.PerformanceID):
			return fmt.Errorf("event %d: bad performanceId", i)
		case kinds[e.Kind] == 0:
			return fmt.Errorf("event %d: unknown kind", i)
		case e.TsMs <= 0 || e.TsMs < lo || e.TsMs > hi:
			return fmt.Errorf("event %d: tsMs out of range", i)
		}
	}
	return nil
}

// clientIP: first X-Forwarded-For hop, else the RemoteAddr host.
// ponytail: XFF is trusted as-is (spoofable); fine behind a trusted proxy only.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	if h, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return h
	}
	return r.RemoteAddr
}

func fail(w http.ResponseWriter, r *http.Request, log *slog.Logger, corr, what string, err error, code int) {
	log.ErrorContext(logx.WithIDs(r.Context(), corr, ""), "ingest failed", "stage", what, "err", err.Error())
	http.Error(w, http.StatusText(code), code)
}
