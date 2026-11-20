package grpcapi

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/store"
	"github.com/seatlock/telemetry/internal/window"
)

// start opens a run-scoped schema, seeds two windows, and serves the API over bufconn.
func start(t *testing.T) gen.TelemetryQueryClient {
	t.Helper()
	url := os.Getenv("POSTGRES_URL")
	if url == "" {
		t.Fatal("POSTGRES_URL is required (./x up infra)")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("t_%d", time.Now().UnixNano())
	st, err := store.Open(ctx, url, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		st.Close()
		p, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Error(err)
			return
		}
		defer p.Close()
		if _, err := p.Exec(ctx, `DROP SCHEMA "`+schema+`" CASCADE`); err != nil {
			t.Error(err)
		}
	})
	mk := func(start int64, count int64, sessions ...string) window.Closed {
		c := window.Closed{StartMs: start, Rollups: []window.RollupRow{
			{PerformanceID: "perf1", Kind: gen.EventKind_HOLD_ATTEMPT, Count: count, DistinctSessions: int64(len(sessions))}}}
		for _, id := range sessions {
			c.Sessions = append(c.Sessions, window.SessionStats{SessionID: id, Total: count, Holds: count, FirstTs: start, LastTs: start + 100})
		}
		return c
	}
	if err := st.Flush(ctx, 0, []window.Closed{mk(10_000, 5, "s1"), mk(20_000, 7, "s1", "s2")}, 1, 30_000); err != nil {
		t.Fatal(err)
	}

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	gen.RegisterTelemetryQueryServer(gs, New(st, slog.Default()))
	go func() { _ = gs.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(); gs.Stop() })
	return gen.NewTelemetryQueryClient(conn)
}

func wantCode(t *testing.T, err error, c codes.Code) {
	t.Helper()
	if status.Code(err) != c {
		t.Fatalf("code = %v (%v), want %v", status.Code(err), err, c)
	}
}

func TestGetBotScore(t *testing.T) {
	c := start(t)
	ctx := context.Background()

	r, err := c.GetBotScore(ctx, &gen.GetBotScoreRequest{SessionId: "s2"})
	if err != nil || !r.Found || r.WindowStartMs != 20_000 {
		t.Fatalf("known: %v %v", r, err)
	}
	r, err = c.GetBotScore(ctx, &gen.GetBotScoreRequest{SessionId: "s1"})
	if err != nil || !r.Found || r.WindowStartMs != 20_000 { // latest window wins
		t.Fatalf("latest: %v %v", r, err)
	}
	r, err = c.GetBotScore(ctx, &gen.GetBotScoreRequest{SessionId: "nobody"})
	if err != nil || r.Found {
		t.Fatalf("unknown: %v %v", r, err)
	}
	for _, bad := range []string{"", strings.Repeat("a", 65), "bad id!", "a/b"} {
		_, err = c.GetBotScore(ctx, &gen.GetBotScoreRequest{SessionId: bad})
		wantCode(t, err, codes.InvalidArgument)
	}
}

func TestGetRollups(t *testing.T) {
	c := start(t)
	ctx := context.Background()

	r, err := c.GetRollups(ctx, &gen.GetRollupsRequest{PerformanceId: "perf1", FromMs: 0, ToMs: 30_000})
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		W, N, D int64
		K       gen.EventKind
	}
	var got []row
	for _, x := range r.Rollups {
		got = append(got, row{x.WindowStartMs, x.Count, x.DistinctSessions, x.Kind})
	}
	want := []row{{10_000, 5, 1, gen.EventKind_HOLD_ATTEMPT}, {20_000, 7, 2, gen.EventKind_HOLD_ATTEMPT}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}

	// half-open range: to_ms excludes the window starting at to_ms
	r, err = c.GetRollups(ctx, &gen.GetRollupsRequest{PerformanceId: "perf1", FromMs: 10_000, ToMs: 20_000})
	if err != nil || len(r.Rollups) != 1 || r.Rollups[0].WindowStartMs != 10_000 {
		t.Fatalf("half-open: %v %v", r, err)
	}
	r, err = c.GetRollups(ctx, &gen.GetRollupsRequest{PerformanceId: "other", FromMs: 0, ToMs: 30_000})
	if err != nil || len(r.Rollups) != 0 {
		t.Fatalf("other perf: %v %v", r, err)
	}

	const day = 24 * 60 * 60 * 1000
	for name, req := range map[string]*gen.GetRollupsRequest{
		"empty perf":              {PerformanceId: "", FromMs: 0, ToMs: 1000},
		"to==from":                {PerformanceId: "perf1", FromMs: 5, ToMs: 5},
		"to<from":                 {PerformanceId: "perf1", FromMs: 10, ToMs: 5},
		">24h":                    {PerformanceId: "perf1", FromMs: 0, ToMs: day + 1},
		"overflow wraps negative": {PerformanceId: "perf1", FromMs: -9e18, ToMs: 9e18},
		"negative from":           {PerformanceId: "perf1", FromMs: -1, ToMs: 5},
		"to=MaxInt64":             {PerformanceId: "perf1", FromMs: 0, ToMs: math.MaxInt64},
		"from near MaxInt64":      {PerformanceId: "perf1", FromMs: math.MaxInt64 - 10, ToMs: math.MaxInt64},
	} {
		_, err := c.GetRollups(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: code %v", name, status.Code(err))
		}
	}
	if _, err := c.GetRollups(ctx, &gen.GetRollupsRequest{PerformanceId: "perf1", FromMs: 0, ToMs: day}); err != nil {
		t.Fatalf("exactly 24h must pass: %v", err)
	}
}
