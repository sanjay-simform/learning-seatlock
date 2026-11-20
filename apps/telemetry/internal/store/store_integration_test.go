package store

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/window"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("POSTGRES_URL")
	if url == "" {
		t.Fatal("POSTGRES_URL is required (./x up infra)")
	}
	schema := fmt.Sprintf("t_%d", time.Now().UnixNano())
	ctx := context.Background()
	s, err := Open(ctx, url, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Close()
		p, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Error(err)
			return
		}
		defer p.Close()
		if _, err := p.Exec(ctx, "DROP SCHEMA "+pgIdent(schema)+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return s
}

func closed(start int64, perf string, count int64, sessions ...string) window.Closed {
	c := window.Closed{StartMs: start}
	c.Rollups = []window.RollupRow{{PerformanceID: perf, Kind: seatlockv1.EventKind(1), Count: count, DistinctSessions: int64(len(sessions))}}
	for _, id := range sessions {
		c.Sessions = append(c.Sessions, window.SessionStats{SessionID: id, Total: count, Holds: count, FirstTs: start, LastTs: start + 100})
	}
	return c
}

func TestFlushIsIdempotent(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	c := []window.Closed{closed(10_000, "p1", 5, "s1")}
	for i := 0; i < 2; i++ {
		if err := s.Flush(ctx, 0, c, 42, 20_000); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.Rollups(ctx, "p1", 0, 100_000)
	if err != nil || len(rows) != 1 || rows[0].Count != 5 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
	off, cb, found, err := s.Progress(ctx, 0)
	if err != nil || !found || off != 42 || cb != 20_000 {
		t.Fatalf("progress %d %d %v %v", off, cb, found, err)
	}
	if _, _, _, found, _ := s.BotScore(ctx, "s1"); !found {
		t.Fatal("s1 not stored")
	}
}

func TestFlushIsAtomic(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	// Server-side failure on the LAST statement (progress upsert), after rollups and scores were written.
	if _, err := s.pool.Exec(ctx, "ALTER TABLE telemetry_progress ADD CONSTRAINT lim CHECK (resume_offset < 1000)"); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(ctx, 0, []window.Closed{closed(10_000, "p1", 5, "s1")}, 5000, 1); err == nil {
		t.Fatal("expected check violation")
	}
	rows, err := s.Rollups(ctx, "p1", 0, 100_000)
	if err != nil || len(rows) != 0 {
		t.Fatalf("rollups leaked: %+v %v", rows, err)
	}
	if _, _, _, found, _ := s.BotScore(ctx, "s1"); found {
		t.Fatal("bot score leaked")
	}
}

func TestOpenTwiceSameSchema(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	s2, err := Open(ctx, os.Getenv("POSTGRES_URL"), s.schema)
	if err != nil {
		t.Fatal(err)
	}
	s2.Close()
}

func TestFlushEmptyPersistsProgress(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	if err := s.Flush(ctx, 2, nil, 77, 5_000); err != nil {
		t.Fatal(err)
	}
	off, cb, found, err := s.Progress(ctx, 2)
	if err != nil || !found || off != 77 || cb != 5_000 {
		t.Fatalf("progress %d %d %v %v", off, cb, found, err)
	}
}

func TestOpenRejectsBadSchema(t *testing.T) {
	long := "a" + strings.Repeat("b", 63) // 64 chars
	for _, name := range []string{long, "Bad", "a-b", ""} {
		if _, err := Open(context.Background(), os.Getenv("POSTGRES_URL"), name); err == nil {
			t.Fatalf("schema %q accepted", name)
		}
	}
}

func TestBotScoreReturnsLatestWindow(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	if err := s.Flush(ctx, 0, []window.Closed{closed(10_000, "p1", 1, "s1"), closed(30_000, "p1", 1, "s1")}, 1, 40_000); err != nil {
		t.Fatal(err)
	}
	_, _, ws, found, err := s.BotScore(ctx, "s1")
	if err != nil || !found || ws != 30_000 {
		t.Fatalf("ws=%d found=%v err=%v", ws, found, err)
	}
	if _, _, _, found, _ := s.BotScore(ctx, "nope"); found {
		t.Fatal("unexpected found")
	}
}

func TestRollupsRangeFilter(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	cs := []window.Closed{closed(10_000, "p1", 1, "a"), closed(20_000, "p1", 2, "a"), closed(30_000, "p1", 3, "a"), closed(20_000, "p2", 9, "a")}
	if err := s.Flush(ctx, 0, cs, 1, 40_000); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Rollups(ctx, "p1", 20_000, 30_000)
	if err != nil || len(rows) != 1 || rows[0].Count != 2 || rows[0].WindowStartMs != 20_000 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}

// Sessions are keyed (and partitioned) by sessionId, so each partition's distinct sessions are disjoint:
// two partitions' rows for the same window/performance/kind must sum, not overwrite each other.
func TestRollupsSumAcrossPartitions(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	if err := s.Flush(ctx, 0, []window.Closed{closed(10_000, "p1", 3, "a")}, 1, 20_000); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(ctx, 1, []window.Closed{closed(10_000, "p1", 4, "b", "c")}, 1, 20_000); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Rollups(ctx, "p1", 0, 100_000)
	if err != nil || len(rows) != 1 || rows[0].Count != 7 || rows[0].DistinctSessions != 3 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}
