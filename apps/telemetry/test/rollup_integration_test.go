// Live integration tests for the rollup runner: run-scoped topic + Postgres schema, in-process runner and producer.
// Needs Compose infra (Kafka + Postgres); endpoints from internal/testenv (env overrides the dev defaults).
package test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/ingest"
	"github.com/seatlock/telemetry/internal/partition"
	"github.com/seatlock/telemetry/internal/rollup"
	"github.com/seatlock/telemetry/internal/store"
	"github.com/seatlock/telemetry/internal/testenv"
)

const (
	parts    = 3
	base     = int64(1_700_000_000_000) // a window boundary in the past (no wall-clock dependence)
	win      = int64(10_000)
	idle     = 2 * time.Second
	neverIdl = time.Hour
	waitFor  = 30 * time.Second
)

func runID() string { return strings.ReplaceAll(uuid.NewString(), "-", "")[:16] }

// newTopic creates a run-scoped 3-partition topic and returns a client for it (deleted on cleanup).
func newTopic(t *testing.T) (*kgo.Client, string) {
	t.Helper()
	cl, err := ingest.NewClient(strings.Split(testenv.KafkaBrokers(), ","))
	if err != nil {
		t.Fatal(err)
	}
	topic := "seatlock.telemetry.test." + runID()
	ctx := context.Background()
	ectx, cancel := context.WithTimeout(ctx, waitFor) // unreachable Kafka fails here, loudly, instead of hanging
	defer cancel()
	if err := ingest.EnsureTopic(ectx, cl, topic); err != nil {
		t.Fatalf("ensure topic (is Kafka up at %s?): %v", testenv.KafkaBrokers(), err)
	}
	t.Cleanup(func() {
		if _, err := kadm.NewClient(cl).DeleteTopics(ctx, topic); err != nil {
			t.Errorf("delete topic: %v", err)
		}
		cl.Close()
	})
	return cl, topic
}

// newStore opens a fresh run-scoped schema (dropped on cleanup).
func newStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	url, schema := testenv.PostgresURL(), "t_"+runID()
	ctx := context.Background()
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
	return st, schema
}

type tev struct {
	id, session, perf string
	kind              gen.EventKind
	ts                int64
}

func record(t *testing.T, e tev) ingest.Record {
	t.Helper()
	payload, err := proto.Marshal(&gen.TelemetryEvent{SessionId: e.session, PerformanceId: e.perf, Kind: e.kind, TsMs: e.ts})
	if err != nil {
		t.Fatal(err)
	}
	if e.id == "" {
		e.id = uuid.Must(uuid.NewV7()).String()
	}
	value, err := proto.Marshal(&gen.Envelope{EventId: e.id, CorrelationId: e.id, CausationId: e.id, OccurredAtMs: e.ts, Type: "seatlock.v1.TelemetryEvent", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	return ingest.Record{Partition: partition.PartitionForKey(e.session, parts), Key: e.session, Value: value,
		Headers: map[string]string{"eventId": e.id, "correlationId": e.id, "causationId": e.id}}
}

func produce(t *testing.T, cl *kgo.Client, topic string, recs []ingest.Record) {
	t.Helper()
	if err := ingest.NewProduceFn(cl, topic)(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
}

func produceEvents(t *testing.T, cl *kgo.Client, topic string, evs []tev) {
	t.Helper()
	recs := make([]ingest.Record, len(evs))
	for i, e := range evs {
		recs[i] = record(t, e)
	}
	produce(t, cl, topic, recs)
}

// start runs the runner in the background; stop cancels it and returns Run's result.
func start(t *testing.T, cl *kgo.Client, st *store.Store, topic string, idleAfter time.Duration) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rollup.Run(ctx, cl, st, topic, parts, idleAfter, slog.Default()) }()
	stopped := false
	stop = func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(waitFor):
			return errors.New("runner did not stop")
		}
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("runner: %v", err)
		}
	})
	return stop
}

// knownStream: 3 sessions (one per partition) on p1 across 4 windows, time-ordered, plus one late event for window 0 at the end.
// Per window: human-a VIEW +1000, VIEW +4000, HOLD +7500; human-c PAGE +2000, VIEW +6000 (+QUEUE +3000 in window 2);
// bot-x 250 HOLDs every 40ms (25/s, no views, zero variance).
func knownStream() []tev {
	var evs []tev
	for w := int64(0); w < 4; w++ {
		s := base + w*win
		at := map[int64][]tev{
			1000: {{session: "human-a", kind: gen.EventKind_VIEW_SEATMAP}},
			2000: {{session: "human-c", kind: gen.EventKind_PAGE_VIEW}},
			4000: {{session: "human-a", kind: gen.EventKind_VIEW_SEATMAP}},
			6000: {{session: "human-c", kind: gen.EventKind_VIEW_SEATMAP}},
			7500: {{session: "human-a", kind: gen.EventKind_HOLD_ATTEMPT}},
		}
		if w == 2 {
			at[3000] = append(at[3000], tev{session: "human-c", kind: gen.EventKind_QUEUE_JOIN})
		}
		for off := int64(0); off < win; off += 40 {
			at[off] = append(at[off], tev{session: "bot-x", kind: gen.EventKind_HOLD_ATTEMPT})
		}
		for off := int64(0); off < win; off += 20 { // emit in ts order
			for _, e := range at[off] {
				e.perf, e.ts = "p1", s+off
				evs = append(evs, e)
			}
		}
	}
	return append(evs, tev{session: "human-a", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: base + 500}) // late: dropped
}

func expectedRollups() []store.RollupRow {
	var out []store.RollupRow
	for w := int64(0); w < 4; w++ {
		s := base + w*win
		out = append(out,
			store.RollupRow{WindowStartMs: s, PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, Count: 3, DistinctSessions: 2},
			store.RollupRow{WindowStartMs: s, PerformanceID: "p1", Kind: gen.EventKind_HOLD_ATTEMPT, Count: 251, DistinctSessions: 2})
		if w == 2 {
			out = append(out, store.RollupRow{WindowStartMs: s, PerformanceID: "p1", Kind: gen.EventKind_QUEUE_JOIN, Count: 1, DistinctSessions: 1})
		}
		out = append(out, store.RollupRow{WindowStartMs: s, PerformanceID: "p1", Kind: gen.EventKind_PAGE_VIEW, Count: 1, DistinctSessions: 1})
	}
	return out
}

func eventually(t *testing.T, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for {
		ok, state := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; last state:\n%s", what, state)
		}
		time.Sleep(50 * time.Millisecond) // poll interval, not a wait for an effect
	}
}

func rollupsEqual(st *store.Store, from, to int64, want []store.RollupRow) func() (bool, string) {
	return func() (bool, string) {
		got, err := st.Rollups(context.Background(), "p1", from, to)
		if err != nil {
			return false, err.Error()
		}
		return reflect.DeepEqual(got, want), fmt.Sprintf("%+v", got)
	}
}

// dump returns every row of the schema's tables, ordered, as text (raw per-partition rows and progress).
func dump(t *testing.T, schema string) string {
	t.Helper()
	ctx := context.Background()
	p, err := pgxpool.New(ctx, testenv.PostgresURL())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var b strings.Builder
	for _, q := range []string{
		`SELECT partition, window_start_ms, performance_id, kind, count, distinct_sessions FROM "%s".telemetry_rollups ORDER BY 1,2,3,4`,
		`SELECT session_id, window_start_ms, score, reasons FROM "%s".telemetry_bot_scores ORDER BY 1,2`,
		`SELECT partition, resume_offset, closed_before_ms FROM "%s".telemetry_progress ORDER BY 1`,
	} {
		rows, err := p.Query(ctx, fmt.Sprintf(q, schema))
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			vals, err := rows.Values()
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintln(&b, vals...)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		b.WriteString("--\n")
	}
	return b.String()
}

// runToCompletion runs the whole known stream (preloaded) into st and waits for every window.
func runToCompletion(t *testing.T, cl *kgo.Client, st *store.Store, topic string) {
	t.Helper()
	stop := start(t, cl, st, topic, idle)
	eventually(t, "all 4 windows", rollupsEqual(st, 0, base*2, expectedRollups()))
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

func TestRollupsMatchKnownStream(t *testing.T) {
	// the sessions must span every partition, so VIEW/HOLD rows sum two partitions' flushes
	if got := []int32{partition.PartitionForKey("human-a", parts), partition.PartitionForKey("human-c", parts), partition.PartitionForKey("bot-x", parts)}; !reflect.DeepEqual(got, []int32{0, 1, 2}) {
		t.Fatalf("session partitions = %v, want [0 1 2]", got)
	}
	cl, topic := newTopic(t)
	st, _ := newStore(t)
	produceEvents(t, cl, topic, knownStream())
	runToCompletion(t, cl, st, topic)

	ctx := context.Background()
	for _, tc := range []struct {
		session string
		check   func(int32) bool
	}{{"bot-x", func(s int32) bool { return s > 80 }}, {"human-a", func(s int32) bool { return s == 0 }}, {"human-c", func(s int32) bool { return s == 0 }}} {
		score, reasons, ws, found, err := st.BotScore(ctx, tc.session)
		if err != nil || !found || !tc.check(score) || ws != base+3*win {
			t.Errorf("%s: score=%d reasons=%v ws=%d found=%v err=%v", tc.session, score, reasons, ws, found, err)
		}
	}
}

func TestRestartMidStreamNoDoubleCountNoPartialOverwrite(t *testing.T) {
	cl, topic := newTopic(t)
	st, schema := newStore(t)
	all := knownStream()
	cut := 0 // phase 1 = everything before window 1 + 8000: closes window 0 on every partition, leaves window 1 open
	for cut < len(all) && all[cut].ts < base+win+8000 {
		cut++
	}
	produceEvents(t, cl, topic, all[:cut])

	stop := start(t, cl, st, topic, neverIdl)
	eventually(t, "window 0 flushed", rollupsEqual(st, base, base+win, expectedRollups()[:3]))
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	// precondition: window 1 is open (unflushed) at the kill, every partition's checkpoint is window 0's end
	if got, _ := st.Rollups(context.Background(), "p1", base+win, base*2); len(got) != 0 {
		t.Fatalf("window 1 flushed before the restart: %+v", got)
	}
	for p := int32(0); p < parts; p++ {
		if _, cb, found, err := st.Progress(context.Background(), p); err != nil || (found && cb != base+win) {
			t.Fatalf("partition %d progress closedBefore=%d found=%v err=%v", p, cb, found, err)
		}
	}
	window0 := dump(t, schema)

	produceEvents(t, cl, topic, all[cut:])
	runToCompletion(t, cl, st, topic)
	restarted := dump(t, schema)
	for _, line := range strings.Split(strings.Split(window0, "--")[0], "\n") {
		if !strings.Contains(restarted, line) {
			t.Fatalf("window 0 row %q changed after restart:\nbefore\n%s\nafter\n%s", line, window0, restarted)
		}
	}

	fresh, freshSchema := newStore(t) // uninterrupted run over the same log
	runToCompletion(t, cl, fresh, topic)
	if got := dump(t, freshSchema); got != restarted {
		t.Fatalf("restarted run differs from uninterrupted run:\nrestarted\n%s\nuninterrupted\n%s", restarted, got)
	}
}

func TestRebuildFromLogIsIdentical(t *testing.T) {
	cl, topic := newTopic(t)
	st, schema := newStore(t)
	produceEvents(t, cl, topic, knownStream())
	runToCompletion(t, cl, st, topic)
	before := dump(t, schema)

	rebuilt, rebuiltSchema := newStore(t) // fresh schema = dropped tables; replay from zero
	runToCompletion(t, cl, rebuilt, topic)
	if got := dump(t, rebuiltSchema); got != before {
		t.Fatalf("rebuild differs:\nbefore\n%s\nrebuilt\n%s", before, got)
	}
}

func TestResumeBelowLogStartFailsLoudly(t *testing.T) {
	cl, topic := newTopic(t)
	st, _ := newStore(t)
	ctx := context.Background()
	var recs []ingest.Record
	for i := 0; i < 10; i++ {
		r := record(t, tev{session: "s", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: base + int64(i)})
		r.Partition = 0
		recs = append(recs, r)
	}
	produce(t, cl, topic, recs)
	var del kadm.Offsets
	del.Add(kadm.Offset{Topic: topic, Partition: 0, At: 5})
	resp, err := kadm.NewClient(cl).DeleteRecords(ctx, del)
	if err != nil || resp.Error() != nil {
		t.Fatalf("delete records: %v %v", err, resp.Error())
	}

	for _, tc := range []struct {
		resume int64
		want   string
	}{{2, "resume offset 2 < log-start offset 5"}, {11, "resume offset 11 > end offset 10"}} {
		if err := st.Flush(ctx, 0, nil, tc.resume, 0); err != nil {
			t.Fatal(err)
		}
		runCtx, cancel := context.WithTimeout(ctx, waitFor)
		err := rollup.Run(runCtx, cl, st, topic, parts, idle, slog.Default())
		cancel()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("resume %d: err = %v, want %q", tc.resume, err, tc.want)
		}
	}
}

func TestDuplicateRecordCountedOnce(t *testing.T) {
	cl, topic := newTopic(t)
	st, _ := newStore(t)
	r := record(t, tev{session: "dup", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: base + 1000})
	produce(t, cl, topic, []ingest.Record{r, r}) // same envelope event_id twice
	start(t, cl, st, topic, idle)
	want := []store.RollupRow{{WindowStartMs: base, PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, Count: 1, DistinctSessions: 1}}
	eventually(t, "window flushed once", rollupsEqual(st, 0, base*2, want))
}

func TestIdleFlush(t *testing.T) {
	cl, topic := newTopic(t)
	st, _ := newStore(t)
	start(t, cl, st, topic, idle)
	now := time.Now().UnixMilli()
	ws := now - now%win
	produceEvents(t, cl, topic, []tev{
		{session: "a", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: now},
		{session: "b", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: now},
	})
	sent := time.Now()
	// one burst, then silence: nothing can close the window except the idle flush
	eventually(t, "idle flush", rollupsEqual(st, ws, ws+win, []store.RollupRow{{WindowStartMs: ws, PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, Count: 2, DistinctSessions: 2}}))
	if took := time.Since(sent); took > idle+3*time.Second {
		t.Fatalf("idle flush took %v (idleAfter %v)", took, idle)
	}
}

// Records that never open a window (late-dropped, unknown envelope type) must still advance the checkpoint, or a
// stale resume offset falls below the log start after retention and bricks the restart although nothing was lost.
func TestCheckpointAdvancesPastLateAndUnknownRecords(t *testing.T) {
	cl, topic := newTopic(t)
	st, _ := newStore(t)
	const p = 0 // human-a's partition
	if got := partition.PartitionForKey("human-a", parts); got != p {
		t.Fatalf("human-a on partition %d, want %d", got, p)
	}
	produceEvents(t, cl, topic, []tev{{session: "human-a", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: base + 1000}})
	start(t, cl, st, topic, idle)
	progress := func(want int64) func() (bool, string) {
		return func() (bool, string) {
			resume, _, found, err := st.Progress(context.Background(), p)
			return err == nil && found && resume == want, fmt.Sprintf("resume=%d found=%v err=%v", resume, found, err)
		}
	}
	eventually(t, "idle flush checkpoint at offset 1", progress(1))

	unknown := record(t, tev{session: "human-a", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: base + 2000})
	var env gen.Envelope
	if err := proto.Unmarshal(unknown.Value, &env); err != nil {
		t.Fatal(err)
	}
	env.Type = "seatlock.v1.SomethingNewer"
	v, err := proto.Marshal(&env)
	if err != nil {
		t.Fatal(err)
	}
	unknown.Value = v
	late := func(ts int64) ingest.Record { // window 0 is closed: late-dropped
		return record(t, tev{session: "human-a", perf: "p1", kind: gen.EventKind_VIEW_SEATMAP, ts: ts})
	}
	produce(t, cl, topic, []ingest.Record{late(base + 2000), unknown, late(base + 3000)})
	eventually(t, "checkpoint at end offset 4", progress(4))
	if got, _ := st.Rollups(context.Background(), "p1", 0, base*2); len(got) != 1 || got[0].Count != 1 {
		t.Fatalf("late records changed the rollups: %+v", got)
	}
}
