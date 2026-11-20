package window

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
)

const wall = int64(1_000_000) // wall clock far enough ahead of every test ts

var seq int64

func ev(id, session string, ts int64) Event {
	seq++
	return Event{Offset: seq, EventID: id, SessionID: session, PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: ts}
}

func starts(cs []Closed) []int64 {
	out := []int64{}
	for _, c := range cs {
		out = append(out, c.StartMs)
	}
	return out
}

func TestAssignsWindowByEventTime(t *testing.T) {
	for _, tc := range []struct{ ts, want int64 }{{10_001, 10_000}, {19_999, 10_000}, {20_000, 20_000}, {0, 0}} {
		e := New(0)
		e.Add(ev("a", "s", tc.ts), wall)
		e.Add(ev("far", "s", tc.ts+100_000), wall) // closes the window under test
		got := e.Drain()
		if len(got) != 1 || got[0].StartMs != tc.want {
			t.Errorf("ts %d: got windows %v, want [%d]", tc.ts, starts(got), tc.want)
		}
	}
}

func TestWindowClosesOnWatermark(t *testing.T) {
	e := New(0)
	e.Add(ev("a", "s", 1_000), wall)
	e.Add(ev("b", "s", 16_000), wall) // watermark 11_000
	if got := starts(e.Drain()); !reflect.DeepEqual(got, []int64{0}) {
		t.Fatalf("drain = %v, want [0]", got)
	}
	if got := e.Drain(); len(got) != 0 {
		t.Fatalf("second drain = %v, want empty", starts(got))
	}
	if e.ClosedBeforeMs() != 10_000 {
		t.Fatalf("closedBefore = %d, want 10000", e.ClosedBeforeMs())
	}
	// window 10_000 is still open: a 14_000 event is accepted
	if late := e.Add(ev("c", "s", 14_000), wall); late {
		t.Fatal("event in open window 10_000 reported late")
	}
}

func TestLateEventDropped(t *testing.T) {
	e := New(0)
	e.Add(ev("a", "s", 1_000), wall)
	e.Add(ev("b", "s", 16_000), wall)
	e.Drain()
	if late := e.Add(ev("late", "s", 2_000), wall); !late {
		t.Fatal("event for closed window 0 not reported late")
	}
	// also late when the window closed by watermark but was not drained yet
	e.Add(ev("c", "s", 40_000), wall) // watermark 35_000 closes 10_000 and 20_000
	if late := e.Add(ev("late2", "s", 25_000), wall); !late {
		t.Fatal("event for watermark-closed window 20_000 not reported late")
	}
	e.Add(ev("far", "s", 200_000), wall)
	for _, c := range e.Drain() {
		if c.StartMs == 0 {
			t.Fatal("window 0 re-emitted after late event")
		}
		for _, r := range c.Rollups {
			if c.StartMs == 20_000 && r.Count != 0 {
				t.Fatalf("late event applied to window 20_000: %+v", r)
			}
		}
	}
}

func TestDuplicateEventIDCountedOnce(t *testing.T) {
	e := New(0)
	e.Add(ev("dup", "s", 1_000), wall)
	if late := e.Add(ev("dup", "s", 1_000), wall); late {
		t.Fatal("duplicate in open window reported late")
	}
	e.Add(ev("far", "s", 100_000), wall)
	got := e.Drain()
	if len(got) != 1 || len(got[0].Rollups) != 1 || got[0].Rollups[0].Count != 1 || got[0].Sessions[0].Total != 1 {
		t.Fatalf("duplicate counted twice: %+v", got)
	}
}

func TestEventsBelowClosedBeforeAreSkipped(t *testing.T) {
	e := New(10_000)
	if late := e.Add(ev("a", "s", 5_000), wall); !late {
		t.Fatal("event below closedBefore not late")
	}
	if late := e.Add(ev("b", "s", 10_000), wall); late {
		t.Fatal("event at closedBefore boundary (window 10_000) reported late")
	}
	if e.ClosedBeforeMs() != 10_000 {
		t.Fatalf("closedBefore = %d", e.ClosedBeforeMs())
	}
}

func TestResumeOffsetIsOldestOpenWindowFirstOffset(t *testing.T) {
	e := New(0)
	if got := e.ResumeOffset(42); got != 42 {
		t.Fatalf("empty engine resume = %d, want 42", got)
	}
	e.Add(Event{Offset: 10, EventID: "a", SessionID: "s", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 1_000}, wall)
	e.Add(Event{Offset: 11, EventID: "b", SessionID: "s", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 12_000}, wall)
	e.Add(Event{Offset: 12, EventID: "c", SessionID: "s", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 2_000}, wall)
	if got := e.ResumeOffset(13); got != 10 {
		t.Fatalf("resume = %d, want 10", got)
	}
	e.Add(Event{Offset: 13, EventID: "d", SessionID: "s", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 16_000}, wall) // closes 0
	e.Drain()
	if got := e.ResumeOffset(14); got != 11 {
		t.Fatalf("resume after drain = %d, want 11", got)
	}
	e.Add(Event{Offset: 14, EventID: "e", SessionID: "s", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 100_000}, wall)
	e.Advance(wall+1_000_000, 1)
	e.Drain()
	if got := e.ResumeOffset(15); got != 15 {
		t.Fatalf("resume with nothing open = %d, want 15", got)
	}
}

func TestFutureTsClamped(t *testing.T) {
	e := New(0)
	e.Add(ev("a", "s", 1_000), 1_000)
	if late := e.Add(ev("future", "s", 1_000+60_001), 1_000); !late {
		t.Fatal("future event not dropped")
	}
	// the dropped future event must not have advanced the watermark: window 0 stays open
	if late := e.Add(ev("b", "s", 2_000), 1_000); late {
		t.Fatal("future event advanced the watermark")
	}
	if late := e.Add(ev("edge", "s", 1_000+60_000), 1_000); late {
		t.Fatal("event at exactly +60s rejected")
	}
}

func TestIdleFlushClosesStaleWindows(t *testing.T) {
	feed := func(e *Engine) {
		e.Add(Event{Offset: 1, EventID: "a", SessionID: "s1", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 1_000}, wall)
		e.Add(Event{Offset: 2, EventID: "b", SessionID: "s2", PerformanceID: "p1", Kind: gen.EventKind_HOLD_ATTEMPT, TsMs: 12_000}, wall)
		e.Add(Event{Offset: 3, EventID: "c", SessionID: "s1", PerformanceID: "p1", Kind: gen.EventKind_HOLD_ATTEMPT, TsMs: 13_500}, wall)
	}
	idle := New(0)
	feed(idle)
	idle.Advance(wall+24_999, 25_000) // not idle long enough
	if got := idle.Drain(); len(got) != 0 {
		t.Fatalf("flushed before idle: %v", starts(got))
	}
	idle.Advance(wall+25_000, 25_000)
	gotIdle := idle.Drain()

	inOrder := New(0)
	feed(inOrder)
	inOrder.Add(Event{Offset: 4, EventID: "z", SessionID: "s9", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 30_000}, wall)
	want := inOrder.Drain()

	if !reflect.DeepEqual(gotIdle, want) {
		t.Fatalf("idle flush\n got %+v\nwant %+v", gotIdle, want)
	}
	if idle.ClosedBeforeMs() != 20_000 || idle.ResumeOffset(4) != 4 {
		t.Fatalf("after idle flush closedBefore=%d resume=%d", idle.ClosedBeforeMs(), idle.ResumeOffset(4))
	}
	if late := idle.Add(Event{Offset: 4, EventID: "d", SessionID: "s1", PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, TsMs: 15_000}, wall+25_000); !late {
		t.Fatal("event for idle-flushed window accepted")
	}
	// no open windows: Advance is a no-op
	idle.Advance(wall+10_000_000, 1)
	if got := idle.Drain(); len(got) != 0 {
		t.Fatalf("advance with nothing open produced %v", starts(got))
	}
}

func TestReplayDeterminism(t *testing.T) {
	var evs []Event
	kinds := []gen.EventKind{gen.EventKind_VIEW_SEATMAP, gen.EventKind_HOLD_ATTEMPT, gen.EventKind_QUEUE_JOIN, gen.EventKind_PAGE_VIEW}
	for i := 0; i < 400; i++ {
		ts := int64(i*137) + int64((i*7919)%9_000) // out of order within a few seconds
		evs = append(evs, Event{
			Offset: int64(i), EventID: fmt.Sprintf("e%d", i%390), // some duplicates
			SessionID: fmt.Sprintf("s%d", (i*31)%17), PerformanceID: fmt.Sprintf("p%d", i%3),
			Kind: kinds[i%4], TsMs: ts,
		})
	}
	run := func() ([]Closed, []bool) {
		e := New(0)
		var lates []bool
		var out []Closed
		for i, x := range evs {
			lates = append(lates, e.Add(x, wall))
			if i%50 == 0 {
				out = append(out, e.Drain()...)
			}
		}
		e.Advance(wall+1_000_000, 1)
		return append(out, e.Drain()...), lates
	}
	a, la := run()
	b, lb := run()
	if !reflect.DeepEqual(a, b) || !reflect.DeepEqual(la, lb) {
		t.Fatal("replay of the same events produced different output")
	}
	for i := 1; i < len(a); i++ {
		if a[i].StartMs <= a[i-1].StartMs {
			t.Fatalf("windows not ascending: %v", starts(a))
		}
	}
	for _, c := range a {
		for i := 1; i < len(c.Sessions); i++ {
			if c.Sessions[i].SessionID <= c.Sessions[i-1].SessionID {
				t.Fatal("sessions not sorted by id")
			}
		}
		for i := 1; i < len(c.Rollups); i++ {
			p, q := c.Rollups[i-1], c.Rollups[i]
			if p.PerformanceID > q.PerformanceID || (p.PerformanceID == q.PerformanceID && p.Kind >= q.Kind) {
				t.Fatal("rollups not sorted by (performance, kind)")
			}
		}
	}
}

func TestSessionStats(t *testing.T) {
	e := New(0)
	// arrival-order ts 1000, 3000, 2000, 6000 -> gaps 2000, -1000, 4000; mean 5000/3, population variance
	for i, x := range []struct {
		ts   int64
		kind gen.EventKind
	}{{1_000, gen.EventKind_VIEW_SEATMAP}, {3_000, gen.EventKind_HOLD_ATTEMPT}, {2_000, gen.EventKind_HOLD_ATTEMPT}, {6_000, gen.EventKind_PAGE_VIEW}} {
		e.Add(Event{Offset: int64(i), EventID: fmt.Sprint(i), SessionID: "s", PerformanceID: "p1", Kind: x.kind, TsMs: x.ts}, wall)
	}
	e.Add(Event{Offset: 9, EventID: "other", SessionID: "t", PerformanceID: "p1", Kind: gen.EventKind_HOLD_ATTEMPT, TsMs: 50_000}, wall)
	got := e.Drain()
	if len(got) != 1 {
		t.Fatalf("drain = %v", starts(got))
	}
	s := got[0].Sessions[0]
	mean := 5000.0 / 3
	wantVar := ((2000-mean)*(2000-mean) + (-1000-mean)*(-1000-mean) + (4000-mean)*(4000-mean)) / 3
	if s.Total != 4 || s.Holds != 2 || s.Views != 1 || s.FirstTs != 1_000 || s.LastTs != 6_000 || abs(s.InterEventVarianceMs2-wantVar) > 1e-6 {
		t.Fatalf("stats = %+v, want variance %f", s, wantVar)
	}
	want := []RollupRow{
		{PerformanceID: "p1", Kind: gen.EventKind_VIEW_SEATMAP, Count: 1, DistinctSessions: 1},
		{PerformanceID: "p1", Kind: gen.EventKind_HOLD_ATTEMPT, Count: 2, DistinctSessions: 1},
		{PerformanceID: "p1", Kind: gen.EventKind_PAGE_VIEW, Count: 1, DistinctSessions: 1},
	}
	if !reflect.DeepEqual(got[0].Rollups, want) {
		t.Fatalf("rollups = %+v", got[0].Rollups)
	}
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

// The runner checkpoints (ResumeOffset(next), ClosedBeforeMs) right after a Drain and restarts with
// New(closedBefore) + replay from the resume offset. The union of drained windows must equal one
// uninterrupted run: no window lost, none emitted twice, none changed.
func TestRestartFromCheckpointEqualsUninterruptedRun(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	kinds := []gen.EventKind{gen.EventKind_VIEW_SEATMAP, gen.EventKind_HOLD_ATTEMPT, gen.EventKind_QUEUE_JOIN, gen.EventKind_PAGE_VIEW}
	const n = 2000
	evs := make([]Event, n)
	for i := range evs {
		id := fmt.Sprintf("e%d", i)
		if i > 20 && rng.Intn(20) == 0 {
			id = fmt.Sprintf("e%d", i-1-rng.Intn(20)) // duplicate of a recent event
		}
		evs[i] = Event{
			Offset: int64(i), EventID: id, SessionID: fmt.Sprintf("s%d", rng.Intn(10)),
			PerformanceID: fmt.Sprintf("p%d", rng.Intn(3)), Kind: kinds[rng.Intn(4)],
			TsMs: int64(i*150) + rng.Int63n(12_000), // out of order; some beyond the lateness bound (late-dropped)
		}
	}
	feed := func(e *Engine, from, to int) []Closed {
		var out []Closed
		for i := from; i < to; i++ {
			e.Add(evs[i], wall)
			if i%37 == 0 {
				out = append(out, e.Drain()...)
			}
		}
		return append(out, e.Drain()...)
	}
	finish := func(e *Engine) []Closed {
		e.Advance(wall+1_000_000, 1)
		return e.Drain()
	}

	ref := New(0)
	want := append(feed(ref, 0, n), finish(ref)...)
	if len(want) < 25 {
		t.Fatalf("stream too small to be meaningful: %d windows", len(want))
	}

	for _, cut := range []int{1, 100, 777, 1000, 1500, n - 1} {
		first := New(0)
		got := feed(first, 0, cut)
		resume, cb := first.ResumeOffset(int64(cut)), first.ClosedBeforeMs()
		if resume > int64(cut) {
			t.Fatalf("cut %d: resume %d beyond next offset", cut, resume)
		}
		second := New(cb)
		got = append(got, feed(second, int(resume), n)...)
		got = append(got, finish(second)...)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("cut %d (resume %d, closedBefore %d): restarted run differs\n got %v\nwant %v", cut, resume, cb, starts(got), starts(want))
		}
	}
}
