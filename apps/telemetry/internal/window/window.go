// Package window folds one Kafka partition's telemetry events into 10s tumbling event-time windows.
// Pure: no I/O, no clock reads (wall time is passed in). Replaying the same events yields the same output.
package window

import (
	"cmp"
	"math"
	"slices"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
)

const (
	WindowMs    = 10_000 // tumbling window size
	LatenessMs  = 5_000  // watermark = max ts seen - LatenessMs
	MaxFutureMs = 60_000 // events with ts beyond nowWall + this are dropped (defence in depth; ingest rejects them too)
	noWatermark = math.MinInt64
)

type Event struct {
	Offset                            int64
	EventID, SessionID, PerformanceID string
	Kind                              gen.EventKind
	TsMs                              int64
}

type Closed struct {
	StartMs  int64
	Rollups  []RollupRow    // sorted by (PerformanceID, Kind)
	Sessions []SessionStats // sorted by SessionID
}

type RollupRow struct {
	PerformanceID           string
	Kind                    gen.EventKind
	Count, DistinctSessions int64
}

// SessionStats is one session's activity in one window. FirstTs/LastTs are the min/max event ts.
// InterEventVarianceMs2 is the population variance of the gaps between consecutive events in ARRIVAL
// (offset) order within the window, so an out-of-order pair yields a negative gap. Arrival order is
// the partition order, identical on replay, so the value is deterministic.
type SessionStats struct {
	SessionID             string
	Total, Holds, Views   int64
	FirstTs, LastTs       int64
	InterEventVarianceMs2 float64
}

type rollupKey struct {
	performanceID string
	kind          gen.EventKind
}

type rollup struct {
	count    int64
	sessions map[string]struct{}
}

type session struct {
	stats    SessionStats
	prevTs   int64   // ts of the previous event in arrival order
	gaps     int64   // Welford n
	mean, m2 float64 // Welford running mean / sum of squared deviations
}

type win struct {
	firstOffset int64
	eventIDs    map[string]struct{} // dedupe within this open window only
	rollups     map[rollupKey]*rollup
	sessions    map[string]*session
}

// Engine holds one partition's open windows. Not goroutine-safe: the runner owns one Engine per partition.
type Engine struct {
	watermark         int64
	closedBeforeMs    int64
	lastArrivalWallMs int64
	windows           map[int64]*win
}

// New starts an engine whose windows ending at or before closedBeforeMs are already flushed (from the checkpoint).
func New(closedBeforeMs int64) *Engine {
	return &Engine{watermark: noWatermark, closedBeforeMs: closedBeforeMs, windows: map[int64]*win{}}
}

func windowStart(ts int64) int64 {
	s := ts - ts%WindowMs
	if ts < 0 && ts%WindowMs != 0 {
		s -= WindowMs
	}
	return s
}

// Add applies ev and returns false, or drops it and returns true: when its ts is beyond nowWallMs+MaxFutureMs
// (never touches the watermark) or its window is already closed (end <= watermark or <= closedBeforeMs).
// A duplicate EventID within an open window is accepted (false) but not counted again.
func (e *Engine) Add(ev Event, nowWallMs int64) (late bool) {
	if ev.TsMs > nowWallMs+MaxFutureMs {
		return true
	}
	start := windowStart(ev.TsMs)
	end := start + WindowMs
	if end <= e.watermark || end <= e.closedBeforeMs {
		return true
	}
	e.lastArrivalWallMs = nowWallMs
	e.watermark = max(e.watermark, ev.TsMs-LatenessMs)

	w := e.windows[start]
	if w == nil {
		w = &win{firstOffset: ev.Offset, eventIDs: map[string]struct{}{}, rollups: map[rollupKey]*rollup{}, sessions: map[string]*session{}}
		e.windows[start] = w
	}
	if _, dup := w.eventIDs[ev.EventID]; dup {
		return false
	}
	w.eventIDs[ev.EventID] = struct{}{}
	w.firstOffset = min(w.firstOffset, ev.Offset)

	k := rollupKey{ev.PerformanceID, ev.Kind}
	r := w.rollups[k]
	if r == nil {
		r = &rollup{sessions: map[string]struct{}{}}
		w.rollups[k] = r
	}
	r.count++
	r.sessions[ev.SessionID] = struct{}{}

	s := w.sessions[ev.SessionID]
	if s == nil {
		s = &session{stats: SessionStats{SessionID: ev.SessionID, FirstTs: ev.TsMs, LastTs: ev.TsMs}}
		w.sessions[ev.SessionID] = s
	} else {
		gap := float64(ev.TsMs - s.prevTs)
		s.gaps++
		d := gap - s.mean
		s.mean += d / float64(s.gaps)
		s.m2 += d * (gap - s.mean)
		s.stats.FirstTs = min(s.stats.FirstTs, ev.TsMs)
		s.stats.LastTs = max(s.stats.LastTs, ev.TsMs)
	}
	s.prevTs = ev.TsMs
	s.stats.Total++
	switch ev.Kind {
	case gen.EventKind_HOLD_ATTEMPT:
		s.stats.Holds++
	case gen.EventKind_VIEW_SEATMAP:
		s.stats.Views++
	}
	return false
}

// Advance is the idle flush: when no event was accepted for idleAfterMs of wall time, the watermark is raised
// past every open window so the next Drain closes them all (and later events for them are dropped as late).
// The rows are what a later in-order event would have produced.
// ponytail: wall-clock dependent — a replay that idles at a different point can close a window earlier and drop
// events a live run would have counted. Upgrade path: a per-partition heartbeat event in the log that carries time.
func (e *Engine) Advance(nowWallMs, idleAfterMs int64) {
	if len(e.windows) == 0 || nowWallMs-e.lastArrivalWallMs < idleAfterMs {
		return
	}
	for start := range e.windows {
		e.watermark = max(e.watermark, start+WindowMs)
	}
}

// Drain removes and returns the windows the watermark has closed, ascending by start, and raises ClosedBeforeMs.
func (e *Engine) Drain() []Closed {
	var starts []int64
	for start := range e.windows {
		if start+WindowMs <= e.watermark {
			starts = append(starts, start)
		}
	}
	slices.Sort(starts)
	out := make([]Closed, 0, len(starts))
	for _, start := range starts {
		out = append(out, e.windows[start].close(start))
		delete(e.windows, start)
		e.closedBeforeMs = max(e.closedBeforeMs, start+WindowMs)
	}
	return out
}

func (w *win) close(start int64) Closed {
	c := Closed{StartMs: start}
	for k, r := range w.rollups {
		c.Rollups = append(c.Rollups, RollupRow{PerformanceID: k.performanceID, Kind: k.kind, Count: r.count, DistinctSessions: int64(len(r.sessions))})
	}
	slices.SortFunc(c.Rollups, func(a, b RollupRow) int {
		return cmp.Or(cmp.Compare(a.PerformanceID, b.PerformanceID), cmp.Compare(a.Kind, b.Kind))
	})
	for _, s := range w.sessions {
		st := s.stats
		if s.gaps > 0 {
			st.InterEventVarianceMs2 = s.m2 / float64(s.gaps)
		}
		c.Sessions = append(c.Sessions, st)
	}
	slices.SortFunc(c.Sessions, func(a, b SessionStats) int { return cmp.Compare(a.SessionID, b.SessionID) })
	return c
}

// ResumeOffset is where a restart must replay from to rebuild every window not yet drained:
// the smallest first offset among them, else nextOffset.
func (e *Engine) ResumeOffset(nextOffset int64) int64 {
	resume := nextOffset
	for _, w := range e.windows {
		resume = min(resume, w.firstOffset)
	}
	return resume
}

// ClosedBeforeMs is the highest drained window end (initially the constructor argument).
func (e *Engine) ClosedBeforeMs() int64 { return e.closedBeforeMs }
