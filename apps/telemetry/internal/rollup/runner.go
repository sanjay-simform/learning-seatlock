// Package rollup consumes the telemetry topic's partitions directly (no consumer group), folds them into
// window engines and flushes closed windows + the resume checkpoint to Postgres in one transaction.
package rollup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/store"
	"github.com/seatlock/telemetry/internal/window"
)

const payloadType = "seatlock.v1.TelemetryEvent"

type part struct {
	eng  *window.Engine
	next int64 // offset after the last record seen; -1 until the first record when starting from the log start
	late int64 // late-dropped since the last flush (logged, not stored)
	// persisted is the resume offset last written to telemetry_progress (-1: none). Records that open no window
	// (late, unknown type) still advance it, else after retention the stale checkpoint falls below the log start.
	persisted int64
}

// Run consumes partitions 0..partitions-1 of topic from their checkpoints until ctx is cancelled (then returns nil).
// It returns an error, never skipping data, when a checkpoint is outside the partition's log, an offset goes out of
// range while consuming, a known payload fails to decode, or a flush fails. Processing is serial (one goroutine).
func Run(ctx context.Context, cl *kgo.Client, st *store.Store, topic string, partitions int32, idleAfter time.Duration, logger *slog.Logger) error {
	log := logger.With("component", "rollup", "topic", topic)
	ps, offsets, err := restore(ctx, cl, st, topic, partitions)
	if err != nil {
		return err
	}
	consumer, err := kgo.NewClient(append(slices.Clone(cl.Opts()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), // out of range -> error, never a silent jump
	)...)
	if err != nil {
		return fmt.Errorf("consumer client: %w", err)
	}
	defer consumer.Close()
	log.Info("rollup runner started", "partitions", partitions, "idleAfterMs", idleAfter.Milliseconds())

	tick := max(idleAfter/4, 10*time.Millisecond)
	for {
		pctx, cancel := context.WithTimeout(ctx, tick) // bounded poll doubles as the idle-flush tick
		fs := consumer.PollFetches(pctx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) {
				return fmt.Errorf("fetch %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		nowMs := time.Now().UnixMilli()
		for it := fs.RecordIter(); !it.Done(); {
			rec := it.Next()
			p := ps[rec.Partition]
			p.next = rec.Offset + 1 // skipped records count towards the resume offset too
			ev, ok, err := decode(rec)
			if err != nil {
				return err
			}
			if !ok {
				log.Warn("skipping unknown envelope type", "partition", rec.Partition, "offset", rec.Offset)
				continue
			}
			if p.eng.Add(ev, nowMs) {
				p.late++
			}
		}
		for i, p := range ps {
			p.eng.Advance(nowMs, idleAfter.Milliseconds())
			closed := p.eng.Drain()
			resume := p.eng.ResumeOffset(p.next) // never past an open window's first offset
			if len(closed) == 0 && resume <= p.persisted {
				continue
			}
			if err := st.Flush(ctx, int32(i), closed, resume, p.eng.ClosedBeforeMs()); err != nil {
				if ctx.Err() != nil {
					return nil // shutdown mid-flush: the tx rolled back, the checkpoint is unchanged
				}
				return fmt.Errorf("flush partition %d: %w", i, err)
			}
			p.persisted = resume
			if len(closed) == 0 {
				continue // checkpoint-only advance; ponytail: one progress write per poll while only late records arrive
			}
			lvl := slog.LevelInfo
			if p.late > 0 {
				lvl = slog.LevelWarn
			}
			log.Log(ctx, lvl, "flushed windows", "partition", i, "windows", len(closed), "lastWindowStartMs", closed[len(closed)-1].StartMs,
				"resumeOffset", resume, "closedBeforeMs", p.eng.ClosedBeforeMs(), "lateDropped", p.late)
			p.late = 0
		}
	}
}

// restore builds each partition's engine from its checkpoint and picks the start offsets.
func restore(ctx context.Context, cl *kgo.Client, st *store.Store, topic string, partitions int32) ([]*part, map[int32]kgo.Offset, error) {
	adm := kadm.NewClient(cl)
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list start offsets %s: %w", topic, err)
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list end offsets %s: %w", topic, err)
	}
	ps := make([]*part, partitions)
	offsets := map[int32]kgo.Offset{}
	for p := range partitions {
		so, okS := starts.Lookup(topic, p)
		eo, okE := ends.Lookup(topic, p)
		if !okS || !okE {
			return nil, nil, fmt.Errorf("%s has no partition %d", topic, p)
		}
		resume, closedBefore, found, err := st.Progress(ctx, p)
		if err != nil {
			return nil, nil, err
		}
		switch {
		case !found:
			offsets[p] = kgo.NewOffset().AtStart()
			ps[p] = &part{eng: window.New(closedBefore), next: -1, persisted: -1}
			continue
		case resume < so.Offset:
			return nil, nil, fmt.Errorf("%s[%d]: resume offset %d < log-start offset %d (data lost to retention; rebuild from a fresh schema)", topic, p, resume, so.Offset)
		case resume > eo.Offset:
			return nil, nil, fmt.Errorf("%s[%d]: resume offset %d > end offset %d (topic recreated? rebuild from a fresh schema)", topic, p, resume, eo.Offset)
		}
		offsets[p] = kgo.NewOffset().At(resume)
		ps[p] = &part{eng: window.New(closedBefore), next: resume, persisted: resume}
	}
	return ps, offsets, nil
}

// decode returns ok=false for an envelope of another type (forward compat); a malformed envelope or a
// TelemetryEvent payload that fails to decode is fatal.
func decode(rec *kgo.Record) (window.Event, bool, error) {
	var env gen.Envelope
	if err := proto.Unmarshal(rec.Value, &env); err != nil {
		return window.Event{}, false, fmt.Errorf("decode envelope at partition %d offset %d: %w", rec.Partition, rec.Offset, err)
	}
	if env.Type != payloadType {
		return window.Event{}, false, nil
	}
	var te gen.TelemetryEvent
	if err := proto.Unmarshal(env.Payload, &te); err != nil {
		return window.Event{}, false, fmt.Errorf("decode %s at partition %d offset %d: %w", payloadType, rec.Partition, rec.Offset, err)
	}
	return window.Event{Offset: rec.Offset, EventID: env.EventId, SessionID: te.SessionId, PerformanceID: te.PerformanceId, Kind: te.Kind, TsMs: te.TsMs}, true, nil
}
