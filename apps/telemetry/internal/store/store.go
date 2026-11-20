// Package store persists rollups, bot scores and per-partition progress in Postgres.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/seatlock/telemetry/internal/botrules"
	"github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/window"
)

//go:embed migrations/001_init.sql
var migration string

var schemaRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// pgIdent quotes a validated identifier (schema names cannot be bind parameters).
func pgIdent(s string) string { return `"` + s + `"` }

type RollupRow struct {
	WindowStartMs           int64
	PerformanceID           string
	Kind                    seatlockv1.EventKind
	Count, DistinctSessions int64
}

type Store struct {
	pool   *pgxpool.Pool
	schema string
}

// Open creates the schema if needed, applies the migration idempotently, and pins every
// pooled connection's search_path to it.
func Open(ctx context.Context, url, schema string) (*Store, error) {
	if !schemaRe.MatchString(schema) {
		return nil, fmt.Errorf("invalid schema name %q (want ^[a-z_][a-z0-9_]{0,62}$)", schema)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse postgres url: %w", err)
	}
	boot, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	_, err = boot.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgIdent(schema))
	boot.Close()
	if err != nil {
		return nil, fmt.Errorf("create schema: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = pgIdent(schema)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	// ponytail: concurrent first-run Opens could race on CREATE TABLE IF NOT EXISTS; single instance by design.
	if _, err := pool.Exec(ctx, migration); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{pool: pool, schema: schema}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Progress(ctx context.Context, partition int32) (resumeOffset, closedBeforeMs int64, found bool, err error) {
	err = s.pool.QueryRow(ctx, `SELECT resume_offset, closed_before_ms FROM telemetry_progress WHERE partition=$1`, partition).
		Scan(&resumeOffset, &closedBeforeMs)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("read progress: %w", err)
	}
	return resumeOffset, closedBeforeMs, true, nil
}

// Flush writes closed windows and the progress marker in ONE transaction. Upserts SET, never add,
// so replaying the same windows is a no-op.
func (s *Store) Flush(ctx context.Context, partition int32, closed []window.Closed, resumeOffset, closedBeforeMs int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after commit

	b := &pgx.Batch{}
	for _, c := range closed {
		for _, r := range c.Rollups {
			b.Queue(`INSERT INTO telemetry_rollups (partition, window_start_ms, performance_id, kind, count, distinct_sessions)
VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT (window_start_ms, performance_id, kind, partition) DO UPDATE SET count=EXCLUDED.count, distinct_sessions=EXCLUDED.distinct_sessions`,
				partition, c.StartMs, r.PerformanceID, int32(r.Kind), r.Count, r.DistinctSessions)
		}
		for _, ss := range c.Sessions {
			score, reasons := botrules.Score(ss, window.WindowMs)
			if reasons == nil {
				reasons = []string{}
			}
			b.Queue(`INSERT INTO telemetry_bot_scores (session_id, window_start_ms, score, reasons)
VALUES ($1,$2,$3,$4)
ON CONFLICT (session_id, window_start_ms) DO UPDATE SET score=EXCLUDED.score, reasons=EXCLUDED.reasons`,
				ss.SessionID, c.StartMs, score, reasons)
		}
	}
	b.Queue(`INSERT INTO telemetry_progress (partition, resume_offset, closed_before_ms) VALUES ($1,$2,$3)
ON CONFLICT (partition) DO UPDATE SET resume_offset=EXCLUDED.resume_offset, closed_before_ms=EXCLUDED.closed_before_ms`,
		partition, resumeOffset, closedBeforeMs)

	br := tx.SendBatch(ctx, b)
	for i := 0; i < b.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("flush statement %d: %w", i, err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("flush batch: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// BotScore returns the session's most recent window row.
func (s *Store) BotScore(ctx context.Context, sessionID string) (score int32, reasons []string, windowStartMs int64, found bool, err error) {
	err = s.pool.QueryRow(ctx, `SELECT score, reasons, window_start_ms FROM telemetry_bot_scores
WHERE session_id=$1 ORDER BY window_start_ms DESC LIMIT 1`, sessionID).Scan(&score, &reasons, &windowStartMs)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, 0, false, nil
	}
	if err != nil {
		return 0, nil, 0, false, fmt.Errorf("read bot score: %w", err)
	}
	return score, reasons, windowStartMs, true, nil
}

// Rollups returns rows with fromMs <= window_start_ms < toMs for a performance, ascending, summed over partitions
// (exact for distinct_sessions too: a session lives on one partition).
func (s *Store) Rollups(ctx context.Context, performanceID string, fromMs, toMs int64) ([]RollupRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT window_start_ms, performance_id, kind, SUM(count)::bigint, SUM(distinct_sessions)::bigint
FROM telemetry_rollups WHERE performance_id=$1 AND window_start_ms >= $2 AND window_start_ms < $3
GROUP BY window_start_ms, performance_id, kind ORDER BY window_start_ms, kind`, performanceID, fromMs, toMs)
	if err != nil {
		return nil, fmt.Errorf("query rollups: %w", err)
	}
	defer rows.Close()
	var out []RollupRow
	for rows.Next() {
		var r RollupRow
		var k int32
		if err := rows.Scan(&r.WindowStartMs, &r.PerformanceID, &k, &r.Count, &r.DistinctSessions); err != nil {
			return nil, fmt.Errorf("scan rollup: %w", err)
		}
		r.Kind = seatlockv1.EventKind(k)
		out = append(out, r)
	}
	return out, rows.Err()
}
