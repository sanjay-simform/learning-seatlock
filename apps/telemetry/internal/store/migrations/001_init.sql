-- One row per source partition: sessions are partitioned by sessionId, so per-partition distinct_sessions are
-- disjoint and reads SUM across partitions. Without partition in the key, two partitions' flushes overwrite each other.
CREATE TABLE IF NOT EXISTS telemetry_rollups (
  partition         int    NOT NULL,
  window_start_ms   bigint NOT NULL,
  performance_id    text   NOT NULL,
  kind              int    NOT NULL,
  count             bigint NOT NULL,
  distinct_sessions bigint NOT NULL,
  PRIMARY KEY (window_start_ms, performance_id, kind, partition)
);
CREATE INDEX IF NOT EXISTS telemetry_rollups_perf ON telemetry_rollups (performance_id, window_start_ms);
CREATE TABLE IF NOT EXISTS telemetry_bot_scores (
  session_id      text   NOT NULL,
  window_start_ms bigint NOT NULL,
  score           int    NOT NULL,
  reasons         text[] NOT NULL,
  PRIMARY KEY (session_id, window_start_ms)
);
CREATE TABLE IF NOT EXISTS telemetry_progress (
  partition       int    PRIMARY KEY,
  resume_offset   bigint NOT NULL,
  closed_before_ms bigint NOT NULL
);
