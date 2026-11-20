// Package grpcapi serves TelemetryQuery (bot scores and rollups) straight from the Postgres store.
package grpcapi

import (
	"context"
	"log/slog"
	"math"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/ingest"
	"github.com/seatlock/telemetry/internal/store"
)

// maxRangeMs bounds one GetRollups call (8640 windows of 10s).
const maxRangeMs = 24 * 60 * 60 * 1000

type Server struct {
	gen.UnimplementedTelemetryQueryServer
	st  *store.Store
	log *slog.Logger
}

func New(st *store.Store, log *slog.Logger) *Server { return &Server{st: st, log: log} }

func (s *Server) GetBotScore(ctx context.Context, req *gen.GetBotScoreRequest) (*gen.GetBotScoreResponse, error) {
	if !ingest.ValidID(req.GetSessionId()) {
		return nil, status.Error(codes.InvalidArgument, "session_id must match ^[A-Za-z0-9_-]{1,64}$")
	}
	score, reasons, ws, found, err := s.st.BotScore(ctx, req.GetSessionId())
	if err != nil {
		s.log.Error("get bot score", "err", err.Error())
		return nil, status.Error(codes.Internal, "internal error")
	}
	if !found {
		return &gen.GetBotScoreResponse{}, nil
	}
	return &gen.GetBotScoreResponse{Found: true, Score: score, Reasons: reasons, WindowStartMs: ws}, nil
}

func (s *Server) GetRollups(ctx context.Context, req *gen.GetRollupsRequest) (*gen.GetRollupsResponse, error) {
	switch {
	case req.GetPerformanceId() == "":
		return nil, status.Error(codes.InvalidArgument, "performance_id is required")
	case req.GetFromMs() < 0 || req.GetFromMs() > math.MaxInt64-maxRangeMs: // not a real epoch ms; keeps from+maxRangeMs and to-from overflow-free
		return nil, status.Error(codes.InvalidArgument, "from_ms out of range")
	case req.GetToMs() <= req.GetFromMs():
		return nil, status.Error(codes.InvalidArgument, "to_ms must be greater than from_ms")
	case req.GetToMs()-req.GetFromMs() > maxRangeMs:
		return nil, status.Error(codes.InvalidArgument, "range must not exceed 24h")
	}
	rows, err := s.st.Rollups(ctx, req.GetPerformanceId(), req.GetFromMs(), req.GetToMs())
	if err != nil {
		s.log.Error("get rollups", "err", err.Error())
		return nil, status.Error(codes.Internal, "internal error")
	}
	out := make([]*gen.Rollup, len(rows))
	for i, r := range rows {
		out[i] = &gen.Rollup{WindowStartMs: r.WindowStartMs, Kind: r.Kind, Count: r.Count, DistinctSessions: r.DistinctSessions}
	}
	return &gen.GetRollupsResponse{Rollups: out}, nil
}
