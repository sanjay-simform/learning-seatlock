package botrules

import (
	"slices"
	"testing"

	"github.com/seatlock/telemetry/internal/window"
)

func TestScore(t *testing.T) {
	const w = 10_000
	tests := []struct {
		name    string
		s       window.SessionStats
		score   int32
		reasons []string
	}{
		{"human", window.SessionStats{Total: 6, Holds: 1, Views: 3, InterEventVarianceMs2: 400000}, 0, nil},
		{"bot", window.SessionStats{Total: 300, Holds: 300, InterEventVarianceMs2: 1}, 100, []string{"HIGH_RATE", "HOLD_WITHOUT_VIEW", "UNIFORM_TIMING"}},
		{"rate exactly 20/s", window.SessionStats{Total: 200, Views: 1, InterEventVarianceMs2: 25}, 0, nil},
		{"rate just over", window.SessionStats{Total: 201, Views: 1, InterEventVarianceMs2: 25}, 50, []string{"HIGH_RATE"}},
		{"hold no view", window.SessionStats{Total: 1, Holds: 1}, 30, []string{"HOLD_WITHOUT_VIEW"}},
		{"hold with view", window.SessionStats{Total: 2, Holds: 1, Views: 1}, 0, nil},
		{"no hold no view", window.SessionStats{Total: 2}, 0, nil},
		{"uniform at total 5", window.SessionStats{Total: 5, Views: 1, InterEventVarianceMs2: 24.9}, 30, []string{"UNIFORM_TIMING"}},
		{"total 4 not uniform", window.SessionStats{Total: 4, Views: 1, InterEventVarianceMs2: 0}, 0, nil},
		{"variance exactly 25", window.SessionStats{Total: 5, Views: 1, InterEventVarianceMs2: 25}, 0, nil},
		{"rate+hold capped none; 80", window.SessionStats{Total: 250, Holds: 1, InterEventVarianceMs2: 25}, 80, []string{"HIGH_RATE", "HOLD_WITHOUT_VIEW"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			score, reasons := Score(tc.s, w)
			if score != tc.score || !slices.Equal(reasons, tc.reasons) || (tc.reasons == nil) != (reasons == nil) {
				t.Fatalf("got %d %#v, want %d %#v", score, reasons, tc.score, tc.reasons)
			}
		})
	}
}
