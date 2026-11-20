// Package botrules scores one session's per-window stats. Pure; thresholds are constants, not config.
package botrules

import (
	"slices"

	"github.com/seatlock/telemetry/internal/window"
)

const (
	maxEventsPerSec   = 20 // rate strictly above this scores
	rateScore         = 50
	holdNoViewScore   = 30
	uniformMinEvents  = 5
	uniformVarianceMs = 25 // variance strictly below this (ms^2) is robotic
	uniformScore      = 30
	maxScore          = 100
)

// Score returns the bot score (0..100) and the sorted reasons that fired (nil when none).
func Score(s window.SessionStats, windowMs int64) (score int32, reasons []string) {
	if float64(s.Total)/(float64(windowMs)/1000) > maxEventsPerSec {
		score += rateScore
		reasons = append(reasons, "HIGH_RATE")
	}
	if s.Holds > 0 && s.Views == 0 {
		score += holdNoViewScore
		reasons = append(reasons, "HOLD_WITHOUT_VIEW")
	}
	if s.Total >= uniformMinEvents && s.InterEventVarianceMs2 < uniformVarianceMs {
		score += uniformScore
		reasons = append(reasons, "UNIFORM_TIMING")
	}
	slices.Sort(reasons)
	return min(score, maxScore), reasons
}
