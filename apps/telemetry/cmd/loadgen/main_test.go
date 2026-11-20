package main

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

var idRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var okKind = map[string]bool{"VIEW_SEATMAP": true, "HOLD_ATTEMPT": true, "QUEUE_JOIN": true, "PAGE_VIEW": true}

func TestBatchesValidAndBotsHammer(t *testing.T) {
	now := time.Now()
	g := newGenerator(1, 100, 100, now) // every session a bot
	for i := 0; i < 200; i++ {
		evs := g.batch(now, 50)
		if len(evs) != 50 {
			t.Fatalf("len %d", len(evs))
		}
		for j, e := range evs {
			if !idRe.MatchString(e.SessionID) || !idRe.MatchString(e.PerformanceID) || !okKind[e.Kind] {
				t.Fatalf("invalid event %+v", e)
			}
			if e.TsMs < now.Add(-time.Hour).UnixMilli() || e.TsMs > now.Add(60*time.Second).UnixMilli() {
				t.Fatalf("ts out of range %+v", e)
			}
			if strings.HasPrefix(e.SessionID, "bot-") {
				if e.Kind != "HOLD_ATTEMPT" {
					t.Fatalf("bot kind %s", e.Kind)
				}
				if j > 0 && e.TsMs-evs[j-1].TsMs != botGap.Milliseconds() {
					t.Fatal("bot gap not constant")
				}
			}
		}
	}
}

func TestHumansMixed(t *testing.T) {
	now := time.Now()
	g := newGenerator(2, 100, 0, now)
	kinds := map[string]bool{}
	for _, e := range g.batch(now, 500) {
		if strings.HasPrefix(e.SessionID, "bot-") {
			t.Fatal("bot in human run")
		}
		kinds[e.Kind] = true
	}
	if !kinds["VIEW_SEATMAP"] || len(kinds) < 3 {
		t.Fatalf("kinds %v", kinds)
	}
}
