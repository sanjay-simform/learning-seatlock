// Command loadgen drives POST /v1/events at a fixed concurrency and reports accepted events/s and request latency.
//
// Reproduce (see .claude/rules/roadmap.md "Phase 7 - telemetry ingest benchmark"):
//
//	go run ./cmd/loadgen -url http://127.0.0.1:3005/v1/events -sessions 2000 -bots 50 -batch 50 -duration 30s -concurrency 64
//
// Bot sessions send HOLD_ATTEMPT only, with a constant 2ms event-time gap (>20 ev/s, no VIEW_SEATMAP, zero timing
// variance), so the bot rules fire. Human sessions send mixed kinds stamped with the wall clock.
// ponytail: humans are spread over all sessions at full tilt, so at benchmark speed their per-session rate is not
// human-like; only the bot-vs-mixed shape is. Throttle per session if scoring human false-positives matters.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	botGap     = 2 * time.Millisecond
	maxAhead   = 50 * time.Second // ingest accepts ts <= now+60s
	humanKinds = "VIEW_SEATMAP,VIEW_SEATMAP,VIEW_SEATMAP,PAGE_VIEW,PAGE_VIEW,HOLD_ATTEMPT,QUEUE_JOIN"
)

type event struct {
	SessionID     string `json:"sessionId"`
	PerformanceID string `json:"performanceId"`
	Kind          string `json:"kind"`
	TsMs          int64  `json:"tsMs"`
	UserAgent     string `json:"userAgent"`
}

type generator struct {
	mu       sync.Mutex
	rng      *rand.Rand
	sessions int
	bots     int
	prefix   string
	botTs    []int64 // last event-time per bot (ms)
	kinds    []string
}

func newGenerator(seed int64, sessions, bots int, start time.Time) *generator {
	g := &generator{rng: rand.New(rand.NewSource(seed)), sessions: sessions, bots: bots, prefix: strconv.FormatInt(seed, 36)}
	g.botTs = make([]int64, bots)
	for i := range g.botTs {
		g.botTs[i] = start.UnixMilli()
	}
	for _, k := range bytes.Split([]byte(humanKinds), []byte(",")) {
		g.kinds = append(g.kinds, string(k))
	}
	return g
}

// BotID is the session id of bot i.
func (g *generator) BotID(i int) string { return fmt.Sprintf("bot-%s-%d", g.prefix, i) }

// batch returns one request body of n events valid under the ingest rules.
func (g *generator) batch(now time.Time, n int) []event {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.bots > 0 && g.rng.Intn(g.sessions) < g.bots {
		i := g.rng.Intn(g.bots)
		if g.botTs[i]+int64(n)*botGap.Milliseconds() <= now.Add(maxAhead).UnixMilli() {
			evs := make([]event, n)
			for j := range evs {
				g.botTs[i] += botGap.Milliseconds()
				evs[j] = event{g.BotID(i), "perf-1", "HOLD_ATTEMPT", g.botTs[i], "loadgen-bot"}
			}
			return evs
		}
	}
	humans := g.sessions - g.bots
	if humans < 1 {
		humans = 1
	}
	evs := make([]event, n)
	for j := range evs {
		evs[j] = event{
			fmt.Sprintf("hum-%s-%d", g.prefix, g.rng.Intn(humans)), fmt.Sprintf("perf-%d", g.rng.Intn(5)),
			g.kinds[g.rng.Intn(len(g.kinds))], now.UnixMilli(), "loadgen-human",
		}
	}
	return evs
}

type result struct {
	Seed           int64   `json:"seed"`
	BotPrefix      string  `json:"botPrefix"`
	Requests       int64   `json:"requests"`
	Errors         int64   `json:"errors"`
	Accepted       int64   `json:"accepted"`
	EventsPerSec   float64 `json:"eventsPerSec"`
	P50Ms          float64 `json:"p50Ms"`
	P95Ms          float64 `json:"p95Ms"`
	P99Ms          float64 `json:"p99Ms"`
	DurationSecond float64 `json:"durationSec"`
}

func pct(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[int(float64(len(sorted)-1)*p)]) / float64(time.Millisecond)
}

func main() {
	url := flag.String("url", "http://127.0.0.1:3005/v1/events", "ingest endpoint")
	sessions := flag.Int("sessions", 2000, "distinct sessions")
	bots := flag.Int("bots", 50, "sessions that emit hammer patterns")
	batch := flag.Int("batch", 50, "events per request (1..500)")
	duration := flag.Duration("duration", 30*time.Second, "run length")
	conc := flag.Int("concurrency", 64, "parallel request loops")
	seed := flag.Int64("seed", time.Now().UnixNano(), "rng seed; also namespaces session ids")
	asJSON := flag.Bool("json", false, "print one machine-readable JSON result")
	flag.Parse()
	if *bots > *sessions || *batch < 1 || *batch > 500 || *conc < 1 {
		fmt.Fprintln(os.Stderr, "loadgen: need bots <= sessions, 1 <= batch <= 500, concurrency >= 1")
		os.Exit(2)
	}

	start := time.Now()
	g := newGenerator(*seed, *sessions, *bots, start)
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *conc}}
	var accepted, errs, reqs atomic.Int64
	lat := make([][]time.Duration, *conc)
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Since(start) < *duration {
				body, _ := json.Marshal(map[string]any{"events": g.batch(time.Now(), *batch)})
				t0 := time.Now()
				resp, err := client.Post(*url, "application/json", bytes.NewReader(body))
				d := time.Since(t0)
				reqs.Add(1)
				if err != nil {
					errs.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusAccepted {
					errs.Add(1)
					continue
				}
				accepted.Add(int64(*batch))
				lat[w] = append(lat[w], d)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	r := result{*seed, "bot-" + g.prefix + "-", reqs.Load(), errs.Load(), accepted.Load(), float64(accepted.Load()) / elapsed,
		pct(all, .50), pct(all, .95), pct(all, .99), elapsed}
	if *asJSON {
		_ = json.NewEncoder(os.Stdout).Encode(r)
		return
	}
	fmt.Printf("seed=%d bot session ids: %s0..%s%d\n", r.Seed, r.BotPrefix, r.BotPrefix, *bots-1)
	fmt.Printf("requests=%d errors=%d accepted=%d in %.1fs\n", r.Requests, r.Errors, r.Accepted, r.DurationSecond)
	fmt.Printf("events/s accepted: %.0f\nlatency ms p50=%.2f p95=%.2f p99=%.2f\n", r.EventsPerSec, r.P50Ms, r.P95Ms, r.P99Ms)
}
