package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gen "github.com/seatlock/telemetry/internal/gen/seatlock/v1"
	"github.com/seatlock/telemetry/internal/partition"
	"google.golang.org/protobuf/proto"
)

var fixedNow = time.UnixMilli(1_700_000_000_000)

type call struct {
	partition int32
	key       string
	headers   map[string]string
	value     []byte
}

type capture struct {
	calls   []call
	batches int
	err     error
}

func (c *capture) fn(_ context.Context, recs []Record) error {
	c.batches++
	if c.err != nil {
		return c.err
	}
	for _, r := range recs {
		c.calls = append(c.calls, call{r.Partition, r.Key, r.Headers, r.Value})
	}
	return nil
}

func do(t *testing.T, c *capture, body string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	h := NewHandler(c.fn, 3, func() time.Time { return fixedNow }, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	req.RemoteAddr = "10.1.2.3:5555"
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func ev(sid, kind string, ts int64) string {
	return fmt.Sprintf(`{"sessionId":%q,"performanceId":"perf-1","kind":%q,"tsMs":%d,"userAgent":"ua"}`, sid, kind, ts)
}

func batch(evs ...string) string { return `{"events":[` + strings.Join(evs, ",") + `]}` }

func TestValidationRejectsWithNothingProduced(t *testing.T) {
	now := fixedNow.UnixMilli()
	good := ev("s1", "PAGE_VIEW", now)
	many := make([]string, 501)
	for i := range many {
		many[i] = good
	}
	cases := map[string]string{
		"too many events":   batch(many...),
		"oversize body":     batch(ev(strings.Repeat("a", 60), "PAGE_VIEW", now)) + strings.Repeat(" ", 256*1024),
		"empty session":     batch(good, ev("", "PAGE_VIEW", now)),
		"long session":      batch(ev(strings.Repeat("a", 65), "PAGE_VIEW", now)),
		"bad charset":       batch(ev("a b", "PAGE_VIEW", now)),
		"non-ascii session": batch(ev("sé", "PAGE_VIEW", now)),
		"unknown kind":      batch(ev("s1", "NOPE", now)),
		"unspecified kind":  batch(ev("s1", "EVENT_KIND_UNSPECIFIED", now)),
		"ts zero":           batch(ev("s1", "PAGE_VIEW", 0)),
		"ts negative":       batch(ev("s1", "PAGE_VIEW", -5)),
		"ts future":         batch(ev("s1", "PAGE_VIEW", now+60_001)),
		"ts too old":        batch(ev("s1", "PAGE_VIEW", now-3_600_001)),
		"bad performance":   `{"events":[{"sessionId":"s1","performanceId":"a b","kind":"PAGE_VIEW","tsMs":` + fmt.Sprint(now) + `}]}`,
		"long performance":  `{"events":[{"sessionId":"s1","performanceId":"` + strings.Repeat("p", 65) + `","kind":"PAGE_VIEW","tsMs":` + fmt.Sprint(now) + `}]}`,
		"malformed json":    `{"events":[`,
		"trailing garbage":  batch(good) + `xx`,
		"empty batch":       `{"events":[]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			c := &capture{}
			rr := do(t, c, body, nil)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("code=%d want 400", rr.Code)
			}
			if len(c.calls) != 0 {
				t.Fatalf("produced %d on 400", len(c.calls))
			}
		})
	}
}

func TestTsBoundariesAccepted(t *testing.T) {
	now := fixedNow.UnixMilli()
	for _, ts := range []int64{now - 3_600_000, now + 60_000} {
		c := &capture{}
		if rr := do(t, c, batch(ev("s1", "PAGE_VIEW", ts)), nil); rr.Code != 202 {
			t.Fatalf("ts=%d code=%d", ts, rr.Code)
		}
	}
}

func TestSuccessProducesEnvelopes(t *testing.T) {
	now := fixedNow.UnixMilli()
	c := &capture{}
	body := batch(ev("sess-1", "VIEW_SEATMAP", now-1000), ev("sess_2", "HOLD_ATTEMPT", now+60_000))
	rr := do(t, c, body, map[string]string{"X-Correlation-Id": "req-42", "X-Forwarded-For": "203.0.113.9, 10.0.0.1"})
	if rr.Code != http.StatusAccepted || strings.TrimSpace(rr.Body.String()) != `{"accepted":2}` {
		t.Fatalf("code=%d body=%s", rr.Code, rr.Body)
	}
	if len(c.calls) != 2 || c.batches != 1 {
		t.Fatalf("calls=%d batches=%d", len(c.calls), c.batches)
	}
	for i, cl := range c.calls {
		var env gen.Envelope
		if err := proto.Unmarshal(cl.value, &env); err != nil {
			t.Fatal(err)
		}
		var te gen.TelemetryEvent
		if err := proto.Unmarshal(env.Payload, &te); err != nil {
			t.Fatal(err)
		}
		if cl.key != te.SessionId || cl.partition != partition.PartitionForKey(te.SessionId, 3) {
			t.Errorf("%d key/partition %q %d", i, cl.key, cl.partition)
		}
		if env.Type != "seatlock.v1.TelemetryEvent" || env.OccurredAtMs != te.TsMs || env.CorrelationId != "req-42" || env.CausationId != env.EventId {
			t.Errorf("%d envelope %+v", i, &env)
		}
		if len(env.EventId) != 36 || env.EventId[14] != '7' {
			t.Errorf("event id not uuidv7: %s", env.EventId)
		}
		if cl.headers["eventId"] != env.EventId || cl.headers["correlationId"] != "req-42" || cl.headers["causationId"] != env.EventId {
			t.Errorf("%d headers %v", i, cl.headers)
		}
		if len(te.IpHash) != 16 || te.PerformanceId != "perf-1" || te.UserAgent != "ua" {
			t.Errorf("%d event %+v", i, &te)
		}
	}
	var first gen.TelemetryEvent
	var env gen.Envelope
	_ = proto.Unmarshal(c.calls[0].value, &env)
	_ = proto.Unmarshal(env.Payload, &first)
	if first.Kind != gen.EventKind_VIEW_SEATMAP {
		t.Errorf("kind %v", first.Kind)
	}
}

func ipHashOf(t *testing.T, hdr map[string]string) string {
	t.Helper()
	c := &capture{}
	if rr := do(t, c, batch(ev("s1", "PAGE_VIEW", fixedNow.UnixMilli())), hdr); rr.Code != 202 {
		t.Fatal(rr.Code)
	}
	var env gen.Envelope
	var te gen.TelemetryEvent
	_ = proto.Unmarshal(c.calls[0].value, &env)
	_ = proto.Unmarshal(env.Payload, &te)
	return te.IpHash
}

func TestClientIP(t *testing.T) {
	remote := ipHashOf(t, nil)
	xff := ipHashOf(t, map[string]string{"X-Forwarded-For": "203.0.113.9, 10.0.0.1"})
	xff1 := ipHashOf(t, map[string]string{"X-Forwarded-For": "203.0.113.9"})
	if remote == xff || xff != xff1 {
		t.Fatalf("remote=%s xff=%s xff1=%s", remote, xff, xff1)
	}
	if strings.Contains(remote, "10.1.2.3") {
		t.Fatal("raw ip")
	}
}

func TestBadCorrelationIdReplaced(t *testing.T) {
	c := &capture{}
	do(t, c, batch(ev("s1", "PAGE_VIEW", fixedNow.UnixMilli())), map[string]string{"X-Correlation-Id": "bad id!"})
	if got := c.calls[0].headers["correlationId"]; got == "bad id!" || len(got) != 36 {
		t.Fatalf("got %q", got)
	}
}

func TestProduceFailure503(t *testing.T) {
	c := &capture{err: errors.New("broker down")}
	rr := do(t, c, batch(ev("s1", "PAGE_VIEW", fixedNow.UnixMilli())), nil)
	if rr.Code != 503 || strings.Contains(rr.Body.String(), "accepted") {
		t.Fatalf("code=%d body=%s", rr.Code, rr.Body)
	}
}

func TestHealth(t *testing.T) {
	h := NewHandler((&capture{}).fn, 3, time.Now, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rr.Code != 200 {
		t.Fatal(rr.Code)
	}
}
