package logx

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestFields(t *testing.T) {
	dir := t.TempDir()
	l, closeFn, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	l.Info("a")
	l.InfoContext(WithIDs(context.Background(), "c1", "e1"), "b")
	_ = closeFn()
	b, _ := os.ReadFile(filepath.Join(dir, "telemetry.jsonl"))
	dec := json.NewDecoder(bytes.NewReader(b))
	var m1, m2 map[string]any
	if dec.Decode(&m1) != nil || dec.Decode(&m2) != nil {
		t.Fatal("decode")
	}
	for _, k := range []string{"time", "level", "msg", "service", "correlationId", "causationId"} {
		if _, ok := m1[k]; !ok {
			t.Errorf("missing %s", k)
		}
	}
	if m1["service"] != "telemetry" || m1["correlationId"] != "" || m2["correlationId"] != "c1" || m2["causationId"] != "e1" {
		t.Errorf("%v %v", m1, m2)
	}
}
