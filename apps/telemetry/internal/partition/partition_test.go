package partition

import (
	"encoding/json"
	"os"
	"testing"
)

func TestPartitionForKeyMatchesTS(t *testing.T) {
	raw, err := os.ReadFile("../../../../libs/messaging/src/lib/partition-key.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Key        string `json:"key"`
		Partitions int32  `json:"partitions"`
		Partition  int32  `json:"partition"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors) < 12 {
		t.Fatalf("only %d vectors", len(vectors))
	}
	for _, v := range vectors {
		if got := PartitionForKey(v.Key, v.Partitions); got != v.Partition {
			t.Errorf("PartitionForKey(%q, %d) = %d, want %d", v.Key, v.Partitions, got, v.Partition)
		}
	}
}
