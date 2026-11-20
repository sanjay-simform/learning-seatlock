package ingest

import "testing"

func TestRecordMapping(t *testing.T) {
	r := record("t", Record{2, "k", map[string]string{"eventId": "e"}, []byte("v")})
	if r.Topic != "t" || r.Partition != 2 || string(r.Key) != "k" || len(r.Headers) != 1 || r.Headers[0].Key != "eventId" || string(r.Headers[0].Value) != "e" {
		t.Fatalf("%+v", r)
	}
}
