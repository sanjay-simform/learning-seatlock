package ingest

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TopicPartitions = 3 // partition count EnsureTopic creates; producers and the rollup runner use it too
	topicRetention  = "3600000"
)

// NewClient builds a producer client that only ever writes to explicit partitions.
func NewClient(brokers []string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
}

// EnsureTopic creates the topic if missing; create-only, never alters an existing one.
func EnsureTopic(ctx context.Context, cl *kgo.Client, topic string) error {
	retention := topicRetention
	resp, err := kadm.NewClient(cl).CreateTopic(ctx, TopicPartitions, 1, map[string]*string{"retention.ms": &retention}, topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	if resp.Err != nil && !errors.Is(resp.Err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, resp.Err)
	}
	return nil
}

// NewProduceFn returns a ProduceFn that writes the whole batch with one
// ProduceSync and returns the first error.
func NewProduceFn(cl *kgo.Client, topic string) ProduceFn {
	return func(ctx context.Context, recs []Record) error {
		ks := make([]*kgo.Record, len(recs))
		for i, r := range recs {
			ks[i] = record(topic, r)
		}
		return cl.ProduceSync(ctx, ks...).FirstErr()
	}
}

func record(topic string, in Record) *kgo.Record {
	r := &kgo.Record{Topic: topic, Partition: in.Partition, Key: []byte(in.Key), Value: in.Value}
	for k, v := range in.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return r
}
