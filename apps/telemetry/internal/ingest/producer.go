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
	topicPartitions = 3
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
	resp, err := kadm.NewClient(cl).CreateTopic(ctx, topicPartitions, 1, map[string]*string{"retention.ms": &retention}, topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	if resp.Err != nil && !errors.Is(resp.Err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, resp.Err)
	}
	return nil
}

// NewProduceFn returns a synchronous ProduceFn writing to topic.
func NewProduceFn(cl *kgo.Client, topic string) ProduceFn {
	return func(ctx context.Context, partition int32, key string, headers map[string]string, value []byte) error {
		return cl.ProduceSync(ctx, record(topic, partition, key, headers, value)).FirstErr()
	}
}

func record(topic string, partition int32, key string, headers map[string]string, value []byte) *kgo.Record {
	r := &kgo.Record{Topic: topic, Partition: partition, Key: []byte(key), Value: value}
	for k, v := range headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return r
}
