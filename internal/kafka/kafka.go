// Package kafka holds the topic names and client setup shared by all services.
// Redpanda speaks the Kafka protocol, so the same code works against real Kafka.
package kafka

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Topics. Raw edits are keyed by "wiki:title" so every edit to one article lands
// on the same partition, in order. That lets each processor instance own a set
// of articles completely, with no shared state between instances.
//
// KAFKA_TOPIC_PREFIX puts everything on separate topics, so load tests can share
// the broker with the live stack without mixing data.
var (
	prefix          = os.Getenv("KAFKA_TOPIC_PREFIX")
	TopicEdits      = prefix + "wiki.recentchange" // raw events from the ingester
	TopicDetections = prefix + "wiki.detections"   // alerts, keyed by alert_id
	TopicTrending   = prefix + "wiki.trending"     // periodic top-N snapshots
)

// Brokers splits a comma-separated broker list.
func Brokers(s string) []string {
	var out []string
	for _, b := range strings.Split(s, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// ProducerOpts are safe defaults for at-least-once, duplicate-free producing:
//   - acks=all: a write counts only once every in-sync replica has it.
//   - idempotent writes (franz-go's default): the broker drops duplicates
//     caused by the producer's own retries.
//   - a short linger batches records, which matters a lot for throughput.
func ProducerOpts() []kgo.Opt {
	return []kgo.Opt{
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(20 * time.Millisecond),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.SnappyCompression()),
		kgo.RecordDeliveryTimeout(2 * time.Minute),
	}
}

// EnsureTopics creates the topics if they don't exist (safe to call every start).
func EnsureTopics(ctx context.Context, cl *kgo.Client, partitions int32) error {
	adm := kadm.NewClient(cl)
	retention := map[string]time.Duration{
		TopicEdits:      24 * time.Hour,
		TopicDetections: 7 * 24 * time.Hour,
		TopicTrending:   time.Hour,
	}
	for topic, keep := range retention {
		ms := fmt.Sprint(keep.Milliseconds())
		resp, err := adm.CreateTopic(ctx, partitions, -1, map[string]*string{"retention.ms": &ms}, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !strings.Contains(err.Error(), "TOPIC_ALREADY_EXISTS") {
			return fmt.Errorf("create %s: %w", topic, err)
		}
	}
	return nil
}

// WaitReady blocks until a broker answers, so services can start before Redpanda.
func WaitReady(ctx context.Context, cl *kgo.Client) error {
	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := cl.Ping(pctx)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka not reachable: %w", err)
		case <-time.After(time.Second):
		}
	}
}
