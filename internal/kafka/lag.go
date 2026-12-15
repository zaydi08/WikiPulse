package kafka

import (
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/zaydi08/WikiPulse/internal/metrics"
)

// LagTracker derives consumer lag from the fetches themselves: every Kafka fetch
// response carries the partition's high watermark (the next offset to be
// written), so no extra admin calls are needed.
type LagTracker struct {
	service string
	lag     map[string]map[int32]int64
}

func NewLagTracker(service string) *LagTracker {
	return &LagTracker{service: service, lag: map[string]map[int32]int64{}}
}

// Observe records the lag left after processing these fetches.
func (l *LagTracker) Observe(fs kgo.Fetches) {
	fs.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 || p.HighWatermark < 0 {
			return
		}
		left := max(0, p.HighWatermark-p.Records[len(p.Records)-1].Offset-1)
		if l.lag[p.Topic] == nil {
			l.lag[p.Topic] = map[int32]int64{}
		}
		l.lag[p.Topic][p.Partition] = left
		metrics.ConsumerLag.WithLabelValues(l.service, p.Topic, strconv.Itoa(int(p.Partition))).Set(float64(left))
	})
}

// Total is the summed lag over every partition seen so far.
func (l *LagTracker) Total() int64 {
	var n int64
	for _, parts := range l.lag {
		for _, v := range parts {
			n += v
		}
	}
	return n
}
