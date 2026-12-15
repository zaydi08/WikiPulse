package kafka

import "sync"

// AckTracker answers: "what is the newest stream position such that it AND every
// event before it has been safely written to Kafka?"
//
// Why: the ingester sends events to Kafka asynchronously (fast), and acks can
// come back out of order across partitions. If we checkpointed the id of
// whatever was acked last, a crash could skip an un-acked earlier event: data
// loss. So the checkpoint only advances over a contiguous acked prefix.
type AckTracker struct {
	mu      sync.Mutex
	next    uint64            // sequence number to hand out next
	low     uint64            // lowest sequence not yet acked
	pending map[uint64]string // seq -> stream id
	acked   map[uint64]bool
	safeID  string
}

func NewAckTracker() *AckTracker {
	return &AckTracker{pending: map[uint64]string{}, acked: map[uint64]bool{}}
}

// Track registers an event about to be produced and returns its sequence number.
func (t *AckTracker) Track(streamID string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	seq := t.next
	t.next++
	t.pending[seq] = streamID
	return seq
}

// Ack marks seq as durably written.
func (t *AckTracker) Ack(seq uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.acked[seq] = true
	for t.acked[t.low] {
		t.safeID = t.pending[t.low]
		delete(t.acked, t.low)
		delete(t.pending, t.low)
		t.low++
	}
}

// SafeID is the stream id it is safe to resume after.
func (t *AckTracker) SafeID() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.safeID
}

// InFlight is how many events are produced but not yet in the safe prefix.
func (t *AckTracker) InFlight() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return int(t.next - t.low)
}
