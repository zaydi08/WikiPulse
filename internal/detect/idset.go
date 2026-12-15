package detect

// idSet remembers the most recent `size` IDs (a FIFO ring + hash set).
//
// Kafka gives at-least-once delivery, and the ingester replays a few events
// after a restart, so the same edit can arrive twice. Remembering recent event
// IDs lets us count each edit once. Memory is bounded: the oldest IDs fall off.
type idSet struct {
	ring []string
	pos  int
	set  map[string]struct{}
}

func newIDSet(size int) *idSet {
	return &idSet{ring: make([]string, size), set: make(map[string]struct{}, size)}
}

// add returns false if id was already present.
func (s *idSet) add(id string) bool {
	if _, ok := s.set[id]; ok {
		return false
	}
	if old := s.ring[s.pos]; old != "" {
		delete(s.set, old)
	}
	s.ring[s.pos] = id
	s.set[id] = struct{}{}
	s.pos = (s.pos + 1) % len(s.ring)
	return true
}
