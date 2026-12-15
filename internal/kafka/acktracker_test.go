package kafka

import "testing"

func TestAckTrackerOnlyAdvancesOverContiguousPrefix(t *testing.T) {
	tr := NewAckTracker()
	a, b, c := tr.Track("id-a"), tr.Track("id-b"), tr.Track("id-c")

	tr.Ack(c) // acked out of order
	if got := tr.SafeID(); got != "" {
		t.Fatalf("SafeID = %q before a and b were acked; checkpointing c would lose them", got)
	}
	tr.Ack(a)
	if got := tr.SafeID(); got != "id-a" {
		t.Fatalf("SafeID = %q, want id-a", got)
	}
	tr.Ack(b)
	if got := tr.SafeID(); got != "id-c" {
		t.Fatalf("SafeID = %q, want id-c", got)
	}
	if tr.InFlight() != 0 {
		t.Errorf("InFlight = %d", tr.InFlight())
	}
}

func TestBrokers(t *testing.T) {
	got := Brokers(" a:1, ,b:2 ")
	if len(got) != 2 || got[0] != "a:1" || got[1] != "b:2" {
		t.Errorf("Brokers = %q", got)
	}
}
