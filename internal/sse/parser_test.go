package sse

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func collect(t *testing.T, input string) ([]Event, *Parser) {
	t.Helper()
	p := NewParser(strings.NewReader(input), "")
	var evs []Event
	for {
		ev, err := p.Next()
		if errors.Is(err, io.EOF) {
			return evs, p
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		evs = append(evs, ev)
	}
}

func TestParser(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []Event
	}{
		{
			name:  "basic event with id",
			input: "event: message\nid: 1\ndata: {\"a\":1}\n\n",
			want:  []Event{{ID: "1", Type: "message", Data: `{"a":1}`}},
		},
		{
			name:  "default type is message, comments ignored",
			input: ":ok\n\ndata: hi\n\n",
			want:  []Event{{Type: "message", Data: "hi"}},
		},
		{
			name:  "multi-line data joined with newline",
			input: "data: a\ndata: b\n\n",
			want:  []Event{{Type: "message", Data: "a\nb"}},
		},
		{
			name:  "CRLF and lone CR line endings",
			input: "data: x\r\n\r\ndata: y\r\rdata: z\n\n",
			want:  []Event{{Type: "message", Data: "x"}, {Type: "message", Data: "y"}, {Type: "message", Data: "z"}},
		},
		{
			name:  "id is sticky across events",
			input: "id: 7\ndata: a\n\ndata: b\n\n",
			want:  []Event{{ID: "7", Type: "message", Data: "a"}, {ID: "7", Type: "message", Data: "b"}},
		},
		{
			name:  "no space after colon",
			input: "data:tight\n\n",
			want:  []Event{{Type: "message", Data: "tight"}},
		},
		{
			name:  "incomplete trailing event is discarded",
			input: "data: done\n\ndata: partial",
			want:  []Event{{Type: "message", Data: "done"}},
		},
		{
			name:  "error event type",
			input: "event: error\ndata: boom\n\n",
			want:  []Event{{Type: "error", Data: "boom"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := collect(t, tc.input)
			if len(got) != len(tc.want) {
				t.Fatalf("got %d events %+v, want %d", len(got), got, len(tc.want))
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("event %d: got %+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestParserRetryAndIDWithoutData(t *testing.T) {
	_, p := collect(t, "retry: 2500\nid: 42\n\n")
	if p.Retry() != 2500*time.Millisecond {
		t.Errorf("retry = %v", p.Retry())
	}
	if p.LastEventID() != "42" {
		t.Errorf("last id = %q (an id with no data must still move the resume point)", p.LastEventID())
	}
}

func TestParserLargeLine(t *testing.T) {
	big := strings.Repeat("x", 1<<20) // 1 MiB: would break bufio.Scanner's 64 KiB default
	got, _ := collect(t, "data: "+big+"\n\n")
	if len(got) != 1 || len(got[0].Data) != len(big) {
		t.Fatalf("large event not parsed intact")
	}
}

func TestBackoff(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: 2 * time.Second, Rand: func() float64 { return 1 }}
	prev := time.Duration(0)
	for attempt := 0; attempt < 10; attempt++ {
		d := b.Delay(attempt)
		if d > b.Max {
			t.Fatalf("attempt %d: %v exceeds max", attempt, d)
		}
		if d < prev {
			t.Fatalf("attempt %d: ceiling shrank (%v < %v)", attempt, d, prev)
		}
		prev = d
	}
	if prev != b.Max {
		t.Errorf("ceiling should reach Max, got %v", prev)
	}
	zero := Backoff{Base: 100 * time.Millisecond, Max: time.Second, Rand: func() float64 { return 0 }}
	if d := zero.Delay(5); d < 50*time.Millisecond {
		t.Errorf("delay %v is below the floor; would spin", d)
	}
	if d := b.Delay(1000); d != b.Max { // huge attempt must not overflow
		t.Errorf("Delay(1000) = %v", d)
	}
}
