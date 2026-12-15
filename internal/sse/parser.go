// Package sse implements a Server-Sent Events client that survives disconnects.
//
// The parser follows the WHATWG "event stream interpretation" rules
// (https://html.spec.whatwg.org/multipage/server-sent-events.html):
// lines are "field: value", a blank line dispatches the event, and lines
// starting with ':' are comments (servers use them as keep-alives).
package sse

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"time"
)

// Event is one dispatched SSE message.
type Event struct {
	ID   string // value of the last "id:" field seen (sticky across events, per spec)
	Type string // "message" unless the server sent "event:"
	Data string // all "data:" lines joined with "\n"
}

// maxLineBytes bounds a single line. Wikipedia edit events are usually a few KB,
// but some edit comments are long; 8 MiB leaves plenty of headroom.
const maxLineBytes = 8 << 20

// Parser reads events from an SSE byte stream.
type Parser struct {
	sc          *bufio.Scanner
	lastEventID string
	retry       time.Duration
}

// NewParser wraps r. lastEventID seeds the sticky ID (useful after a reconnect).
func NewParser(r io.Reader, lastEventID string) *Parser {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxLineBytes)
	sc.Split(scanLines)
	return &Parser{sc: sc, lastEventID: lastEventID}
}

// LastEventID is the most recent id the server sent, even if no event followed it.
func (p *Parser) LastEventID() string { return p.lastEventID }

// Retry is the reconnection delay the server asked for via "retry:", or 0.
func (p *Parser) Retry() time.Duration { return p.retry }

// Next returns the next event. It returns io.EOF when the stream ends cleanly;
// a partially received event at EOF is discarded, as the spec requires.
func (p *Parser) Next() (Event, error) {
	var (
		data      strings.Builder
		hasData   bool
		eventType string
	)
	for p.sc.Scan() {
		line := p.sc.Text()
		if line == "" { // blank line: dispatch
			if !hasData {
				eventType = ""
				continue
			}
			if eventType == "" {
				eventType = "message"
			}
			return Event{ID: p.lastEventID, Type: eventType, Data: data.String()}, nil
		}
		if strings.HasPrefix(line, ":") { // comment / heartbeat
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if found {
			value = strings.TrimPrefix(value, " ")
		}
		switch field {
		case "data":
			if hasData {
				data.WriteByte('\n')
			}
			data.WriteString(value)
			hasData = true
		case "event":
			eventType = value
		case "id":
			if !strings.ContainsRune(value, 0) {
				p.lastEventID = value
			}
		case "retry":
			if ms, err := strconv.Atoi(value); err == nil && ms >= 0 {
				p.retry = time.Duration(ms) * time.Millisecond
			}
		}
	}
	if err := p.sc.Err(); err != nil {
		return Event{}, err
	}
	return Event{}, io.EOF
}

// scanLines splits on \n, \r\n, or a lone \r, as SSE allows all three.
func scanLines(data []byte, atEOF bool) (advance int, token []byte, err error) {
	for i, b := range data {
		switch b {
		case '\n':
			return i + 1, data[:i], nil
		case '\r':
			if i+1 < len(data) {
				if data[i+1] == '\n' {
					return i + 2, data[:i], nil
				}
				return i + 1, data[:i], nil
			}
			if atEOF {
				return i + 1, data[:i], nil
			}
			return 0, nil, nil // need one more byte to know if \n follows
		}
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}
