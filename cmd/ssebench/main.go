// Command ssebench opens many live-stream connections and checks how well the
// API fans messages out: how many arrive, and how far apart the first and last
// viewer receive the same edit.
package main

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"hash/maphash"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type arrival struct{ first, last time.Time }

func main() {
	url := flag.String("url", "http://localhost:8080/api/v1/stream", "SSE endpoint")
	clients := flag.Int("clients", 1000, "simultaneous viewers")
	duration := flag.Duration("duration", 20*time.Second, "measurement time once everyone is connected")
	flag.Parse()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *clients}}
	seed := maphash.MakeSeed()
	var connected, failed, received atomic.Int64
	var measuring atomic.Bool
	var mu sync.Mutex
	seen := map[uint64]*arrival{}

	var wg sync.WaitGroup
	for range *clients {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(ctx, "GET", *url, nil)
			if err != nil {
				failed.Add(1)
				return
			}
			res, err := hc.Do(req)
			if err != nil {
				failed.Add(1)
				return
			}
			defer res.Body.Close()
			if res.StatusCode != http.StatusOK {
				failed.Add(1)
				return
			}
			connected.Add(1)
			sc := bufio.NewScanner(res.Body)
			sc.Buffer(make([]byte, 16<<10), 1<<20)
			isEdit := false
			for sc.Scan() {
				line := sc.Bytes()
				if bytes.HasPrefix(line, []byte("event: ")) {
					isEdit = string(line) == "event: edit"
					continue
				}
				if !isEdit || !measuring.Load() || !bytes.HasPrefix(line, []byte("data: ")) {
					continue
				}
				now, h := time.Now(), maphash.Bytes(seed, line)
				received.Add(1)
				mu.Lock()
				if a := seen[h]; a == nil {
					seen[h] = &arrival{now, now}
				} else if now.After(a.last) {
					a.last = now
				}
				mu.Unlock()
			}
		})
		time.Sleep(time.Millisecond) // a ramp, not a thundering herd
	}
	for deadline := time.Now().Add(15 * time.Second); connected.Load()+failed.Load() < int64(*clients) && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
	}
	start := time.Now()
	measuring.Store(true)
	time.Sleep(*duration)
	measuring.Store(false)
	el := time.Since(start).Seconds()
	cancel()
	wg.Wait()

	var spread []time.Duration
	for _, a := range seen {
		spread = append(spread, a.last.Sub(a.first))
	}
	if len(spread) == 0 {
		fmt.Println("no edits received: is the stream flowing?")
		os.Exit(1)
	}
	slices.Sort(spread)
	p := func(q float64) time.Duration {
		return spread[int(q*float64(len(spread)-1))].Round(10 * time.Microsecond)
	}
	fmt.Printf("clients connected=%d failed=%d\n", connected.Load(), failed.Load())
	fmt.Printf("edits=%d (%.0f/s) deliveries=%d (%.0f/s) delivered=%.2f%% of edits x clients\n",
		len(spread), float64(len(spread))/el, received.Load(), float64(received.Load())/el,
		100*float64(received.Load())/float64(int64(len(spread))*connected.Load()))
	fmt.Printf("first-to-last viewer spread p50=%v p95=%v p99=%v\n", p(.5), p(.95), p(.99))
}
