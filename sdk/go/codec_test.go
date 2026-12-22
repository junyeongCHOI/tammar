package tammar

import (
	"bytes"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestCompressionUsesSeveralCores(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 4 {
		t.Skip("needs four cores")
	}
	body := bytes.Repeat([]byte("the quick brown fox 0123456789 "), 3000)
	for _, level := range []int{1, 6} {
		d := &DistributedClient{opts: DistributedOptions{Extra: Object{"compression": Object{"level": level}}}}
		check(t, d.configureLimits())
		q := &Client{compress: true, distributed: d}
		wire := q.envelope(body, nil)
		for name, work := range map[string]func() bool{
			"encode": func() bool { return bytes.Equal(q.envelope(body, nil), wire) },
			"decode": func() bool {
				budget := maxBytes
				b, err := decodeBody(wire, true, true, &budget)
				return err == nil && bytes.Equal(b, body)
			},
		} {
			run := func(workers int) time.Duration {
				var wg sync.WaitGroup
				start := time.Now()
				for range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for range 100 {
							if !work() {
								t.Error("round trip changed the payload")
								return
							}
						}
					}()
				}
				wg.Wait()
				return time.Since(start)
			}
			run(4)
			// Four times the work on four cores must beat running it in a row.
			// Other processes can take the cores away for a while, so retry.
			best := 0.0
			for range 10 {
				best = max(best, 4*float64(run(1))/float64(run(4)))
				if best > 1.7 {
					break
				}
			}
			if best <= 1.7 {
				t.Errorf("level %d %s: four workers ran only %.2f times as fast as one", level, name, best)
			}
		}
	}
}
