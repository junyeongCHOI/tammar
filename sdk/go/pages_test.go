package tammar

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func pageCount(pages []Object) (n int) {
	for _, page := range pages {
		for _, block := range page["blocks"].([]Object) {
			n += int(block["count"].(float64))
		}
	}
	return n
}

func TestPageScanRotatesAcrossBusyLanes(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	lanes := []int64{1, 2, 3, 4, 5}
	for _, lane := range lanes {
		_, err := q.CreateConsumerGroup(bg, lane, "g", ConsumerOptions{})
		check(t, err)
		for _, at := range []time.Time{{}, time.UnixMilli(1700000000000)} {
			events := jobs(128, 32)
			for i := range events {
				events[i].ScheduledAt = at
			}
			_, err = q.PublishEvents(bg, lane, events, 0)
			check(t, err)
		}
	}
	for _, mode := range []any{nil, false, true} {
		scan := Object{"lanes": lanes, "maxPages": 2}
		want := 2 * len(lanes)
		if mode != nil {
			scan["scheduled"] = mode
			want = len(lanes)
		}
		// Every lane stays busy, so only rotation can reach the later ones.
		served := map[string]int{}
		for range want / 2 * 2 {
			pages, err := q.ConsumeEventPages(bg, "g", scan, 8, nil)
			check(t, err)
			if len(pages) != 2 {
				t.Fatalf("read %d pages, want 2", len(pages))
			}
			for _, page := range pages {
				served[fmt.Sprint(page["lane"], page["scheduled"])]++
			}
		}
		if len(served) != want {
			t.Fatalf("scheduled=%v served only %v", mode, served)
		}
		for route, n := range served {
			if n < 1 || n > 2 {
				t.Fatalf("route %s was served %d times: %v", route, n, served)
			}
		}
	}
}

func TestScanPositionsStayBounded(t *testing.T) {
	var s scanPositions
	for i := range 300 {
		s.save(fmt.Sprint(i), i+1)
	}
	if len(s.next) != 256 || s.start("299", 4) != 300 {
		t.Fatalf("kept %d positions, latest %d", len(s.next), s.start("299", 4))
	}
	starts := map[int]bool{}
	for range 200 {
		starts[s.start("new", 4)] = true
	}
	if len(starts) != 4 {
		t.Fatalf("uncached scans always start at %v", starts)
	}
}

func TestPageReadsNeedShard(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL, o.Shards = "", []string{testURL, testURL, testURL}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	_, err = q.PublishEvents(bg, 1, jobs(300, 32), 0)
	check(t, err)
	scan := func(shard any) Object {
		o := Object{"lanes": []int64{1}}
		if shard != nil {
			o["readShard"] = shard
		}
		return o
	}
	first, err := q.ConsumeEventPages(bg, "g", scan(0), 16, nil)
	check(t, err)
	for _, routes := range []any{scan(nil), scan(3), []Object{{"lane": 1}}, []Object{{"lane": 1, "readShard": 0}, {"lane": 2}}} {
		if _, err := q.ConsumeEventPages(bg, "g", routes, 16, nil); !errors.Is(err, errInvalid) {
			t.Fatalf("read a hidden shard with %v: %v", routes, err)
		}
		if _, err := q.TurnEventPages(bg, "g", first, routes, 16, nil); !errors.Is(err, errInvalid) {
			t.Fatalf("turned to a hidden shard with %v: %v", routes, err)
		}
	}
	// A rejected turn leaves its previous pages unsettled.
	total, err := q.AckEventPages(bg, "g", first)
	check(t, err)
	if total != pageCount(first) || total != 16 {
		t.Fatalf("acknowledged %d of 16", total)
	}
	for shard := range 3 {
		for {
			pages, err := q.ConsumeEventPages(bg, "g", scan(shard), 256, nil)
			check(t, err)
			if len(pages) == 0 {
				break
			}
			total += pageCount(pages)
		}
	}
	if total != 300 {
		t.Fatalf("read %d of 300", total)
	}
	// One shard leaves nothing to choose.
	solo := open(t, namespace(), nil, func(o *DistributedOptions) { o.URL, o.Shards = "", []string{testURL} })
	_, err = solo.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	if _, err := solo.ConsumeEventPages(bg, "g", scan(nil), 16, nil); err != nil {
		t.Fatal(err)
	}
}
