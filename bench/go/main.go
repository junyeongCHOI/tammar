package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/junyeongCHOI/tammar/sdk/go"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func number(key string) int {
	n, err := strconv.Atoi(os.Getenv(key))
	check(err)
	if n < 1 {
		panic(key)
	}
	return n
}

func load(shard, count, size int, scheduled bool) []tammar.Event {
	f, err := os.Open(fmt.Sprintf("/input/jobs%d.bin", shard))
	check(err)
	defer f.Close()
	raw := make([]byte, count*(16+size))
	_, err = io.ReadFull(f, raw)
	check(err)
	events := make([]tammar.Event, count)
	for i := range events {
		id := uuid.UUID(raw[:16]).String()
		events[i] = tammar.Event{ID: id, Type: "job", Payload: raw[16 : size+16 : size+16]}
		if scheduled {
			events[i].ScheduledAt = time.UnixMilli(1700000000000 + int64(i%67)).UTC()
		}
		raw = raw[size+16:]
	}
	return events
}

// Each stream receives an integral number of batches, except the tail.
// The Go client multiplexes concurrent commands on its shared connection.
func parallel(start, end, width, concurrency int, run func(int, int)) {
	batches := (end - start + width - 1) / width
	workers := min(batches, concurrency)
	if workers == 1 {
		run(start, end)
		return
	}
	var wg sync.WaitGroup
	for i := range workers {
		lo := start + (batches*i/workers)*width
		hi := min(end, start+(batches*(i+1)/workers)*width)
		wg.Add(1)
		go func() {
			defer wg.Done()
			run(lo, hi)
		}()
	}
	wg.Wait()
}

func publish(ctx context.Context, q *tammar.DistributedClient, mode string, batch []tammar.Event) {
	if mode == "bulk" {
		n, err := q.PublishEvents(ctx, 1, batch, 0)
		check(err)
		if n != len(batch) {
			panic("incomplete publish")
		}
		return
	}
	send := func(event tammar.Event) {
		ok, err := q.PublishEvent(ctx, 1, event, 0)
		check(err)
		if !ok {
			panic("unexpected duplicate")
		}
	}
	if mode == "single" || mode == "fast" || mode == "split" {
		send(batch[0])
		return
	}
	var wg sync.WaitGroup
	for _, event := range batch {
		wg.Add(1)
		go func() {
			defer wg.Done()
			send(event)
		}()
	}
	wg.Wait()
}

func main() {
	ctx := context.Background()
	scheduled := os.Getenv("SCHED") == "1"
	sub := os.Getenv("ROLE") == "sub"
	mode := os.Getenv("MODE")
	width, count, rounds := number("WIDTH"), number("N"), number("ROUNDS")
	concurrency := 1
	if os.Getenv("CONCURRENCY") != "" {
		concurrency = number("CONCURRENCY")
	}
	shards := strings.Split(os.Getenv("SHARDS"), ",")
	shard := 0
	if os.Getenv("INDEX") != "" {
		var err error
		shard, err = strconv.Atoi(os.Getenv("INDEX"))
		check(err)
	}
	if shard < 0 || shard >= len(shards) || (mode == "single" || mode == "fast" || mode == "split") && width != 1 {
		panic("invalid shard or width")
	}
	events := load(shard, width+count*rounds, number("SIZE"), scheduled)
	var ids map[string]int
	var seen []atomic.Bool
	if sub {
		ids = make(map[string]int, len(events))
		seen = make([]atomic.Bool, len(events))
		for i, event := range events {
			ids[event.ID] = i
		}
		if len(ids) != len(events) {
			panic("repeated input ID")
		}
	}

	opts := tammar.Object{}
	grace := int64(60000)
	switch mode {
	case "fast", "split":
		grace = 0
		opts["autoBatch"], opts["fastSingle"] = false, true
	case "single":
		opts["autoBatch"] = false
	case "auto":
		opts["autoBatch"] = tammar.Object{"maxItems": width, "maxWaitMs": 2}
	case "bulk":
	default:
		panic("unknown mode")
	}
	config := tammar.DistributedOptions{
		Shards: shards, Namespace: os.Getenv("NS"),
		MaintenanceIntervalMS: new(int), CompletionGraceMS: &grace, Extra: opts,
	}
	if sub && len(shards) > 1 {
		config.ReadShard = &shard
	}
	q, err := tammar.OpenDistributed(ctx, config)
	check(err)
	defer q.Close()
	if sub && shard == 0 {
		_, err = q.CreateConsumerGroup(ctx, 1, "bench", tammar.ConsumerOptions{})
		check(err)
	}
	check(q.Warmup(ctx))
	readOptions := tammar.ReadOptions{Scheduled: scheduled}
	input := bufio.NewScanner(os.Stdin)
	fmt.Println("READY")
	for start, end := 0, width; end <= len(events); start, end = end, end+count {
		if !input.Scan() || input.Text() != "GO" {
			panic("missing start signal")
		}
		var delivered atomic.Int64
		parallel(start, end, width, concurrency, func(lo, hi int) {
			if !sub {
				for i := lo; i < hi; i += width {
					publish(ctx, q, mode, events[i:min(i+width, hi)])
				}
				return
			}
			verify := func(id, kind string, payload []byte, at time.Time) {
				i, ok := ids[id]
				if !ok || i < start || i >= end || kind != "job" ||
					!at.Equal(events[i].ScheduledAt) || !bytes.Equal(payload, events[i].Payload) {
					panic("invalid delivery " + id)
				}
				if seen[i].Swap(true) {
					panic("repeated delivery " + id)
				}
			}
			if mode == "fast" {
				// A final ACK can also claim another stream's next item.
				var previous *string
				for previous != nil || delivered.Load() < int64(end-start) {
					turn, err := q.TurnEvent(ctx, 1, "bench", previous, readOptions)
					check(err)
					if turn["acknowledged"] != (previous != nil) {
						panic("incomplete turn")
					}
					previous = nil
					if turn["event"] != nil {
						row := turn["event"].(tammar.Object)
						verify(row["eventId"].(string), row["type"].(string), row["payload"].([]byte), row["scheduledAt"].(time.Time))
						receipt := row["receipt"].(string)
						if receipt == "" {
							panic("missing receipt")
						}
						previous = &receipt
						delivered.Add(1)
					}
				}
				return
			}
			receipts := make([]string, width)
			for left := hi - lo; left > 0; {
				rows, err := q.ConsumeEvents(ctx, 1, "bench", min(width, left), readOptions)
				check(err)
				if len(rows) == 0 {
					continue
				}
				for j, row := range rows {
					verify(row.ID, row.Type, row.Payload, row.ScheduledAt)
					receipts[j] = row.Receipt
				}
				n, err := q.AckEvents(ctx, 1, "bench", receipts[:len(rows)])
				check(err)
				if n != len(rows) {
					panic("incomplete ACK")
				}
				left -= n
			}
		})
		fmt.Println("DONE")
	}
}
