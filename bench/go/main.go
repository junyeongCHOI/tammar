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

func load(count, size int, scheduled bool) []tammar.Event {
	f, err := os.Open("/input/jobs0.bin")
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
	if mode == "single" {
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
	events := load(width+count*rounds, number("SIZE"), scheduled)
	ids := make(map[string]int)
	if sub {
		for i, event := range events {
			ids[event.ID] = i
		}
		if len(ids) != len(events) {
			panic("repeated input ID")
		}
	}

	opts := tammar.Object{}
	switch mode {
	case "single":
		opts["autoBatch"] = false
	case "auto":
		opts["autoBatch"] = tammar.Object{"maxItems": 64, "maxWaitMs": 2}
	case "bulk":
	default:
		panic("unknown mode")
	}
	grace := int64(60000)
	q, err := tammar.OpenDistributed(ctx, tammar.DistributedOptions{
		Shards: strings.Split(os.Getenv("SHARDS"), ","), Namespace: os.Getenv("NS"),
		MaintenanceIntervalMS: new(int), CompletionGraceMS: &grace, Extra: opts,
	})
	check(err)
	defer q.Close()
	if sub {
		_, err = q.CreateConsumerGroup(ctx, 1, "bench", tammar.ConsumerOptions{})
		check(err)
	}
	check(q.Warmup(ctx))
	input := bufio.NewScanner(os.Stdin)
	receipts := make([]string, width)
	fmt.Println("READY")
	for start, end := 0, width; end <= len(events); start, end = end, end+count {
		if !input.Scan() || input.Text() != "GO" {
			panic("missing start signal")
		}
		if sub {
			for left := end - start; left > 0; {
				rows, err := q.ConsumeEvents(ctx, 1, "bench", min(width, left), tammar.ReadOptions{Scheduled: scheduled})
				check(err)
				if len(rows) == 0 {
					continue
				}
				for j, row := range rows {
					i, ok := ids[row.ID]
					if !ok || i < start || i >= end || row.Type != "job" ||
						!row.ScheduledAt.Equal(events[i].ScheduledAt) || !bytes.Equal(row.Payload, events[i].Payload) {
						panic("invalid delivery " + row.ID)
					}
					delete(ids, row.ID)
					receipts[j] = row.Receipt
				}
				n, err := q.AckEvents(ctx, 1, "bench", receipts[:len(rows)])
				check(err)
				if n != len(rows) {
					panic("incomplete ACK")
				}
				left -= n
			}
		} else {
			for i := start; i < end; i += width {
				publish(ctx, q, mode, events[i:min(i+width, end)])
			}
		}
		fmt.Println("DONE")
	}
}
