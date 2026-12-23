package tammar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

var errClosed = errors.New("tammar: client closed")

// change applies an edit, or finishes a pending one without op. A lost shard returns first.
func (q *DistributedClient) change(ctx context.Context, op string, p params) (message, error) {
	var request Object
	if op != "" {
		request = Object{"id": uuid.NewString(), "op": op, "params": p}
	}
	resent := false
	for attempt := 1; ; attempt++ {
		m, err := q.revise(ctx, request)
		if err != nil && request != nil && !resent && q.nodes[0].declared.recover(ctx, err) {
			resent = true
			continue
		}
		if err == nil || attempt == 32 || !lostShard(err) {
			return m, err
		}
		if e := q.repair(ctx); e != nil {
			return message{}, errors.Join(err, e)
		}
	}
}

// Every change is journaled at the coordinator before applying the shard steps.
func (q *DistributedClient) revise(ctx context.Context, request Object) (message, error) {
	q.plan.Lock()
	defer q.plan.Unlock()
	state := Object{"size": len(q.nodes), "rotate": q.opts.NamespaceSlots, "layout": q.layout}
	if request != nil {
		state["request"] = request
	}
	b, err := json.Marshal(state)
	if err != nil {
		return message{}, err
	}
	args := []string{valkey.BinaryString(b)}
	primary := q.nodes[0]
	for round := 0; round < 1024; round++ {
		rows, err := planScript.Exec(ctx, primary.db, primary.control[4:5], args).ToArray()
		if err != nil {
			return message{}, fmt.Errorf("%w: %w", ErrUnknownOutcome, err)
		}
		if len(rows) < 2 {
			return message{}, errReply
		}
		status, _ := rows[0].ToString()
		if status == "done" {
			return rows[1], nil
		}
		if status != "run" || (len(rows)-2)%3 != 0 {
			return message{}, errReply
		}
		args = make([]string, 1+(len(rows)-2)/3)
		args[0], err = rows[1].ToString()
		if err != nil {
			return message{}, errReply
		}
		_, err = scatter(len(args)-1, func(i int) (int, error) {
			j := 2 + i*3
			ix, e := rows[j].AsInt64()
			if e != nil || ix < 0 || ix >= int64(len(q.nodes)) {
				return 0, errReply
			}
			op, e := rows[j+1].ToString()
			if e != nil {
				return 0, e
			}
			raw, e := rows[j+2].ToString()
			if e != nil {
				return 0, e
			}
			c := q.nodes[ix]
			m, e := shardScript.Exec(ctx, c.db, c.control, []string{op, raw}).ToMessage()
			if e != nil {
				return 0, e
			}
			if m.IsInt64() {
				n, _ := m.AsInt64()
				args[i+1] = decimal(n)
			} else if !m.IsNil() {
				args[i+1], e = m.ToString()
			}
			return 0, e
		})
		if err != nil {
			return message{}, err
		}
	}
	return message{}, errLayout
}

func scatter(n int, run func(int) (int, error)) (int, error) {
	if n == 1 {
		return run(0)
	}
	var wg sync.WaitGroup
	counts := make([]int, n)
	faults := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); counts[i], faults[i] = run(i) }()
	}
	wg.Wait()
	sum := 0
	for i, v := range counts {
		sum += v
		if faults[i] != nil {
			faults[i] = fmt.Errorf("%w: partition %d: %w", ErrUnknownOutcome, i, faults[i])
		}
	}
	return sum, errors.Join(faults...)
}
