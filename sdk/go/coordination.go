package tammar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

var errClosed = errors.New("tammar: client closed")

func (q *DistributedClient) initialize(ctx context.Context) error {
	key := "{tammar:" + q.opts.Namespace + "}:layout"
	active, missing := false, false
	check := func(start bool) error {
		for _, c := range q.pools {
			db := c.db
			if start {
				err := db.Do(ctx, db.B().Set().Key(key).Value("+"+q.layout).Nx().Build()).Error()
				if err != nil && !valkey.IsValkeyNil(err) {
					return err
				}
			}
			v, err := db.Do(ctx, db.B().Get().Key(key).Build()).ToString()
			if valkey.IsValkeyNil(err) {
				missing = true
				continue
			}
			if err != nil {
				return err
			}
			if v != q.layout && v != "+"+q.layout {
				return errLayout
			}
			active = active || v == q.layout
		}
		return nil
	}
	if err := check(false); err != nil {
		return err
	}
	if !active {
		missing = false
		if err := check(true); err != nil {
			return err
		}
	}
	if missing {
		return errLayout
	}
	for pass := 0; pass < 16; pass++ {
		var revision string
		pending := false
		for i, c := range q.nodes {
			db, k := c.db, c.control[4]
			if !active && pass == 0 {
				if err := db.Do(ctx, db.B().Hsetnx().Key(k).Field("#gate").Value(q.layout).Build()).Error(); err != nil {
					return err
				}
			}
			v, err := db.Do(ctx, db.B().Hmget().Key(k).Field("#gate", "#done", "#seq", "#request").Build()).ToArray()
			if err != nil {
				return err
			}
			gate, e := v[0].ToString()
			if e != nil {
				return errLayout
			}
			if gate != q.layout {
				if _, err := strconv.ParseUint(gate, 10, 64); err != nil {
					return errLayout
				}
				pending = true
			}
			if i == 0 {
				revision, _ = v[2].ToString()
			}
			done, _ := v[1].ToString()
			if done != revision || !v[3].IsNil() {
				pending = true
			}
		}
		if !pending {
			for _, c := range q.pools {
				if err := c.db.Do(ctx, c.db.B().Set().Key(key).Value(q.layout).Xx().Build()).Error(); err != nil {
					return err
				}
			}
			return nil
		}
		if _, err := q.change(ctx, "", nil); err != nil {
			return err
		}
	}
	return errLayout
}

// Every change is journaled at the coordinator before applying the shard steps.
func (q *DistributedClient) change(ctx context.Context, op string, p params) (message, error) {
	q.plan.Lock()
	defer q.plan.Unlock()
	state := Object{"size": len(q.nodes), "rotate": q.opts.NamespaceSlots, "layout": q.layout}
	if op != "" {
		state["request"] = Object{"id": uuid.NewString(), "op": op, "params": p}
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
