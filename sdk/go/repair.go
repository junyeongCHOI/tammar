package tammar

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

// Every script refuses a shard without a gate, so a copy stays invisible until its last call opens the gate.
// A lapsed copy starts again from an empty configuration.
const repairProgram = `
local call=redis.call
local G=KEYS[1]
local op,token=ARGV[1],ARGV[2]
local clock=call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
if op=='read' then
    return {now,call('HGETALL',G),call('HGETALL',KEYS[2]),call('ZRANGE',KEYS[3],0,-1,'WITHSCORES'),
        call('ZRANGE',KEYS[4],0,-1,'WITHSCORES')}
end
if call('HEXISTS',G,'#gate')==1 then return 1 end
local holder,expiry=string.match(call('HGET',G,'#repair') or '','^(.*)|(%d+)$')
if holder~=token then
    if (holder and tonumber(expiry)>now) or op=='put' or op=='open' then return 0 end
    if holder or op=='lock' then call('DEL',unpack(KEYS)) end
end
-- A no-op delete lets a full server take the copy back, as every edit does.
call('HDEL',G,'')
if op=='open' or op=='create' then
    call('HSET',G,unpack(ARGV,3))
    call('HDEL',G,'#repair')
    return 1
end
call('HSET',G,'#repair',token..'|'..now+5000)
if op=='put' then call(ARGV[4],KEYS[tonumber(ARGV[3])],unpack(ARGV,5)) end
return 2
`

var repairScript = valkey.NewLuaScript(repairProgram)

const (
	copyRetry = iota // Another client holds the copy, or the donor moved on.
	copyDone
	copyHeld
)

// lostShard reports that a script refused the call before any effect because the shard has no
// configuration. The planner cannot tell a missing one from a mismatch, which repair does.
func lostShard(err error) bool {
	var e *valkey.ValkeyError
	return errors.As(err, &e) && (e.Error() == "missing shard configuration" || strings.Contains(e.Error(), "Shard topology mismatch"))
}

type repairing struct {
	mu     sync.Mutex
	active *repairCall
}

type repairCall struct {
	done chan struct{}
	err  error
}

// repair restores lost shards once for all callers. Each sends its refused call again.
func (q *DistributedClient) repair(ctx context.Context) error {
	r := &q.repairs
	r.mu.Lock()
	call := r.active
	if call == nil {
		call = &repairCall{done: make(chan struct{})}
		r.active = call
		go func() {
			// One caller's deadline must not stop the others.
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			call.err = q.initialize(ctx)
			r.mu.Lock()
			r.active = nil
			r.mu.Unlock()
			close(call.done)
		}()
	}
	r.mu.Unlock()
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// revision is a shard's configuration state.
type revision struct {
	active, pending         bool
	done, seq               string
	latest, applied, ticket int64
}

// revisions returns nil for a shard without a configuration.
func (q *DistributedClient) revisions(ctx context.Context) ([]*revision, error) {
	rows := make([]*revision, len(q.nodes))
	return rows, together(len(rows), func(i int) (err error) {
		rows[i], err = q.nodes[i].revision(ctx)
		return err
	})
}

func (q *Client) revision(ctx context.Context) (*revision, error) {
	layout := q.distributed.layout
	v, err := q.db.Do(ctx, q.db.B().Hmget().Key(q.control[4]).
		Field("#gate", "#done", "#seq", "#request", "#ticket", "#applied").Build()).ToArray()
	if err != nil {
		return nil, err
	}
	if len(v) != 6 {
		return nil, errReply
	}
	if v[0].IsNil() {
		return nil, nil
	}
	text := func(i int) string { s, _ := v[i].ToString(); return s }
	count := func(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
	gate := text(0)
	if _, err := strconv.ParseUint(gate, 10, 64); err != nil && gate != layout {
		return nil, errLayout
	}
	row := &revision{active: gate == layout, pending: !v[3].IsNil(), done: cmp.Or(text(1), "0"), seq: cmp.Or(text(2), "0"), applied: count(text(5)), ticket: count(text(4))}
	row.latest = max(count(row.done), count(gate))
	return row, nil
}

// manifests reads the namespace's layout from each endpoint, storing the given value if there is none.
func (q *DistributedClient) manifests(ctx context.Context, value string) ([]string, error) {
	key := "{tammar:" + q.opts.Namespace + "}:layout"
	found := make([]string, len(q.pools))
	return found, together(len(found), func(i int) error {
		db := q.pools[i].db
		if value != "" {
			if err := db.Do(ctx, db.B().Set().Key(key).Value(value).Nx().Build()).Error(); err != nil && !valkey.IsValkeyNil(err) {
				return err
			}
		}
		v, err := db.Do(ctx, db.B().Get().Key(key).Build()).ToString()
		if valkey.IsValkeyNil(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if v != q.layout && v != "+"+q.layout {
			return errLayout
		}
		found[i] = v
		if value == q.layout && v != value {
			return db.Do(ctx, db.B().Set().Key(key).Value(value).Build()).Error()
		}
		return nil
	})
}

// initialize opens the layout. Data loss can take some shards and leave others. Only a
// namespace without any configuration starts empty.
func (q *DistributedClient) initialize(ctx context.Context) error {
	layouts, err := q.manifests(ctx, "")
	if err != nil {
		return err
	}
	rows, err := q.revisions(ctx)
	if err != nil {
		return err
	}
	if slices.Contains(rows, nil) {
		if !slices.ContainsFunc(rows, func(r *revision) bool { return r != nil }) {
			// Older clients create missing shards while the layout is marked as unfinished.
			if _, err := q.manifests(ctx, "+"+q.layout); err != nil {
				return err
			}
		}
		if err := q.restoreShards(ctx, rows); err != nil {
			return err
		}
		if rows, err = q.revisions(ctx); err != nil {
			return err
		}
	}
	if slices.ContainsFunc(layouts, func(v string) bool { return v != q.layout }) {
		if _, err := q.manifests(ctx, q.layout); err != nil {
			return err
		}
	}
	for range 16 {
		if slices.Contains(rows, nil) {
			return errLayout
		}
		if !slices.ContainsFunc(rows, func(r *revision) bool { return r.pending || !r.active || r.done != rows[0].seq }) {
			return nil
		}
		if _, err := q.revise(ctx, nil); err != nil {
			return err
		}
		if rows, err = q.revisions(ctx); err != nil {
			return err
		}
	}
	return errLayout
}

// restoreShards gives every lost shard the configuration of a surviving one. A namespace
// without any starts empty.
func (q *DistributedClient) restoreShards(ctx context.Context, rows []*revision) error {
	donor := slices.IndexFunc(rows, func(r *revision) bool { return r != nil })
	var primary []string
	if donor > 0 {
		// The primary's request went with it. Its peers can close the edit if all or none of them applied it.
		latest, ticket, applied, alive := int64(0), int64(0), 0, 0
		for _, row := range rows {
			if row != nil {
				latest, ticket = max(latest, row.latest), max(ticket, row.ticket)
				alive++
			}
		}
		for _, row := range rows {
			if row != nil && row.applied == latest {
				applied++
			}
		}
		if applied != 0 && applied != alive {
			return fmt.Errorf("%w: revisions diverged, restore a consistent snapshot", errLayout)
		}
		rev := decimal(latest)
		if err := together(len(rows), func(i int) error {
			if row := rows[i]; row == nil || row.active && row.done == rev {
				return nil
			}
			body, _ := json.Marshal(params{"rev": rev, "layout": q.layout, "shardIndex": i})
			for _, op := range []string{"m:hold", "m:release"} {
				if _, err := q.nodes[i].exec(ctx, shardScript, q.nodes[i].control, []string{op, string(body)}, false); err != nil && !valkey.IsValkeyNil(err) {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		// Skip tickets that a transfer interrupted by the loss may still use.
		primary = []string{"#seq", rev, "#transferSeq", decimal(ticket + 1000)}
	}
	return together(len(rows), func(i int) error {
		if rows[i] != nil {
			return nil
		}
		token := uuid.NewString()
		var extra []string
		if i == 0 {
			extra = primary
		}
		for {
			var reply int64
			var err error
			if donor < 0 {
				reply, err = q.nodes[i].configuration(ctx, "create", token, "#gate", q.layout)
			} else {
				reply, err = q.copyShard(ctx, donor, i, token, extra)
			}
			if err != nil || reply == copyDone {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
	})
}

func (q *Client) repairCall(ctx context.Context, args ...string) (message, error) {
	return q.exec(ctx, repairScript, []string{q.control[4], q.control[5], q.control[13], q.control[8]}, args, false)
}

func (q *Client) configuration(ctx context.Context, args ...string) (int64, error) {
	m, err := q.repairCall(ctx, args...)
	if err != nil {
		return 0, err
	}
	return m.AsInt64()
}

// sharedField selects what every shard stores alike, besides the state of the donor's last revision.
func sharedField(name string) bool {
	if !strings.HasPrefix(name, "#") {
		return true
	}
	return slices.ContainsFunc([]string{"#publishEpoch", "#policy", "#fair", "#retention:"}, func(p string) bool { return strings.HasPrefix(name, p) })
}

func (q *DistributedClient) copyShard(ctx context.Context, from, to int, token string, extra []string) (int64, error) {
	source, target := q.nodes[from], q.nodes[to]
	if locked, err := target.configuration(ctx, "lock", token); err != nil || locked != copyHeld {
		return locked, err
	}
	m, err := source.repairCall(ctx, "read", token)
	if err != nil {
		return 0, err
	}
	reply, err := m.ToArray()
	if err != nil || len(reply) != 5 {
		return 0, errReply
	}
	now, err := reply[0].AsInt64()
	if err != nil {
		return 0, err
	}
	var rows [4][]string // Groups, subscriptions, members and group timers.
	for i := range rows {
		if rows[i], err = reply[i+1].AsStrSlice(); err != nil {
			return 0, err
		}
	}
	groups, subscriptions := rows[0], rows[1]
	names := map[string]string{}
	for i := 0; i+1 < len(subscriptions); i += 2 {
		if strings.HasPrefix(subscriptions[i], "n:") {
			names[subscriptions[i+1]] = subscriptions[i]
		}
	}
	policy := func(raw, name string) (string, error) { return q.movePolicy(raw, name, now, from, to) }
	state := map[string]string{}
	var fields []string
	for i := 0; i+1 < len(groups); i += 2 {
		name, value := groups[i], groups[i+1]
		switch name {
		case "#gate", "#done", "#applied", "#reply", "#snapshot": // The copy continues an unfinished revision.
			state[name] = value
			continue
		}
		if !sharedField(name) {
			continue
		}
		if strings.HasPrefix(name, "q") {
			if value, err = policy(value, name); err != nil {
				return 0, err
			}
		}
		fields = append(fields, name, value)
	}
	for i := 0; i+1 < len(subscriptions); i += 2 {
		if id, ok := strings.CutPrefix(subscriptions[i], "g:"); ok {
			if subscriptions[i+1], err = policy(subscriptions[i+1], names[id]); err != nil {
				return 0, err
			}
		}
	}
	// The server returns a member before its score. ZADD takes the score first.
	for _, pairs := range rows[2:] {
		for i := 0; i+1 < len(pairs); i += 2 {
			pairs[i], pairs[i+1] = pairs[i+1], pairs[i]
		}
	}
	rows[0] = fields
	for i, values := range rows {
		command := "HSET"
		if i > 1 {
			command = "ZADD"
		}
		for part := range slices.Chunk(values, 1000) {
			reply, err := target.configuration(ctx, append([]string{"put", token, strconv.Itoa(i + 1), command}, part...)...)
			if err != nil || reply != copyHeld {
				return reply, err
			}
		}
	}
	// Peers can finish a revision that they all applied without another release here, so open the copy at once.
	// Gate zero only fences a payment, and the copy starts without credit.
	gate, done := state["#gate"], cmp.Or(state["#done"], "0")
	if gate == "0" {
		state["#gate"] = q.layout
	} else if gate != q.layout && gate == state["#applied"] {
		state["#gate"], state["#done"] = q.layout, gate
	}
	// Start again if the donor moved on during the copy.
	current, err := source.revision(ctx)
	if err != nil {
		return 0, err
	}
	if current == nil || current.done != done || current.active != (gate == q.layout) {
		return copyRetry, nil
	}
	args := append([]string{"open", token}, extra...)
	for name, value := range state {
		args = append(args, name, value)
	}
	return target.configuration(ctx, args...)
}

// movePolicy adapts a rate limit to another shard. The lost shard may have spent its share of
// this window, so leave it nothing until it borrows or a new window starts.
func (q *DistributedClient) movePolicy(raw, name string, now int64, from, to int) (string, error) {
	p := map[string]any{}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&p); err != nil {
		return "", errReply
	}
	delete(p, "exhausted")
	delete(p, "growth")
	delete(p, "jointMax")
	if p["used"] != nil {
		p["used"] = "0"
	}
	size, capacity := len(q.nodes), str(p["capacity"])
	number := func(key string) (int64, error) { n, _ := p[key].(json.Number); return n.Int64() }
	if capacity != "" {
		seconds, err := number("seconds")
		if err != nil || seconds < 1 {
			return "", errReply
		}
		p["start"], p["credit"] = now-now%(seconds*1000), "0"
	}
	if p["fairBase"] != nil {
		shard, err := number("fairShard")
		if err != nil {
			return "", errReply
		}
		p["fairShard"] = (int(shard) + to - from + size) % size
	} else if capacity != "" {
		total, err := strconv.ParseUint(capacity, 10, 64)
		if err != nil {
			return "", errReply
		}
		offset := 0
		if q.opts.NamespaceSlots && name != "" {
			hash := sha1.Sum([]byte(name))
			offset = int(be.Uint32(hash[:]) % uint32(size))
		}
		share, index := total/uint64(size), uint64((to+size-offset)%size)
		if index < total%uint64(size) {
			share++
		}
		p["slice"] = strconv.FormatUint(share, 10)
	}
	var out bytes.Buffer
	e := json.NewEncoder(&out)
	e.SetEscapeHTML(false)
	if err := e.Encode(p); err != nil {
		return "", err
	}
	return strings.TrimSpace(out.String()), nil
}

// together runs every task and returns the first error.
func together(n int, run func(int) error) error {
	errs := make([]error, n)
	var wait sync.WaitGroup
	for i := range n {
		wait.Add(1)
		go func() {
			defer wait.Done()
			errs[i] = run(i)
		}()
	}
	wait.Wait()
	return errors.Join(errs...)
}
