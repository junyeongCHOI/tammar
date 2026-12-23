// Package tammar provides direct and distributed Tammar queue clients.
package tammar

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/junyeongCHOI/tammar/sdk/internal/protocol"
	"github.com/valkey-io/valkey-go"
)

var (
	script           = valkey.NewLuaScript(protocol.Events())
	namespacePattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,96}$`)
	serverless       = regexp.MustCompile(`(?i)\.serverless\.[^.]+\.cache\.amazonaws\.com(\.cn)?\.?$`)
	errReply         = errors.New("tammar: invalid Valkey reply")
	// ErrUnknownOutcome means the operation may have run. Reconcile before retrying.
	ErrUnknownOutcome = errors.New("tammar: unknown operation outcome")
)

type Options struct {
	RequireAOF                         bool
	ConnectTimeoutMS, CommandTimeoutMS int
	CA                                 []byte
	URL                                string
	Namespace                          string
	CompletionGraceMS                  *int64 // nil keeps completed IDs for one minute.
	Cluster                            bool
	PersistentHistory                  bool
	DisableCompression                 bool
}

// Client reuses connections and is safe for concurrent calls.
type Client struct {
	db                valkey.Client
	events, control   []string
	grace             int64
	persist, compress bool
	partial           atomic.Pointer[partialFrames]
	distributed       *DistributedClient
	declared          *declaredGroups
	index             int
	prefix            string
	dispatch          bool
	offerAfter        atomic.Int64 // Single publishes skip the compact route until this time on the process clock.
	ordinary          atomic.Bool  // The last compact read found ordinary records.
	idle              backoff
}

func Open(o Options) (*Client, error) {
	if o.Namespace == "" {
		o.Namespace = "default"
	}
	if !namespacePattern.MatchString(o.Namespace) {
		return nil, errors.New("tammar: invalid namespace")
	}
	grace := int64(60000)
	if o.CompletionGraceMS != nil {
		grace = *o.CompletionGraceMS
	}
	if grace < 0 || grace > 31536000000 {
		return nil, errors.New("tammar: invalid completion grace")
	}
	if o.URL == "" {
		o.URL = "redis://127.0.0.1:6379"
	}
	u, err := url.Parse(o.URL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "redis" && u.Scheme != "rediss") ||
		(u.Path != "" && u.Path != "/" && u.Path != "/0") || strings.ContainsAny(o.URL, "\\ \t\n\r?#") {
		return nil, errors.New("tammar: expected redis:// or rediss:// on database 0")
	}
	port := u.Port()
	if port == "" {
		port = "6379"
	}
	if p, e := strconv.ParseUint(port, 10, 16); e != nil || p == 0 {
		return nil, errors.New("tammar: invalid port")
	}
	if serverless.MatchString(u.Hostname()) && (u.Scheme != "rediss" || port != "6379" || !o.Cluster) {
		return nil, errors.New("tammar: Serverless requires cluster mode and TLS on port 6379")
	}
	opts := valkey.ClientOption{
		InitAddress:  []string{net.JoinHostPort(u.Hostname(), port)},
		DisableCache: true, DisableRetry: true, AlwaysRESP2: true,
		ForceSingleClient: !o.Cluster, PipelineMultiplex: -1, RingScaleEachConn: 8,
		ReadBufferEachConn: 65536, WriteBufferEachConn: 65536,
		ConnWriteTimeout: 10 * time.Second,
	}
	if u.User != nil {
		opts.Username = u.User.Username()
		opts.Password, _ = u.User.Password()
	}
	if u.Scheme == "rediss" {
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: u.Hostname()}
	}
	if err := connectionOptions(o, &opts); err != nil {
		return nil, err
	}
	db, err := valkey.NewClient(opts)
	if err != nil {
		return nil, err
	}
	link := &pipeline{Client: db}
	if !o.Cluster {
		link.open = func() (valkey.Client, error) { return valkey.NewClient(opts) }
	}
	q := &Client{db: link, grace: grace, persist: o.Cluster || o.PersistentHistory, compress: !o.DisableCompression}
	q.setKeys("{tammar:"+o.Namespace+"}:", false)
	q.declared = &declaredGroups{call: q.send, configs: map[groupID]params{}}
	return q, nil
}

// pipeline hides deadlines from the driver, which closes the connection when one passes and so
// fails the calls queued behind it. An expired call leaves its reply behind instead.
// It also leaves a demoted primary, which keeps its connections but refuses every write.
type pipeline struct {
	valkey.Client
	open   func() (valkey.Client, error) // nil for a cluster, whose driver follows redirections.
	next   atomic.Pointer[valkey.Client] // Replaces Client once set.
	mu     sync.Mutex
	opened time.Time
	closed bool
}

type endless struct{ context.Context }

func (endless) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *pipeline) current() valkey.Client {
	if next := c.next.Load(); next != nil {
		return *next
	}
	return c.Client
}

func (c *pipeline) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if _, ok := ctx.Deadline(); ok {
		ctx = endless{ctx}
	}
	db := c.current()
	result := db.Do(ctx, cmd)
	if err := result.Error(); err != nil && c.open != nil && strings.HasPrefix(err.Error(), "READONLY ") {
		go c.reopen(db)
	}
	return result
}

func (c *pipeline) reopen(refused valkey.Client) {
	if !c.mu.TryLock() {
		return
	}
	defer c.mu.Unlock()
	if c.closed || c.current() != refused || time.Since(c.opened) < time.Second {
		return
	}
	c.opened = time.Now()
	db, err := c.open()
	if err != nil {
		return // The next refused write tries again.
	}
	c.next.Store(&db)
	// Calls that already chose the old connection still use it.
	time.AfterFunc(time.Second, refused.Close)
}

func (c *pipeline) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.current().Close()
}

func (q *Client) setKeys(prefix string, dispatch bool) {
	q.prefix, q.dispatch = prefix, dispatch
	q.control = nil
	for _, key := range []string{
		"state", "bodies", "history", "timers", "groups", "subscriptions", "ready", "dead",
		"groupTimers", "legacy", "legacyTimers", "legacyBodies", "legacyHistory", "members",
	} {
		q.control = append(q.control, prefix+key)
	}
	if dispatch {
		q.control = append(q.control, prefix+"dueLanes")
	}
	q.control = append(q.control, prefix+"single", prefix+"fifo")
	q.events = append(q.control[:8:8], q.control[14:]...)
}

func (q *Client) Close() { q.db.Close(); q.partial.Store(nil) }

type params map[string]any
type message = valkey.ValkeyMessage

var errAssignmentLost = errors.New("tammar: read shard no longer assigned")

// Check after acquiring a dispatch slot and again if a missing script
// requires EVAL. A rejected command has not run, so its ACK remains routable.
type pollingClient struct {
	valkey.Client
	node *Client
	lost bool
}

func (c *pollingClient) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if !slices.Contains(c.node.distributed.assigned(), c.node.index) {
		c.lost = true
		return valkey.ValkeyResult{}
	}
	return c.Client.Do(ctx, cmd)
}

func (q *Client) exec(ctx context.Context, program *valkey.Lua, keys, args []string, poll bool) (message, error) {
	if q.distributed != nil {
		select {
		case q.distributed.slots <- struct{}{}:
			defer func() { <-q.distributed.slots }()
		case <-ctx.Done():
			return message{}, ctx.Err()
		}
	}
	var result valkey.ValkeyResult
	if poll {
		c := &pollingClient{Client: q.db, node: q}
		result = program.Exec(ctx, c, keys, args)
		if c.lost {
			return message{}, errAssignmentLost
		}
	} else {
		result = program.Exec(ctx, q.db, keys, args)
	}
	if err := result.NonValkeyError(); err != nil {
		return message{}, fmt.Errorf("%w: %w", ErrUnknownOutcome, err)
	}
	return result.ToMessage()
}

func (q *Client) call(ctx context.Context, op string, p params, bodies ...string) (message, error) {
	m, err := q.send(ctx, op, p, bodies...)
	if err == nil {
		switch op {
		case "e:create", "e:filters", "e:rate", "e:pause", "g:deleteConsumer":
			q.declared.note(ctx, op, p)
		}
	}
	return m, err
}

func (q *Client) send(ctx context.Context, op string, p params, bodies ...string) (message, error) {
	if err := ctx.Err(); err != nil {
		return message{}, err
	}
	if q.distributed != nil && q.distributed.layout != "" {
		switch op {
		case "g:retention", "g:delete", "g:deleteQuota", "g:deleteConsumer", "g:lane", "g:quota", "g:quotas", "g:create", "g:rate", "g:state", "g:scale", "g:delay", "g:groups", "g:attach", "g:detach", "e:create", "e:pause", "e:rate", "e:filters":
			return q.distributed.change(ctx, op, p)
		}
	}
	return q.run(ctx, op, p, nil, bodies...)
}

// The customers with work, ordered by the cost served so far, and their positions.
var fairIndexes = []string{"fair", "fairKeys"}

func (q *Client) run(ctx context.Context, op string, p params, indexes []string, bodies ...string) (message, error) {
	keys := q.events
	if op == "e:stats" || !strings.HasPrefix(op, "e:") {
		keys = q.control
	}
	if p["fair"] != nil && p["fair"] != false {
		indexes = fairIndexes
	}
	if len(indexes) > 0 {
		keys = append([]string(nil), q.control[:14]...)
		for _, k := range indexes {
			keys = append(keys, q.prefix+k)
		}
		keys = append(keys, q.control[14:]...)
	}
	sharded := q.distributed != nil && q.distributed.layout != ""
	program := script
	if strings.HasPrefix(op, "l:") {
		program = legacyScript
	}
	if sharded {
		p["layout"] = q.distributed.layout
		p["shardIndex"] = q.index
		program = shardScript
		if strings.HasPrefix(op, "l:") {
			program = shardLegacyScript
		}
	}
	if q.dispatch {
		p["dispatch"] = true
	}
	if q.persist {
		p["persist"] = true
	}
	switch op {
	case "e:publish", "e:pack", "l:put", "e:restore":
		p["grace"] = q.grace
	case "e:pause", "e:rate", "g:state", "g:rate", "g:detach", "g:groups", "g:quotas":
		p["change"] = uuid.NewString()
	}

	args := make([]string, 2+len(bodies))
	args[0] = op
	copy(args[2:], bodies)
	poll, resent := false, false
	if sharded && q.distributed.opts.WorkerGroup != "" {
		switch op {
		case "e:claim", "e:pages", "e:ready", "e:dispatch", "e:joint", "l:get":
			poll = p["limit"] != 0
		}
	}
	for attempt := 0; attempt < 32; attempt++ {
		b, err := json.Marshal(p)
		if err != nil {
			return message{}, err
		}
		args[1] = valkey.BinaryString(b)
		m, err := q.exec(ctx, program, keys, args, poll)
		if err == errAssignmentLost && (p["previous"] != nil || p["prev"] != nil) {
			p["limit"], poll = 0, false
			continue
		}
		if err != nil && !resent && q.declared.recover(ctx, err) {
			resent = true
			continue
		}
		if sharded && lostShard(err) {
			if e := q.distributed.repair(ctx); e != nil {
				return message{}, errors.Join(err, e)
			}
			continue
		}
		if !sharded || err != nil || !m.IsInt64() {
			return m, err
		}
		code, _ := m.AsInt64()
		switch code {
		case -8:
			if _, err = q.distributed.change(ctx, "", nil); err != nil {
				return message{}, err
			}
			continue
		case -10:
			select {
			case <-ctx.Done():
				return message{}, ctx.Err()
			case <-time.After(2 * time.Millisecond):
			}
		case -7:
			credit := params{"lane": p["lane"], "target": q.index, "chunk": q.distributed.opts.QuotaBatchSize, "required": p["limit"]}
			if p["name"] != nil {
				credit["name"] = p["name"]
			}
			groups, _ := p["groups"].([]string)
			if op == "e:joint" {
				credit["groups"] = groups
			}
			if op == "e:claim" {
				credit["scheduled"] = p["scheduled"]
			}
			for pass := 0; pass < max(1, len(groups)); pass++ {
				v, e := q.distributed.change(ctx, "m:credit", credit)
				if e != nil {
					return message{}, e
				}
				value, _ := v.ToString()
				if value == "recheck" {
					credit["rechecked"] = true
					pass--
					if attempt > 1 {
						return message{}, errReply
					}
					attempt++
					continue
				}
				if value != "more" {
					break
				}
			}
		default:
			return m, nil
		}
		p["rebalanced"] = true
		for _, k := range []string{"previous", "prev", "pages", "expected"} {
			delete(p, k)
		}
		if op == "e:claim" {
			delete(p, "ids")
		}
	}
	return message{}, errors.New("tammar: shard change did not converge")
}
func (q *Client) count(ctx context.Context, op string, p params) (int, error) {
	m, err := q.call(ctx, op, p)
	if err != nil {
		return 0, err
	}
	n, err := m.AsInt64()
	if err != nil || n < 0 || n > 50000 {
		return 0, errReply
	}
	return int(n), nil
}

func decimal(x int64) string { return strconv.FormatInt(x, 10) }
func validCount(n int) bool  { return n >= 1 && n <= 1000 }
