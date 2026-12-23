package tammar

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/junyeongCHOI/tammar/sdk/internal/protocol"
	"github.com/valkey-io/valkey-go"
)

type Object = map[string]any

type S3Options struct {
	Bucket, Prefix, Region, Endpoint string
	ForcePathStyle                   bool
	BundleBytes, BundleWaitMS        *int
	MaxPageBytes                     int
	TemporaryDirectory               string
}

func transport(o Object, raw, name string, cluster bool) Options {
	ca, _ := o["ca"].([]byte)
	if s, ok := o["ca"].(string); ok {
		ca = []byte(s)
	}
	return Options{URL: raw, Namespace: name, Cluster: cluster, RequireAOF: o["requireAof"] == true, ConnectTimeoutMS: int(num(o["connectTimeoutMs"], 5000)), CommandTimeoutMS: int(num(o["commandTimeoutMs"], 10000)), CA: ca}
}

type DistributedOptions struct {
	URL, Namespace                string
	Shards                        []string
	Cluster, NamespaceSlots       bool
	WorkerGroup                   string
	WorkerLeaseMS, QuotaBatchSize int
	ReadShard                     *int
	CompletionGraceMS             *int64
	MaintenanceIntervalMS         *int
	FanoutGroups                  []string
	S3                            *S3Options
	ArchiveSink                   ArchiveSink
	Persistence                   *PersistenceOptions // nil keeps persistence off.
	Extra                         Object
	MaxInflight                   int
	OnIdleError                   func(error) // nil logs a warning.
}

type DistributedClient struct {
	nodes, pools                               []*Client
	opts                                       DistributedOptions
	layout                                     string
	slots                                      chan struct{}
	active                                     atomic.Pointer[assignment]
	cursor, rotation                           atomic.Uint32
	member, live                               string
	lease                                      time.Duration
	refresh, plan                              sync.Mutex
	repairs                                    repairing
	stop                                       context.CancelFunc
	done                                       chan struct{}
	tasks                                      sync.WaitGroup
	closeOnce                                  sync.Once
	closeErr                                   error
	fence                                      *Client
	fenceTTL                                   int64
	archive                                    retention
	batch                                      publisher
	single                                     singleReadHint
	scans                                      scanPositions
	singleGroups                               string
	buffers                                    sync.Map
	admission                                  sync.Mutex
	pending, used, maxPending, maxPendingBytes int
	codec                                      compression
	persistence                                *persistWorker
}

type assignment struct {
	ids   []int
	until time.Time
}

var (
	memberScript      = valkey.NewLuaScript(protocol.Membership())
	planScript        = valkey.NewLuaScript(protocol.Planner())
	shardScript       = valkey.NewLuaScript(protocol.Sharded())
	legacyScript      = valkey.NewLuaScript(protocol.Legacy())
	shardLegacyScript = valkey.NewLuaScript(protocol.ShardedLegacy())
	errLayout         = errors.New("tammar: missing or inconsistent shard configuration")
)

func OpenDistributed(ctx context.Context, o DistributedOptions) (*DistributedClient, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.Namespace == "" {
		o.Namespace = "default"
	}
	if !namespacePattern.MatchString(o.Namespace) {
		return nil, errInvalid
	}
	settings, err := persistenceSettings(o.Persistence)
	if err != nil {
		return nil, err
	}
	if o.MaxInflight == 0 {
		o.MaxInflight = 128
	}
	if o.QuotaBatchSize == 0 {
		o.QuotaBatchSize = 32768
	}
	if o.URL == "" && o.Extra["connectionString"] != nil {
		o.URL = str(o.Extra["connectionString"])
	}
	for _, key := range []string{"commandTimeoutMs", "connectTimeoutMs"} {
		if v, ok := o.Extra[key]; ok && num(v, 0) < 1 {
			return nil, errInvalid
		}
	}
	for _, key := range []string{"requireAof", "strictFair"} {
		if v, ok := o.Extra[key]; ok {
			if _, ok = v.(bool); !ok {
				return nil, errInvalid
			}
		}
	}
	ms := 500
	if o.MaintenanceIntervalMS != nil {
		ms = *o.MaintenanceIntervalMS
	}
	sharded := o.Shards != nil
	urls := o.Shards
	if !sharded {
		urls = []string{o.URL}
	}
	n := len(urls)
	if n < 1 || n > 256 || sharded && o.URL != "" || o.MaxInflight < 1 || o.MaxInflight > 128 || o.QuotaBatchSize < 1 || o.QuotaBatchSize > 65536 || ms < 0 || ms > 2147483647 {
		return nil, errInvalid
	}
	if o.WorkerGroup != "" {
		if !sharded || o.ReadShard != nil || !utf8.ValidString(o.WorkerGroup) || len(o.WorkerGroup) > 128 || strings.TrimSpace(o.WorkerGroup) == "" {
			return nil, errInvalid
		}
		if o.WorkerLeaseMS == 0 {
			o.WorkerLeaseMS = 6000
		}
		if o.WorkerLeaseMS < 300 || o.WorkerLeaseMS > 300000 {
			return nil, errInvalid
		}
	} else if o.WorkerLeaseMS != 0 {
		return nil, errInvalid
	}
	if len(o.FanoutGroups) > 16 || len(o.FanoutGroups) == 1 {
		return nil, errInvalid
	}
	for i, g := range o.FanoutGroups {
		if !validName(g) {
			return nil, errInvalid
		}
		for _, p := range o.FanoutGroups[:i] {
			if p == g {
				return nil, errInvalid
			}
		}
	}
	if o.Extra["readyFanout"] == true && (len(o.FanoutGroups) < 2 || o.Extra["autoBatch"] == false) {
		return nil, errInvalid
	}
	if n := num(o.Extra["fanoutCoalesceMs"], 0); n < 0 || n > 25 || n > 0 && len(o.FanoutGroups) < 2 {
		return nil, errInvalid
	}
	if o.Extra["compression"] == false && len(o.FanoutGroups) > 0 {
		return nil, errInvalid
	}
	if o.Extra["autoBatch"] == false && len(o.FanoutGroups) > 0 && o.Extra["fastSingle"] == false {
		return nil, errInvalid
	}
	o.FanoutGroups = append([]string(nil), o.FanoutGroups...)
	o.Extra = maps.Clone(o.Extra)
	for k, x := range o.Extra {
		if v, ok := x.(Object); ok {
			o.Extra[k] = maps.Clone(v)
		}
	}

	initial := make([]int, n)
	for i := range initial {
		initial[i] = i
	}
	if o.ReadShard != nil {
		if *o.ReadShard < 0 || *o.ReadShard >= n {
			return nil, errInvalid
		}
		initial = []int{*o.ReadShard}
	}
	bg, cancel := context.WithCancel(context.Background())
	q := &DistributedClient{opts: o, done: make(chan struct{}), stop: cancel, slots: make(chan struct{}, o.MaxInflight)}
	if len(o.FanoutGroups) != 0 {
		q.singleGroups = "," + string(canonical(o.FanoutGroups))
	}
	success := false
	defer func() {
		if !success {
			q.Close()
		}
	}()
	q.active.Store(&assignment{ids: initial})
	random := uuid.New()
	q.rotation.Store(uint32(random[0]) % uint32(n))
	if err := q.configureLimits(); err != nil {
		return nil, err
	}
	if err := q.batch.init(q, o.Extra["autoBatch"]); err != nil {
		return nil, err
	}
	if err := q.archive.init(ctx, o); err != nil {
		return nil, err
	}
	if f, ok := o.Extra["deliveryFence"].(Object); ok {
		name := str(f["namespace"])
		if name == "" {
			name = o.Namespace
		}
		q.fenceTTL = num(f["retentionMs"], 0)
		if str(f["url"]) == "" || q.fenceTTL < 0 || q.fenceTTL > maxMS {
			return nil, errInvalid
		}
		var err error
		q.fence, err = Open(transport(f, str(f["url"]), name, f["cluster"] == true))
		if err != nil {
			return nil, err
		}
	}
	tags := []string{"tammar:" + o.Namespace}
	if sharded {
		addresses := make([]string, n)
		for i, raw := range urls {
			u, err := url.Parse(raw)
			if err != nil || u.Hostname() == "" {
				return nil, errInvalid
			}
			port := u.Port()
			if port == "" {
				port = "6379"
			}
			addresses[i] = net.JoinHostPort(strings.ToLower(u.Hostname()), port)
		}
		slots := shardSlots(n, o.Namespace, o.NamespaceSlots)
		topology, prefix := any(addresses), "v1-"
		if o.NamespaceSlots {
			topology, prefix = []any{addresses, slots}, "v2-"
		}
		b, _ := json.Marshal(topology)
		q.layout = prefix + fmt.Sprintf("%x", sha256.Sum256(b))[:24]
		tags = slotTags(o.Namespace, slots)
	}
	shared := map[string]valkey.Client{}
	for i, raw := range urls {
		client := &Client{db: shared[raw]}
		if client.db == nil {
			cfg := transport(o.Extra, raw, o.Namespace, o.Cluster)
			cfg.CompletionGraceMS = o.CompletionGraceMS
			cfg.PersistentHistory = o.Extra["persistentHistory"] == true
			c, err := Open(cfg)
			if err != nil {
				return nil, err
			}
			client = c
			shared[raw] = c.db
			q.pools = append(q.pools, c)
		}
		client.distributed = q
		client.index = i
		client.persist = o.Cluster || o.Extra["persistentHistory"] == true
		client.compress = o.Extra["compression"] != false && o.Extra["compression"] != "decode"
		client.grace = q.pools[0].grace
		if o.Extra["completionGraceMs"] != nil && o.CompletionGraceMS == nil {
			client.grace = num(o.Extra["completionGraceMs"], -1)
			if client.grace < 0 || client.grace > 31536000000 {
				return nil, errInvalid
			}
		}
		if i == 0 {
			client.declared = &declaredGroups{call: client.send, configs: map[groupID]params{}}
		}
		client.setKeys("{"+tags[i]+"}:", o.Extra["readyFanout"] == true)
		q.nodes = append(q.nodes, client)
		client.declared = q.nodes[0].declared
	}
	if sharded {
		if err := q.initialize(ctx); err != nil {
			return nil, err
		}
	}
	if o.WorkerGroup != "" {
		q.lease = time.Duration(o.WorkerLeaseMS) * time.Millisecond
		q.member = uuid.NewString()
		q.live = q.nodes[0].prefix + "workers:" + base64.RawURLEncoding.EncodeToString([]byte(o.WorkerGroup))
		if err := q.renew(ctx, o.WorkerLeaseMS); err != nil {
			return nil, err
		}
		q.periodic(bg, q.lease/3, func(ctx context.Context) error { return q.renew(ctx, o.WorkerLeaseMS) })
	}
	if ms != 0 {
		d := time.Duration(ms) * time.Millisecond
		q.periodic(bg, d, func(ctx context.Context) error { return q.maintain(ctx, d) })
		q.periodic(bg, d, func(ctx context.Context) error { return q.retain(ctx, d) })
	}
	if settings != nil {
		q.persistence = &persistWorker{q: q, s: settings, shards: map[int]*shardPersist{}}
		q.tasks.Add(1)
		go func() { defer q.tasks.Done(); q.persistence.run(bg) }()
	}
	success = true
	return q, nil
}

func (q *DistributedClient) periodic(ctx context.Context, d time.Duration, work func(context.Context) error) {
	q.tasks.Add(1)
	go func() {
		defer q.tasks.Done()
		t := time.NewTicker(d)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := work(ctx); err != nil && ctx.Err() == nil {
					q.report(err)
				}
			}
		}
	}()
}

func (q *DistributedClient) report(err error) {
	if q.opts.OnIdleError != nil {
		q.opts.OnIdleError(err)
		return
	}
	slog.Warn("tammar: background operation failed, set OnIdleError to handle it", "error", err)
}

func (q *DistributedClient) Close() error {
	q.closeOnce.Do(func() {
		close(q.done)
		q.stop()
		q.tasks.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		q.closeErr = q.flush(ctx)
		if q.live != "" {
			q.closeErr = errors.Join(q.closeErr, q.renew(ctx, 0))
		}
		for _, p := range q.pools {
			p.Close()
		}
		if q.fence != nil {
			q.fence.Close()
		}
	})
	return q.closeErr
}

func (q *DistributedClient) renew(ctx context.Context, lease int) error {
	if q.live == "" {
		return nil
	}
	q.refresh.Lock()
	defer q.refresh.Unlock()
	if lease != 0 {
		select {
		case <-q.done:
			return errClosed
		default:
		}
	}
	until := time.Now().Add(time.Duration(lease) * time.Millisecond)
	raw, err := memberScript.Exec(ctx, q.nodes[0].db, []string{q.live, q.live + ":plan"}, []string{q.member, strconv.Itoa(lease), strconv.Itoa(len(q.nodes))}).ToString()
	if err != nil {
		return err
	}
	var ids []int
	if raw != "" {
		for _, s := range strings.Split(raw, ",") {
			n, e := strconv.Atoi(s)
			if e != nil || n < 0 || n >= len(q.nodes) {
				return errReply
			}
			ids = append(ids, n)
		}
	}
	q.active.Store(&assignment{ids, until})
	return nil
}
func (q *DistributedClient) assigned() []int {
	a := q.active.Load()
	if !a.until.IsZero() && !time.Now().Before(a.until) {
		return nil
	}
	return a.ids
}

func shardSlots(n int, name string, rotate bool) []int {
	offset := 0
	if rotate {
		h := sha256.Sum256([]byte(name))
		offset = int(be.Uint16(h[:]))
	}
	slots := make([]int, n)
	for i := range slots {
		slots[i] = ((2*i+1)*8192/n + offset) & 16383
	}
	return slots
}
func slotTags(name string, slots []int) []string {
	targets := make(map[int]int, len(slots))
	tags := make([]string, len(slots))
	for i, s := range slots {
		targets[s] = i
	}
	buf := []byte("tammar:" + name + "~")
	step := func(v uint16, c byte) uint16 {
		v ^= uint16(c) << 8
		for j := 0; j < 8; j++ {
			if v&0x8000 != 0 {
				v = v<<1 ^ 0x1021
			} else {
				v <<= 1
			}
		}
		return v
	}
	var base uint16
	for _, b := range buf {
		base = step(base, b)
	}
	for i := 0; len(targets) > 0; i++ {
		raw := strconv.AppendInt(buf, int64(i), 10)
		v := base
		for _, b := range raw[len(buf):] {
			v = step(v, b)
		}
		slot := int(v & 16383)
		if index, ok := targets[slot]; ok {
			tags[index] = string(raw)
			delete(targets, slot)
		}
	}
	return tags
}

func (q *DistributedClient) flush(ctx context.Context) error {
	err := q.batch.flush(ctx)
	q.buffers.Range(func(x, _ any) bool { err = errors.Join(err, x.(*publisher).flush(ctx)); return ctx.Err() == nil })
	return err
}
