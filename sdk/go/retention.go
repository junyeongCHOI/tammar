package tammar

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const archiveLimit = 64<<20 + 2*65536 + 32

var archiveIndexes = []string{"legacy:ready", "legacy:dead", "retention:expiry"}
var archiveSlot = make(chan struct{}, 1)

type retention struct {
	sink                                               ArchiveSink
	enabled                                            atomic.Bool
	idle                                               backoff
	mu                                                 sync.Mutex
	client                                             *s3.Client
	target                                             S3Options
	limit, budget, pages, memory, cursor, bundle, wait int
}

func (r *retention) init(ctx context.Context, o DistributedOptions) error {
	cfg := obj(o.Extra["retention"])
	if o.S3 != nil && o.ArchiveSink != nil {
		return errInvalid
	}
	r.enabled.Store(cfg != nil || o.S3 != nil || o.ArchiveSink != nil)
	r.sink = o.ArchiveSink
	if r.sink != nil {
		r.target = S3Options{Bucket: "custom", Prefix: "tammar/archive/v1/", MaxPageBytes: archiveLimit}
		r.bundle = 8 << 20
		r.wait = 25
	}
	r.pages = int(num(cfg["pagesPerTick"], 8))
	r.memory = int(num(cfg["memoryBudgetBytes"], 64<<20))
	r.budget = int(num(cfg["pageBytes"], 4<<20))
	if r.pages < 1 || r.pages > 1024 || r.memory < 24<<20 || r.memory > 1<<30 || r.budget < 1 || r.budget > 32<<20 {
		return errInvalid
	}
	r.budget = min(r.budget, r.memory/4)
	r.limit = 128
	if o.S3 != nil {
		t := *o.S3
		if t.Bucket == "" {
			return errInvalid
		}
		if t.Prefix == "" {
			t.Prefix = "tammar/archive/v1/"
		}
		if !strings.HasSuffix(t.Prefix, "/") {
			t.Prefix += "/"
		}
		if t.MaxPageBytes == 0 {
			t.MaxPageBytes = archiveLimit
		}
		r.bundle = int(num(t.BundleBytes, 8<<20))
		r.wait = int(num(t.BundleWaitMS, 25))
		if len(t.Prefix) > 882 || t.MaxPageBytes < 1 || t.MaxPageBytes > 1<<30 || r.bundle < 0 || r.bundle > 1<<30 || r.wait < 0 || r.wait > 30000 {
			return errInvalid
		}
		if r.bundle > 0 {
			r.budget = min(r.budget, r.bundle)
			r.limit = 512
		}
		r.budget = min(r.budget, t.MaxPageBytes)
		opts := []func(*config.LoadOptions) error{}
		if t.Region != "" {
			opts = append(opts, config.WithRegion(t.Region))
		}
		awsConfig, e := config.LoadDefaultConfig(ctx, opts...)
		if e != nil {
			return e
		}
		r.client = s3.NewFromConfig(awsConfig, func(x *s3.Options) {
			x.UsePathStyle = t.ForcePathStyle
			if t.Endpoint != "" {
				x.BaseEndpoint = &t.Endpoint
			}
		})
		r.target = t
	}
	r.limit = int(num(cfg["pageSize"], int64(r.limit)))
	if r.limit < 1 || r.limit > 512 {
		return errInvalid
	}
	return nil
}

func identify(target Object) (params, error) {
	kind := str(target["kind"])
	if kind == "group" {
		k := str(target["key"])
		if !validKey(k, true) {
			return nil, errInvalid
		}
		return params{"kind": "group", "key": k, "id": "g:" + k}, nil
	}
	if target["lane"] == nil || kind != "consumer" && kind != "dlq" {
		return nil, errInvalid
	}
	lane := decimal(num(target["lane"], 0))
	if kind == "dlq" && target["group"] == nil {
		return params{"id": "l:" + lane, "lane": lane, "kind": "dlq"}, nil
	}
	g := str(target["group"])
	if !validName(g) {
		return nil, errInvalid
	}
	prefix := "d:"
	if kind == "consumer" {
		prefix = "p:"
		kind = "group"
	}
	return params{"id": prefix + lane + ":" + g, "lane": lane, "name": g, "kind": kind}, nil
}
func (q *DistributedClient) configure(ctx context.Context, t Object, p RetentionPolicy) error {
	policy, e := identify(t)
	if e != nil {
		return e
	}
	after := num(p.AfterMS, 3600000)
	if p.Action != "archive" && p.Action != "discard" && p.Action != "keep" || after < 0 || after > 315360000000 {
		return errInvalid
	}
	policy["afterMs"], policy["action"], policy["revision"] = after, p.Action, uuid.NewString()
	if p.RetentionHours != 0 {
		duration := math.Round(p.RetentionHours * 3600000)
		if p.Action != "archive" || duration < 1 || duration > maxMS || duration/3600000 != p.RetentionHours {
			return errInvalid
		}
		policy["duration"] = int64(duration)
	}
	_, e = q.nodes[0].call(ctx, "g:retention", params{"policy": policy})
	if e == nil {
		q.archive.enabled.Store(true)
		q.archive.idle.reset()
	}
	return e
}
func (q *DistributedClient) policy(ctx context.Context, t Object) (RetentionPolicy, error) {
	after := int64(3600000)
	out := RetentionPolicy{Action: "keep", AfterMS: &after}
	p, e := identify(t)
	if e != nil {
		return out, e
	}
	m, e := q.nodes[0].run(ctx, "r:policy", params{"id": p["id"]}, archiveIndexes)
	if valkey.IsValkeyNil(e) {
		return out, nil
	}
	if e != nil {
		return out, e
	}
	var row Object
	if e = m.DecodeJSON(&row); e == nil && row != nil {
		out.Action = str(row["action"])
		after = num(row["afterMs"], after)
		out.RetentionHours = float64(num(row["duration"], 0)) / 3600000
	}
	return out, e
}
func (r *retention) run(ctx context.Context, q *DistributedClient, pages int, automatic bool) (RetentionResult, error) {
	var result RetentionResult
	if pages < 1 || pages > 1024 {
		return result, errInvalid
	}
	if automatic {
		if !r.mu.TryLock() {
			return result, nil
		}
	} else {
		r.mu.Lock()
	}
	defer r.mu.Unlock()
	// Leave a shard after one full turn of its policies finds nothing.
	left, from := slices.Clone(q.assigned()), map[int]string{}
	expires := r.client != nil || r.sink != nil
	checked := map[int]bool{}
	for visits, turns := 0, 0; visits < pages && len(left) > 0; {
		at := r.cursor % len(left)
		r.cursor++
		ix := left[at]
		c := q.nodes[ix]
		if expires && !checked[ix] {
			m, e := c.run(ctx, "r:due", params{"limit": 4}, archiveIndexes)
			if e != nil {
				return result, e
			}
			due, e := m.ToArray()
			if e != nil {
				return result, e
			}
			checked[ix] = len(due) < 4
			for _, item := range due {
				raw, e := item.ToString()
				if e != nil {
					return result, e
				}
				if e = r.expire(ctx, raw); e != nil {
					_, _ = c.run(ctx, "r:defer", params{"receipt": raw}, archiveIndexes)
					return result, e
				}
				m, e = c.run(ctx, "r:deleted", params{"receipt": raw}, archiveIndexes)
				if e != nil {
					return result, e
				}
				count, _ := m.AsInt64()
				result.ExpiredObjects += int(count)
			}
		}
		select {
		case archiveSlot <- struct{}{}:
		case <-ctx.Done():
			return result, ctx.Err()
		}
		before := result.Archived + result.Discarded
		job, e := func() (Object, error) {
			defer func() { <-archiveSlot }()
			return r.next(ctx, c, &result, automatic, from[ix])
		}()
		if e != nil {
			return result, e
		}
		if job["id"] == nil {
			turns++
			if next := str(job["from"]); next != "" && turns < 1024 {
				from[ix] = next
			} else if !expires || checked[ix] {
				left = slices.Delete(left, at, at+1)
			}
			continue
		}
		// Discarding uploads nothing, so it does not use up a timer sweep.
		if !automatic || job["action"] == "archive" {
			visits++
		}
		// Past the page limit, finish the current turn of the policies without starting another.
		if before != result.Archived+result.Discarded && result.Scanned <= pages {
			delete(from, ix)
		} else if from[ix] == "" {
			from[ix] = "\x00" + str(job["id"])
		}
	}
	return result, nil
}

// next claims and retires one page. A job without an ID has no work, and its place in the
// policies when some are left to check.
func (r *retention) next(ctx context.Context, c *Client, res *RetentionResult, auto bool, from string) (job Object, err error) {
	token := uuid.NewString()
	m, e := c.run(ctx, "r:next", params{"token": token, "archive": r.client != nil || r.sink != nil, "bundle": r.bundle > 0, "limit": r.limit, "budget": r.budget, "leaseMs": 120000, "from": from}, archiveIndexes)
	if valkey.IsValkeyNil(e) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	if e = m.DecodeJSON(&job); e != nil || job["id"] == nil {
		return job, e
	}
	res.Scanned++
	lease := params{"id": job["id"], "token": token}
	defer func() {
		end, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()
		_, e := c.run(end, "r:release", cloneParams(lease), archiveIndexes)
		err = errors.Join(err, e)
	}()
	return job, r.retire(ctx, c, res, auto, job, lease)
}

func (r *retention) retire(ctx context.Context, c *Client, res *RetentionResult, auto bool, job Object, lease params) error {
	op := "l:retire"
	if job["gid"] != nil {
		op = "e:retire"
	}
	if job["action"] == "discard" {
		m, e := c.run(ctx, op, cloneParams(lease), archiveIndexes)
		if e != nil {
			return e
		}
		n, e := m.AsInt64()
		res.Discarded += int(n)
		return e
	}
	if r.client == nil && r.sink == nil {
		return errors.New("tammar: no archive sink")
	}
	ctx, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	cancel := func() error { _, e := c.run(ctx, "r:cancel", cloneParams(lease), archiveIndexes); return e }
	commit := func(receipt Object, digest string, count int) error {
		p := cloneParams(lease)
		p["stamp"], p["count"] = digest, count
		if d := num(job["duration"], 0); d > 0 {
			receipt["expiresAt"] = max(time.Now().UnixMilli(), num(receipt["lastModified"], 0)) + d
			p["expires"] = receipt["expiresAt"]
			p["receipt"] = string(canonical(receipt))
		}
		indexes := archiveIndexes
		// A paused subscription's pages stay listed so that resuming can restore them.
		if id := str(job["id"]); strings.HasPrefix(id, "p:") && r.readable() {
			p["archived"] = string(canonical(receipt))
			indexes = slices.Concat(archiveIndexes, []string{"archived:" + id})
		}
		m, e := c.run(ctx, op, p, indexes)
		if e != nil {
			return e
		}
		n, e := m.AsInt64()
		if e != nil {
			return e
		}
		if n == 0 {
			return cancel()
		}
		res.Archived += int(n)
		return nil
	}
	old := obj(job["checkpoint"])
	if old != nil {
		found, e := r.verify(ctx, old)
		if e != nil {
			return e
		}
		if found != nil {
			return commit(found, str(job["digest"]), int(num(job["limit"], 0)))
		}
	}
	read := cloneParams(lease)
	read["stream"] = true
	read["memory"] = r.memory
	if auto && job["digest"] == nil && r.wait > 0 && r.bundle > 0 {
		read["collect"] = true
	}
	m, e := c.run(ctx, op, read, archiveIndexes)
	if e != nil {
		return e
	}
	if m.IsInt64() && read["collect"] == true {
		n, _ := m.AsInt64()
		if n == -1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond * time.Duration(r.wait)):
			}
			delete(read, "collect")
			m, e = c.run(ctx, op, read, archiveIndexes)
			if e != nil {
				return e
			}
		}
	}
	if m.IsInt64() {
		if job["digest"] != nil {
			return cancel()
		}
		return nil
	}
	data, e := m.ToArray()
	if e != nil || len(data) != 5 {
		return errReply
	}
	digest, e := data[0].ToString()
	if e != nil {
		return e
	}
	if job["digest"] != nil && job["digest"] != digest {
		return cancel()
	}
	entries, e := data[1].ToArray()
	if e != nil || len(entries) == 0 {
		return errReply
	}
	bodies, e := data[2].ToArray()
	if e != nil {
		return e
	}
	desc, e := data[4].ToArray()
	if e != nil {
		return e
	}
	sources := sliceOf[Object](job["sources"])
	counts := make([]int, len(sources))
	source := func(route Object) Object {
		v := Object{"namespace": c.distributed.opts.Namespace, "shard": c.index, "kind": job["kind"], "queue": route["lane"]}
		if route["name"] != nil {
			v["group"] = route["name"]
		}
		return v
	}
	id := fmt.Sprintf("%x", sha256.Sum256(canonical([]any{job["id"], job["revision"], job["generation"], job["page"], digest})))
	last := -1
	var body []byte
	var parts [][]byte
	next := func(i int) (Object, []byte, error) {
		row, e := entries[i].ToArray()
		if e != nil || len(row) < 2 {
			return nil, nil, errReply
		}
		var head []any
		if row[0].DecodeJSON(&head) != nil || len(head) < 10 {
			return nil, nil, errReply
		}
		route := job
		if len(sources) > 0 {
			if len(row) != 3 {
				return nil, nil, errReply
			}
			index, e := row[2].AsInt64()
			if e != nil || index < 1 || index > int64(len(sources)) {
				return nil, nil, errReply
			}
			counts[index-1]++
			route = sources[index-1]
		}
		meta := Object{"type": head[1], "attempt": head[4]}
		if job["key"] != nil {
			meta["groupKey"] = job["key"]
		}
		for j, k := range []string{"", "", "scheduledAt", "expiresAt", "", "failedAt", "reason", "worker", "", "", "block", "slot", "error", "payloadExpired"} {
			if j < len(head) && k != "" && head[j] != false && head[j] != nil && head[j] != "" {
				meta[k] = head[j]
			}
		}
		rec := Object{"id": head[0], "metadata": meta, "source": source(route)}
		ix, e := row[1].AsInt64()
		if e != nil || ix < 1 || ix > int64(len(desc)) {
			return nil, nil, errReply
		}
		if int(ix) != last {
			last = int(ix)
			body = nil
			parts = nil
			if len(bodies) > 0 {
				if int(ix) > len(bodies) {
					return nil, nil, errReply
				}
				body, e = bodies[ix-1].AsBytes()
				if e != nil {
					return nil, nil, e
				}
			} else {
				d, e := desc[ix-1].ToArray()
				if e != nil || len(d) < 2 {
					return nil, nil, errReply
				}
				size, e := d[0].AsInt64()
				if e != nil || size < 0 || size > int64(r.memory) {
					return nil, nil, errReply
				}
				body = make([]byte, size)
				for offset := 0; offset < len(body); {
					p := cloneParams(lease)
					length := min(2<<20, len(body)-offset)
					p["stamp"], p["index"], p["offset"], p["length"] = digest, ix, offset, length
					m, e := c.run(ctx, "r:chunk", p, archiveIndexes)
					if e != nil {
						return nil, nil, e
					}
					chunk, e := m.AsBytes()
					if e != nil || len(chunk) != length {
						return nil, nil, errReply
					}
					offset += copy(body[offset:], chunk)
				}
				hash, e := d[1].ToString()
				if e != nil || hash != fmt.Sprintf("%x", sha1.Sum(body)) {
					return nil, nil, errReply
				}
			}
		}
		if head[9] != false {
			if parts == nil {
				budget := r.memory
				parts, e = decodeFrame(body, &budget)
				if e != nil {
					return nil, nil, e
				}
			}
			pos := num(head[9], -1)
			if pos < 0 || pos >= int64(len(parts)) {
				return nil, nil, errReply
			}
			return rec, parts[pos], nil
		}
		if head[8] == true && meta["payloadExpired"] != true {
			plain, e := decodeLegacy(body, true, route["name"] == nil && (head[1] == "t" || head[1] == "T"))
			return rec, plain, e
		}
		return rec, body, nil
	}
	stage := func(cp Object) error {
		if old != nil && (old["key"] != cp["key"] || old["bucket"] != cp["bucket"] || old["sourceChecksumSHA256"] != cp["sourceChecksumSHA256"]) {
			return errFrame
		}
		p := cloneParams(lease)
		p["digest"] = digest
		p["count"] = len(entries)
		p["checkpoint"] = cp
		if len(sources) > 0 {
			p["counts"] = counts
		}
		m, e := c.run(ctx, "r:stage", p, archiveIndexes)
		if e != nil {
			return e
		}
		ok, e := m.AsInt64()
		if e != nil || ok == 0 {
			return errReply
		}
		return nil
	}
	receipt, e := r.upload(ctx, id, len(entries), len(sources) > 0, next, stage)
	if e != nil {
		return e
	}
	return commit(receipt, digest, len(entries))
}
