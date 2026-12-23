package tammar

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"github.com/google/uuid"
	"github.com/junyeongCHOI/tammar/sdk/internal/protocol"
	"github.com/valkey-io/valkey-go"
	"slices"
	"strconv"
	"strings"
	"time"
)

var offerScript = valkey.NewLuaScript(protocol.Offer())
var turnScript = valkey.NewLuaScript(protocol.Turn())
var fanoutScript = valkey.NewLuaScript(protocol.Fanout())

// Offers pause for this long after a shard declines the compact route.
const offerPause = 100 * time.Millisecond

var processStart = time.Now()

func (q *DistributedClient) fast() bool {
	return q.opts.Extra["fastSingle"] == true || q.opts.Extra["fastSingle"] == nil && len(q.opts.FanoutGroups) > 0
}
func (c *Client) compact(ctx context.Context, op, route, a, b, d string) (message, error) {
	if err := ctx.Err(); err != nil {
		return message{}, err
	}
	program := turnScript
	if op == "offer" {
		program = offerScript
	} else if op == "fanout" {
		program = fanoutScript
	}
	keys := c.control[len(c.control)-2:]
	args := []string{route, a, b, d, c.distributed.layout}
	if c.distributed.layout != "" {
		keys = []string{keys[0], keys[1], c.control[4]}
	} else {
		args = args[:4]
	}
	return c.exec(ctx, program, keys, args, op != "offer" && c.distributed.opts.WorkerGroup != "")
}

func (q *DistributedClient) offer(ctx context.Context, l int64, e Event, ttl int64) (int, error) {
	if e.sized() || !q.fast() || q.nodes[0].grace != 0 || ttl >= 1e12 {
		return -1, nil
	}
	if len(e.ID) != 36 || uuid.Validate(e.ID) != nil || !validEventType(e.Type) || len(e.Payload) > q.nodes[0].bodyLimit() || ttl < 0 {
		return 0, errInvalid
	}
	scheduled := !e.ScheduledAt.IsZero()
	c := q.nodes[owner(e.ID, len(q.nodes))]
	// A shard has one compact route. While others compete for it, each
	// attempt would cost two extra requests before the ordinary publication.
	if time.Since(processStart) < time.Duration(c.offerAfter.Load()) {
		return -1, nil
	}
	body := e.Payload
	flag := byte('0')
	if c.compress {
		if b := c.envelope(body, nil); b != nil {
			body = b
			flag = '1'
		}
	}
	if len(body) > 4096 || scheduled && (e.ScheduledAt.UnixMilli() < 1e12 || e.ScheduledAt.UnixMilli() >= 9e12) {
		return -1, nil
	}
	lane := decimal(l)
	id := strings.ToLower(e.ID)
	expiry := "false"
	if ttl > 0 {
		expiry = decimal(ttl)
	}
	// The signature and row are separate immutable arguments backed by one buffer.
	var digest [sha256.Size]byte
	n := base64.RawURLEncoding.EncodedLen(len(digest))
	header := 36 + 2
	if scheduled {
		header += 13
	}
	signature := make([]byte, n, n+len(body)+len(e.Type)+header)
	base64.RawURLEncoding.Encode(signature, appendSignatures(digest[:0], lane, []Event{e}))
	row := signature[n:]
	prefix := "I"
	if scheduled {
		prefix = "S"
		row = strconv.AppendInt(row, e.ScheduledAt.UnixMilli(), 10)
	}
	// The decimal lane and validated ASCII event type need no JSON escaping.
	route := prefix + `["` + lane + `","` + e.Type + `",` + strconv.FormatBool(scheduled) + "," + expiry + q.singleGroups + "]"
	row = append(row, id...)
	row = append(row, flag, byte(len(e.Type)))
	row = append(row, e.Type...)
	row = append(row, body...)
	sig := valkey.BinaryString(signature)
	for i := 0; i < 2; i++ {
		m, err := c.compact(ctx, "offer", route, "", sig, valkey.BinaryString(row))
		if err != nil {
			return 0, err
		}
		n, err := m.AsInt64()
		if err != nil {
			return 0, err
		}
		if n >= 0 {
			return int(n), nil
		}
		if n != -1 || i != 0 {
			break
		}
		ready, err := c.count(ctx, "e:prime", params{"route": route, "at": stamp(e.ScheduledAt)})
		if err != nil {
			return 0, err
		}
		if ready != 1 {
			break
		}
	}
	c.offerAfter.Store(int64(time.Since(processStart) + offerPause))
	return -1, nil
}

func singleDelivery(raw []byte, seed string, scheduled bool) (Delivery, error) {
	var d Delivery
	if len(raw) < 87 || raw[85] < 1 || raw[85] > 128 || len(raw) < 86+int(raw[85]) {
		return d, errReply
	}
	now, e := strconv.ParseInt(string(raw[:13]), 10, 64)
	if e != nil {
		return d, e
	}
	ttl, e := strconv.ParseInt(string(raw[13:26]), 10, 64)
	if e != nil {
		return d, e
	}
	timeout, e := strconv.ParseInt(string(raw[26:35]), 10, 64)
	if e != nil {
		return d, e
	}
	at, e := strconv.ParseInt(string(raw[35:48]), 10, 64)
	if e != nil {
		return d, e
	}
	end := 86 + int(raw[85])
	d.ID = string(raw[48:84])
	d.Type = string(raw[86:end])
	d.Receipt = seed
	d.Attempt = 1
	d.AckDueAt = tick(now + timeout)
	if scheduled {
		d.ScheduledAt = tick(at)
	}
	if ttl != 0 {
		d.ExpiresAt = tick(at + ttl)
	}
	budget := maxBytes
	d.Payload, e = decodeBody(raw[end:], raw[84] == '1', false, &budget)
	return d, e
}

func singleReader(lane, group string, scheduled bool) string {
	if scheduled {
		return lane + "|1|" + group
	}
	return lane + "|0|" + group
}

// A compact reply is either a delivery or a status. Renew the grant at
// most once before retrying the read, preserving the same receipt seed.
func (c *Client) compactRead(ctx context.Context, kind, who, token, seed, worker string, scheduled bool) (Delivery, int64, error) {
	for attempt := 0; ; attempt++ {
		m, err := c.compact(ctx, kind, who, token, seed, worker)
		if err != nil {
			return Delivery{}, 0, err
		}
		if !m.IsInt64() {
			b, err := m.AsBytes()
			if err != nil {
				return Delivery{}, 0, err
			}
			d, err := singleDelivery(b, seed, scheduled)
			return d, 1, err
		}
		status, _ := m.AsInt64()
		if status != -3 || attempt != 0 {
			return Delivery{}, status, nil
		}
		n, err := c.count(ctx, "e:renew", params{})
		if err != nil || n != 1 {
			return Delivery{}, -3, err
		}
	}
}

// A claim that follows an ordinary read asks for ordinary records directly.
// The script declines it untouched once a compact route serves the reader.
func (c *Client) compactAgain(reply message) bool {
	if !reply.IsInt64() {
		return false
	}
	if n, _ := reply.AsInt64(); n != -1 {
		return false
	}
	c.ordinary.Store(false)
	return true
}

func (q *DistributedClient) turnEvent(ctx context.Context, lane int64, g, token string, p Object, joint bool) (Object, error) {
	width := 1
	who := decimal(lane)
	kind := "turn"
	if joint {
		width = len(q.opts.FanoutGroups)
		if width < 2 {
			return nil, errInvalid
		}
		who = "!" + who
		g = strings.Join(q.opts.FanoutGroups, "\n")
		kind = "fanout"
	} else if !validName(g) {
		return nil, errInvalid
	}
	scheduled := p["scheduled"] == true
	who = singleReader(who, g, scheduled)
	worker := str(p["worker"])
	if worker != "" && !validName(worker) {
		return nil, errInvalid
	}
	out := Object{"acknowledged": false, "event": nil}
	if joint {
		out["fallback"] = false
	}
	var previousShard int
	if token != "" {
		if len(token) != width*36 {
			return nil, errInvalid
		}
		ix, err := q.receiptShard(token[:36])
		if err != nil {
			return nil, err
		}
		previousShard = ix
		for i := 36; i < len(token); i += 36 {
			if uuid.Validate(token[i:i+36]) != nil {
				return nil, errInvalid
			}
		}
	}
	if joint && (token != "" && token[14] == '8' || token == "" && q.batch.maxItems > 1) {
		if token != "" {
			roots := ""
			for i := 0; i < len(token); i += 36 {
				if token[i+34:i+36] != "00" {
					return nil, errInvalid
				}
				roots += token[i : i+34]
			}
			n, e := q.nodes[previousShard].count(ctx, "e:jointAck", params{"lane": decimal(lane), "groups": q.opts.FanoutGroups, "ids": []string{roots + "1"}})
			if e != nil {
				return nil, e
			}
			if n != 1 {
				out["fallback"] = true
				return out, nil
			}
			out["acknowledged"] = true
		}
		pages, e := q.fanout(ctx, lane, 1, p, false)
		if e != nil {
			return nil, e
		}
		blocks := pages[0]["blocks"].([]Object)
		out["fallback"] = pages[0]["fallback"]
		if len(blocks) > 0 {
			b := blocks[0]
			tickets := make([]string, width)
			for i, v := range b["receipts"].([][]string) {
				tickets[i] = v[0]
			}
			out["event"] = Object{"eventId": b["eventIds"].([]string)[0], "payload": b["payloads"].([][]byte)[0], "type": b["type"], "attempt": b["attempt"], "scheduledAt": b["scheduledAt"].([]time.Time)[0], "expiresAt": b["expiresAt"].([]time.Time)[0], "ackDueAt": b["ackDueAt"], "receipts": tickets, "receipt": strings.Join(tickets, "")}
		}
		return out, nil
	}
	ids, start, e := q.poll(p)
	if e != nil {
		return nil, e
	}
	if token != "" {
		start = slices.Index(ids, previousShard)
		if start < 0 {
			if joint {
				m, e := q.nodes[previousShard].call(ctx, "e:fanout", params{"lane": decimal(lane), "groups": q.opts.FanoutGroups, "who": who, "previous": token, "force": true, "scheduled": scheduled})
				if e != nil {
					return nil, e
				}
				n, _ := m.AsInt64()
				out["acknowledged"] = n == 1
				out["fallback"] = true
				return out, nil
			}
			n, e := q.settle(ctx, lane, g, "e:ack", []string{token}, "", true)
			if e != nil || n != 1 {
				return out, e
			}
			out["acknowledged"] = true
			token = ""
			start = 0
		}
	}
	for ix := range q.dueShards(ctx, ids, start, who) {
		c := q.nodes[ix]
	retry:
		var tickets []string
		var seed string
		if joint {
			tickets = make([]string, width)
			for i := range tickets {
				tickets[i] = q.seed(ix)
			}
			seed = strings.Join(tickets, "")
		} else {
			seed = q.seed(ix)
		}
		status := int64(-1)
		var cold any
		if !joint && q.fast() && c.ordinary.Load() {
			cold = "probe"
			if token != "" {
				cold = "turn"
			}
		} else if q.fast() || joint {
			var d Delivery
			d, status, e = c.compactRead(ctx, kind, who, token, seed, worker, scheduled)
			if e == errAssignmentLost {
				status = -4
			} else if e != nil {
				return nil, e
			} else if d.Receipt != "" {
				event := deliveryObject(d)
				if joint {
					event["receipts"] = tickets
				}
				out["event"] = event
				if token != "" {
					out["acknowledged"] = true
				}
				return out, nil
			}
			if status == -1 && !joint {
				c.ordinary.Store(true)
				// A publisher can prime a compact route after the miss. Do not
				// expand that new route to satisfy the earlier empty poll.
				if token == "" {
					cold = true
				}
			}
		}
		if status < 0 && status != -2 {
			args := params{"lane": decimal(lane), "scheduled": scheduled}
			if token != "" {
				args["previous"] = token
			}
			if joint {
				args["groups"], args["who"], args["force"] = q.opts.FanoutGroups, who, status == -4
				m, e := c.call(ctx, "e:fanout", args)
				if e != nil {
					return nil, e
				}
				status, e = m.AsInt64()
				if e != nil {
					return nil, e
				}
			} else {
				args["limit"], args["decode"], args["seed"], args["name"] = 1, true, seed, g
				if cold != nil {
					args["cold"] = cold
				}
				if worker != "" {
					args["worker"] = worker
				}
				cache := c.offerFrame(args, 1)
				m, e := c.call(ctx, "e:claim", args)
				if e == errAssignmentLost {
					if token != "" && args["previous"] == nil {
						out["acknowledged"] = true
						token = ""
					}
					continue
				}
				if valkey.IsValkeyNil(e) {
					return out, nil
				}
				if e != nil {
					return nil, e
				}
				if c.compactAgain(m) {
					goto retry
				}
				rows, e := c.deliveries(m, 1, false, cache)
				if e != nil {
					return nil, e
				}
				if len(rows) > 0 {
					out["event"] = deliveryObject(rows[0])
					if token != "" {
						out["acknowledged"] = true
					}
					return out, nil
				}
				status = 0
			}
		}
		if token != "" && status >= 0 {
			out["acknowledged"] = true
			token = ""
		}
		if status != 0 {
			if joint {
				out["fallback"] = true
			}
			return out, nil
		}
	}
	return out, nil
}
