package tammar

import (
	"context"
	"encoding/base64"
	"fmt"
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

func (q *DistributedClient) fast() bool {
	return q.opts.Extra["fastSingle"] == true || q.opts.Extra["fastSingle"] == nil && len(q.opts.FanoutGroups) > 0
}
func (c *Client) compact(ctx context.Context, op, route, a, b, d string) (message, error) {
	program := turnScript
	if op == "offer" {
		program = offerScript
	} else if op == "fanout" {
		program = fanoutScript
	}
	keys := c.control[len(c.control)-2:]
	args := []string{route, a, b, d}
	if layout := c.distributed.layout; layout != "" {
		keys = []string{keys[0], keys[1], c.control[4]}
		args = append(args, layout)
	}
	result := program.Exec(ctx, c.db, keys, args)
	if err := result.NonValkeyError(); err != nil {
		return message{}, fmt.Errorf("%w: %w", ErrUnknownOutcome, err)
	}
	return result.ToMessage()
}

func (q *DistributedClient) offer(ctx context.Context, l int64, e Event, ttl int64) (int, error) {
	if !q.fast() || q.nodes[0].grace != 0 || ttl >= 1e12 {
		return -1, nil
	}
	if len(e.ID) != 36 || uuid.Validate(e.ID) != nil || !eventType.MatchString(e.Type) || len(e.Type) > 128 || len(e.Payload) > q.nodes[0].bodyLimit() || ttl < 0 {
		return 0, errInvalid
	}
	scheduled := !e.ScheduledAt.IsZero()
	c := q.nodes[owner(e.ID, len(q.nodes))]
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
	var expiry any = false
	if ttl > 0 {
		expiry = ttl
	}
	fields := []any{lane, e.Type, scheduled, expiry}
	if len(q.opts.FanoutGroups) > 0 {
		fields = append(fields, q.opts.FanoutGroups)
	}
	row := make([]byte, 0, len(body)+len(e.Type)+51)
	prefix := "I"
	if scheduled {
		prefix = "S"
		row = strconv.AppendInt(row, e.ScheduledAt.UnixMilli(), 10)
	}
	route := prefix + string(canonical(fields))
	row = append(row, id...)
	row = append(row, flag, byte(len(e.Type)))
	row = append(row, e.Type...)
	row = append(row, body...)
	sig := base64.RawURLEncoding.EncodeToString(signatures(lane, []Event{e}))
	for i := 0; i < 2; i++ {
		m, err := c.compact(ctx, "offer", route, id, sig, valkey.BinaryString(row))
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
	if scheduled {
		who += "|1|"
	} else {
		who += "|0|"
	}
	who += g
	worker := str(p["worker"])
	if worker != "" && !validName(worker) {
		return nil, errInvalid
	}
	out := Object{"acknowledged": false, "event": nil}
	if joint {
		out["fallback"] = false
	}
	if token != "" {
		if len(token) != width*36 {
			return nil, errInvalid
		}
		for i := 0; i < len(token); i += 36 {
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
			index, e := q.receiptShard(token[:36])
			if e != nil {
				return nil, e
			}
			n, e := q.nodes[index].count(ctx, "e:jointAck", params{"lane": decimal(lane), "groups": q.opts.FanoutGroups, "ids": []string{roots + "1"}})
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
		ix, e := q.receiptShard(token[:36])
		if e != nil {
			return nil, e
		}
		start = slices.Index(ids, ix)
		if start < 0 {
			if joint {
				m, e := q.nodes[ix].call(ctx, "e:fanout", params{"lane": decimal(lane), "groups": q.opts.FanoutGroups, "who": who, "previous": token, "force": true, "scheduled": scheduled})
				if e != nil {
					return nil, e
				}
				n, _ := m.AsInt64()
				out["acknowledged"] = n == 1
				out["fallback"] = true
				return out, nil
			}
			ok, e := q.AckEvent(ctx, lane, g, token)
			if e != nil || !ok {
				return out, e
			}
			out["acknowledged"] = true
			token = ""
			start = 0
		}
	}
	for j := range ids {
		ix := ids[(start+j)%len(ids)]
		c := q.nodes[ix]
		tickets := make([]string, width)
		for i := range tickets {
			tickets[i] = q.seed(ix)
		}
		seed := strings.Join(tickets, "")
		status := int64(-1)
		if q.fast() || joint {
			for k := 0; k < 2; k++ {
				m, e := c.compact(ctx, kind, who, token, seed, worker)
				if e != nil {
					return nil, e
				}
				if !m.IsInt64() {
					b, e := m.AsBytes()
					if e != nil {
						return nil, e
					}
					d, e := singleDelivery(b, seed, scheduled)
					if e != nil {
						return nil, e
					}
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
				status, _ = m.AsInt64()
				if status != -3 {
					break
				}
				status = -1
				n, e := c.count(ctx, "e:renew", params{})
				if e != nil {
					return nil, e
				}
				if n != 1 {
					break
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
				if worker != "" {
					args["worker"] = worker
				}
				m, e := c.call(ctx, "e:claim", args)
				if valkey.IsValkeyNil(e) {
					return out, nil
				}
				if e != nil {
					return nil, e
				}
				rows, e := c.deliveries(m, 1, false, nil)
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
