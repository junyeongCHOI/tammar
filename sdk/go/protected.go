package tammar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var ErrDeliveryPending = errors.New("tammar: unresolved delivery, reconcile before redrive")

func (q *DistributedClient) DeliveryKey(ctx context.Context, lane int64, group, destination, id string) (string, error) {
	value, err := q.invoke(ctx, "deliveryKey", lane, group, destination, id)
	if err != nil {
		return "", err
	}
	key, ok := value.(string)
	if !ok || len(key) != 64 {
		return "", errReply
	}
	return key, nil
}

func (q *DistributedClient) ReserveDelivery(ctx context.Context, key string) (string, error) {
	return callJSON[string](q, ctx, "reserveDelivery", key)
}
func (q *DistributedClient) CompleteDelivery(ctx context.Context, key string) error {
	return q.discard(ctx, "completeDelivery", key)
}

// DeliveryHandler passes a stable key to send. A pending fence always requires reconciliation.
func (q *DistributedClient) DeliveryHandler(lane int64, group, destination string, fenced bool, send func(context.Context, Delivery, string) error) Handler {
	return func(ctx context.Context, d Delivery) error {
		if send == nil || !time.Now().Before(d.AckDueAt) {
			return errInvalid
		}
		key, err := q.DeliveryKey(ctx, lane, group, destination, d.ID)
		if err != nil {
			return err
		}
		if fenced {
			state, err := q.ReserveDelivery(ctx, key)
			if err != nil {
				return err
			}
			switch state {
			case "pending":
				return ErrDeliveryPending
			case "completed":
				return nil
			case "reserved":
			default:
				return errReply
			}
		}
		if !time.Now().Before(d.AckDueAt) {
			return errors.New("delivery expired")
		}
		if err := send(ctx, d, key); err != nil {
			return errors.New("delivery send failed")
		}
		if fenced {
			return q.CompleteDelivery(ctx, key)
		}
		return nil
	}
}

func canonical(v any) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if e.Encode(v) != nil {
		return nil
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{'\n'})
}
func (q *DistributedClient) protection(ctx context.Context, op string, a [8]any) (any, error) {
	if op == "deliveryKey" {
		g, d, id := str(a[1]), str(a[2]), str(a[3])
		if !validName(g) || len(d) < 1 || len(d) > 512 || strings.TrimSpace(d) != d || strings.IndexFunc(d, unicode.IsControl) >= 0 || !utf8.ValidString(d) || len(id) != 36 || uuid.Validate(id) != nil {
			return nil, errInvalid
		}
		raw := canonical([]string{"tammar-delivery-v1", q.opts.Namespace, decimal(num(a[0], 0)), g, d})
		return fmt.Sprintf("%x", sha256.Sum256(append(raw, strings.ToLower(id)...))), nil
	}
	key := str(a[0])
	if q.fence == nil || len(key) != 64 || strings.ToLower(key) != key {
		return nil, errInvalid
	}
	if _, e := hex.DecodeString(key); e != nil {
		return nil, errInvalid
	}
	db := q.fence.db
	k := "tammar:delivery:" + strings.TrimSuffix(strings.TrimPrefix(q.fence.prefix, "{tammar:"), "}:") + ":" + key
	cmd := db.B().Arbitrary("SET").Keys(k)
	if op == "reserveDelivery" {
		cmd = cmd.Args("pending", "NX", "GET")
	} else {
		cmd = cmd.Args("completed", "IFEQ", "pending", "GET")
		if q.fenceTTL != 0 {
			cmd = cmd.Args("PX", decimal(q.fenceTTL))
		}
	}
	old, e := db.Do(ctx, cmd.Build()).ToString()
	if op == "reserveDelivery" && valkey.IsValkeyNil(e) {
		return "reserved", nil
	}
	if e != nil {
		return nil, e
	}
	if old != "pending" && old != "completed" {
		return nil, errReply
	}
	return old, nil
}
