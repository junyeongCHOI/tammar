package tammar

import (
	"errors"
	"github.com/klauspost/compress/zstd"
	"sync"
)

var ErrCapacity = errors.New("tammar: publication capacity exceeded")

type compression struct {
	threshold, savings, limit, level int
	custom                           func() *zstd.Encoder
}

func (q *DistributedClient) configureLimits() error {
	x := q.opts.Extra
	auto := obj(x["autoBatch"])
	bound := func(key string, d int64) int {
		n := num(x[key], num(auto[key], d))
		return int(min(n, num(auto[key], n)))
	}
	q.maxPending = bound("maxPending", 16384)
	q.maxPendingBytes = bound("maxPendingBytes", 64<<20)
	cfg := obj(x["compression"])
	c := &q.codec
	c.threshold = int(num(cfg["thresholdBytes"], 512))
	c.savings = int(num(cfg["minSavingsBytes"], 32))
	c.limit = int(num(cfg["maxBytes"], maxBytes))
	c.level = int(num(cfg["level"], 1))
	if c.threshold < 0 || c.threshold > maxBytes || c.savings < 0 || c.savings > maxBytes || c.limit < 1 || c.limit > maxBytes || c.level < 1 || c.level > 9 || q.maxPending < 1 || q.maxPendingBytes < 1 {
		return errInvalid
	}
	if cfg["favorSpeed"] == true && c.level != 1 {
		return errInvalid
	}
	if c.level != 1 {
		level := zstd.EncoderLevelFromZstd(c.level)
		c.custom = sync.OnceValue(func() *zstd.Encoder {
			enc, e := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1), zstd.WithSingleSegment(true), zstd.WithEncoderCRC(true), zstd.WithWindowSize(1<<20))
			if e != nil {
				panic(e)
			}
			return enc
		})
	}
	return nil
}
func (c *Client) bodyLimit() int {
	if c.distributed != nil {
		return c.distributed.codec.limit
	}
	return maxBytes
}
func (q *DistributedClient) acquire(count, size int) error {
	q.admission.Lock()
	defer q.admission.Unlock()
	if count > q.maxPending-q.pending || size > q.maxPendingBytes-q.used {
		return ErrCapacity
	}
	q.pending += count
	q.used += size
	return nil
}
func (q *DistributedClient) release(count, size int) {
	q.admission.Lock()
	q.pending -= count
	q.used -= size
	q.admission.Unlock()
}
