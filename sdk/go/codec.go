package tammar

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	magic     = "\x89PGQ\r\n\x1a\n"
	maxBytes  = 16 << 20
	pageBytes = 64 << 20
)

var (
	be       = binary.BigEndian
	errFrame = errors.New("tammar: invalid frame")
	// Each codec serves one call at a time. The pools hold as many as are in
	// use at once, so payloads compress in parallel without a table per core.
	encoders = encoderPool(zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithLowerEncoderMem(true))
	decoders = sync.Pool{New: func() any {
		d, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
			zstd.WithDecoderMaxMemory(maxBytes), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			panic(err)
		}
		return d
	}}
	scratch = sync.Pool{New: func() any { return new([]byte) }}
)

func encoderPool(options ...zstd.EOption) *sync.Pool {
	options = append(options, zstd.WithEncoderConcurrency(1), zstd.WithSingleSegment(true),
		zstd.WithEncoderCRC(true), zstd.WithWindowSize(1<<20))
	return &sync.Pool{New: func() any {
		e, err := zstd.NewWriter(nil, options...)
		if err != nil {
			panic(err)
		}
		return e
	}}
}

// Stop at either frame limit. A large payload need not force all the other
// events in the publication onto the individual-message path.
func (q *Client) encodeFrame(events []Event) ([]byte, int) {
	size := 20
	for i := range events {
		next := size + 4 + len(events[i].Payload)
		if next > maxBytes {
			if i == 0 {
				return nil, 0
			}
			events = events[:i]
			break
		}
		size = next
	}
	// Reserve the envelope up front so incompressible frames need no second copy.
	b := make([]byte, size+18)
	raw := b[14 : len(b)-4]
	be.PutUint32(raw, 1)
	be.PutUint32(raw[8:], 17)
	be.PutUint32(raw[12:], uint32(len(events)))
	be.PutUint32(raw[16:], 1)
	off := 20
	for i := range events {
		body := events[i].Payload
		be.PutUint32(raw[off:], uint32(len(body)))
		off += 4 + copy(raw[off+4:], body)
	}
	return q.envelope(raw, b), len(events)
}

func (q *Client) envelope(raw, b []byte) []byte {
	size := len(raw)
	kind := byte(2)
	threshold, savings := 512, 32
	if q.distributed != nil {
		threshold = q.distributed.codec.threshold
		savings = q.distributed.codec.savings
	}
	if q.compress && size >= threshold && size >= savings+18 {
		tmp := scratch.Get().(*[]byte)
		pool := encoders
		if q.distributed != nil && q.distributed.codec.level != 1 {
			pool = q.distributed.codec.custom
		}
		enc := pool.Get().(*zstd.Encoder)
		compressed := enc.EncodeAll(raw, (*tmp)[:0])
		pool.Put(enc)
		if len(compressed)+18+savings <= size {
			kind = 1
			n := 18 + len(compressed)
			if n*4 < cap(b) || b == nil {
				b = make([]byte, n)
			} else {
				b = b[:n]
			}
			copy(b[14:], compressed)
		}
		if cap(compressed) <= 256<<10 {
			*tmp = compressed
			scratch.Put(tmp)
		}
	}
	if b == nil {
		return nil
	}
	copy(b, magic)
	b[8], b[9] = 1, kind
	be.PutUint32(b[10:], uint32(size))
	be.PutUint32(b[len(b)-4:], crc32.ChecksumIEEE(b[:len(b)-4]))
	return b
}

// Individual bodies own writable storage. Frame decoding may retain an
// immutable view of the wire data until the requested bodies are copied.
func decodeBody(w []byte, encoded, shared bool, budget *int) ([]byte, error) {
	if !encoded || (!shared && !bytes.HasPrefix(w, []byte(magic))) {
		if len(w) > maxBytes || len(w) > *budget {
			return nil, errFrame
		}
		*budget -= len(w)
		return bytes.Clone(w), nil
	}
	if len(w) < 18 || len(w) > maxBytes+18 || !bytes.HasPrefix(w, []byte(magic)) || w[8] != 1 {
		return nil, errFrame
	}
	size := int(be.Uint32(w[10:]))
	if size < 0 || size > maxBytes || size > *budget || be.Uint32(w[len(w)-4:]) != crc32.ChecksumIEEE(w[:len(w)-4]) {
		return nil, errFrame
	}
	*budget -= size
	raw := w[14 : len(w)-4]
	if w[9] != 1 {
		if len(raw) != size || (shared && w[9] != 2) || (!shared && (w[9] != 0 || !bytes.HasPrefix(raw, []byte(magic)))) {
			return nil, errFrame
		}
		if shared {
			return raw, nil
		}
		return bytes.Clone(raw), nil
	}
	var h zstd.Header
	if len(w) > size || h.Decode(raw) != nil || !h.HasFCS || !h.HasCheckSum || h.FrameContentSize != uint64(size) || h.DictionaryID != 0 || !oneFrame(raw, h.HeaderSize) {
		return nil, errFrame
	}
	dec := decoders.Get().(*zstd.Decoder)
	body, err := dec.DecodeAll(raw, make([]byte, 0, size))
	decoders.Put(dec)
	if err != nil || len(body) != size {
		return nil, errFrame
	}
	return body, nil
}

// Reject trailing frames, including a second empty frame.
func oneFrame(raw []byte, start int) bool {
	end := len(raw) - 4
	for start+3 <= end {
		block := int(raw[start]) | int(raw[start+1])<<8 | int(raw[start+2])<<16
		length := block >> 3
		switch (block >> 1) & 3 {
		case 1:
			length = 1
		case 3:
			return false
		}
		start += 3 + length
		if block&1 != 0 {
			return start == end
		}
	}
	return false
}

func unpack(m message, budget *int, readOnly bool) ([][]byte, error) {
	wire, err := m.AsBytes()
	if err != nil {
		return nil, err
	}
	return frameBodies(wire, budget, readOnly)
}
func decodeFrame(wire []byte, budget *int) ([][]byte, error) {
	return frameBodies(wire, budget, false)
}
func frameBodies(wire []byte, budget *int, readOnly bool) ([][]byte, error) {
	raw, err := decodeBody(wire, true, true, budget)
	if err != nil || len(raw) < 20 || be.Uint32(raw) != 1 || be.Uint32(raw[4:]) != 0 || be.Uint32(raw[8:]) != 17 || be.Uint32(raw[16:]) != 1 {
		return nil, errFrame
	}
	n := int(be.Uint32(raw[12:]))
	if n < 1 || n > 64 {
		return nil, errFrame
	}
	if !readOnly && wire[9] == 2 {
		raw = bytes.Clone(raw)
	}
	bodies := make([][]byte, n)
	raw = raw[20:]
	for i := range bodies {
		if len(raw) < 4 {
			return nil, errFrame
		}
		l := int(be.Uint32(raw))
		raw = raw[4:]
		if l < 0 || l > len(raw) {
			return nil, errFrame
		}
		bodies[i] = raw[:l:l]
		raw = raw[l:]
	}
	if len(raw) != 0 {
		return nil, errFrame
	}
	return bodies, nil
}
