package tammar

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ArchiveSink stores gzip pages under stable keys. Put must never overwrite.
// Verify compares both the source checksum and the stored data, returning false if absent.
// DeleteExpired must check identity before deleting an expired object.
type ArchiveSink interface {
	Put(context.Context, Object, io.ReadSeeker) error
	Verify(context.Context, Object) (bool, error)
	DeleteExpired(context.Context, Object) error
}

var archivePath = regexp.MustCompile(`^(group|dlq|bundle)/[a-f0-9]{64}/[a-f0-9]{64}\.tma\.gz$`)

const archiveChecksum = "tammar-data-sha256"

func statusCode(e error) int {
	var v interface{ HTTPStatusCode() int }
	if errors.As(e, &v) {
		return v.HTTPStatusCode()
	}
	return 0
}
func checksum(v []byte) string { return base64.StdEncoding.EncodeToString(v) }
func ptr(v any) *string {
	if s := str(v); s != "" {
		return &s
	}
	return nil
}

func (r *retention) upload(ctx context.Context, id string, count int, bundle bool, next func(int) (Object, []byte, error), stage func(Object) error) (Object, error) {
	file, e := os.CreateTemp(r.target.TemporaryDirectory, "tammar-*.gz")
	if e != nil {
		return nil, e
	}
	defer os.Remove(file.Name())
	defer file.Close()
	hash, sourceHash := sha256.New(), sha256.New()
	gzipWriter, e := gzip.NewWriterLevel(io.MultiWriter(file, hash), 3)
	if e != nil {
		return nil, e
	}
	out := io.MultiWriter(gzipWriter, sourceHash)
	sourceLength := 0
	write := func(data []byte) error {
		sourceLength += len(data)
		if sourceLength > r.target.MaxPageBytes {
			return errFrame
		}
		_, e := out.Write(data)
		return e
	}
	var key string
	type ref struct {
		index int
		group any
	}
	type identity struct {
		queue, id string
		digest    [32]byte
	}
	seen := make(map[identity]ref)
	var prefix [8]byte
	for i := 0; i < count; i++ {
		rec, payload, e := next(i)
		if e != nil {
			return nil, e
		}
		src := obj(rec["source"])
		if i == 0 {
			kind := str(src["kind"])
			scope := canonical(src)
			version := 1
			if bundle {
				kind = "bundle"
				version = 2
				scope = canonical([]any{src["namespace"], src["shard"]})
			}
			header := canonical(Object{"id": id, "source": src})
			key = fmt.Sprintf("%s%s/%x/%x.tma.gz", r.target.Prefix, kind, sha256.Sum256(scope), sha256.Sum256(header))
			if len(header) > 65536 || len(key) > 1024 || !r.valid(r.target.Bucket, key) {
				return nil, errFrame
			}
			if e = write([]byte(fmt.Sprintf("TAMMAR-ARCHIVE/%d\n", version))); e != nil {
				return nil, e
			}
			be.PutUint32(prefix[:], uint32(len(header)))
			if e = write(prefix[:4]); e != nil {
				return nil, e
			}
			if e = write(header); e != nil {
				return nil, e
			}
		}
		if !bundle {
			delete(rec, "source")
		} else if len(payload) > 0 {
			k := identity{str(src["queue"]), str(rec["id"]), sha256.Sum256(payload)}
			if prev, ok := seen[k]; ok {
				if prev.group != src["group"] {
					rec["payloadRef"] = prev.index
					payload = nil
				}
			} else {
				seen[k] = ref{i, src["group"]}
			}
		}
		header := canonical(rec)
		if len(header) < 1 || len(header) > 65536 {
			return nil, errFrame
		}
		be.PutUint32(prefix[:], uint32(len(header)))
		be.PutUint32(prefix[4:], uint32(len(payload)))
		if e = write(prefix[:]); e != nil {
			return nil, e
		}
		if e = write(header); e != nil {
			return nil, e
		}
		if e = write(payload); e != nil {
			return nil, e
		}
	}
	if e = gzipWriter.Close(); e != nil {
		return nil, e
	}
	length, e := file.Seek(0, io.SeekCurrent)
	if e != nil {
		return nil, e
	}
	digest, raw := checksum(hash.Sum(nil)), checksum(sourceHash.Sum(nil))
	cp := Object{"key": key, "bucket": r.target.Bucket, "length": length, "sourceLength": sourceLength, "checksumSHA256": digest, "sourceChecksumSHA256": raw}
	if e = stage(cp); e != nil {
		return nil, e
	}
	if _, e = file.Seek(0, io.SeekStart); e != nil {
		return nil, e
	}
	var putErr error
	if r.sink != nil {
		putErr = r.sink.Put(ctx, maps.Clone(cp), file)
	} else {
		_, putErr = r.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &r.target.Bucket, Key: &key, Body: file, IfNoneMatch: aws.String("*"), ContentType: aws.String("application/vnd.tammar.archive"), ContentEncoding: aws.String("gzip"), ContentLength: &length, ChecksumAlgorithm: types.ChecksumAlgorithmSha256, ChecksumSHA256: &digest, Metadata: map[string]string{archiveChecksum: raw}})
	}
	receipt, e := r.verify(ctx, cp)
	if receipt == nil {
		return nil, errors.Join(putErr, e, errors.New("tammar: could not verify archive"))
	}
	return receipt, e
}
func (r *retention) valid(bucket, key string) bool {
	return r.target.Bucket == bucket && strings.HasPrefix(key, r.target.Prefix) && archivePath.MatchString(key[len(r.target.Prefix):])
}
func (r *retention) head(ctx context.Context, key string, version *string) (*s3.HeadObjectOutput, error) {
	h, e := r.client.HeadObject(ctx, &s3.HeadObjectInput{Key: &key, Bucket: &r.target.Bucket, VersionId: version, ChecksumMode: types.ChecksumModeEnabled})
	if statusCode(e) == 404 {
		return nil, nil
	}
	return h, e
}
func (r *retention) readable() bool {
	_, ok := r.sink.(ArchivePageReader)
	return ok || r.client != nil
}

// readPage returns nil when the page is gone.
func (r *retention) readPage(ctx context.Context, receipt Object) ([]byte, error) {
	if reader, ok := r.sink.(ArchivePageReader); ok {
		return reader.ReadPage(ctx, maps.Clone(receipt))
	}
	key := str(receipt["key"])
	if !r.valid(str(receipt["bucket"]), key) {
		return nil, errFrame
	}
	in := &s3.GetObjectInput{Bucket: &r.target.Bucket, Key: &key, VersionId: ptr(receipt["versionId"]), ChecksumMode: types.ChecksumModeEnabled}
	if in.VersionId == nil {
		in.IfMatch = ptr(receipt["etag"])
	}
	out, e := r.client.GetObject(ctx, in)
	if c := statusCode(e); c == 404 || c == 412 {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	defer out.Body.Close()
	return io.ReadAll(io.LimitReader(out.Body, int64(2*max(archiveLimit, r.target.MaxPageBytes)+65)))
}
func (r *retention) verify(ctx context.Context, cp Object) (Object, error) {
	key := str(cp["key"])
	limit := num(cp["sourceLength"], -1)
	if !r.valid(str(cp["bucket"]), key) || limit < 1 || limit > 1<<30 || num(cp["length"], 0) < 1 || num(cp["length"], 0) > 2*limit+64 || len(str(cp["checksumSHA256"])) != 44 || len(str(cp["sourceChecksumSHA256"])) != 44 {
		return nil, errFrame
	}
	if r.sink != nil {
		found, err := r.sink.Verify(ctx, maps.Clone(cp))
		if err != nil || !found {
			return nil, err
		}
		return maps.Clone(cp), nil
	}
	head, e := r.head(ctx, key, nil)
	if e != nil || head == nil {
		return nil, e
	}
	length := aws.ToInt64(head.ContentLength)
	digest := aws.ToString(head.ChecksumSHA256)
	if length <= 0 || length > 2*limit+64 || head.ETag == nil || head.LastModified == nil || len(digest) != 44 {
		return nil, errFrame
	}
	if digest != cp["checksumSHA256"] || length != num(cp["length"], 0) {
		if head.Metadata[archiveChecksum] != cp["sourceChecksumSHA256"] {
			return nil, errFrame
		}
		got, e := r.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &r.target.Bucket, Key: &key, VersionId: head.VersionId, IfMatch: head.ETag, ChecksumMode: types.ChecksumModeEnabled})
		if e != nil {
			return nil, e
		}
		defer got.Body.Close()
		h, raw := sha256.New(), sha256.New()
		limited := &io.LimitedReader{R: got.Body, N: length + 1}
		reader, e := gzip.NewReader(io.TeeReader(limited, h))
		if e != nil {
			return nil, e
		}
		defer reader.Close()
		n, e := io.Copy(raw, io.LimitReader(reader, limit+1))
		if e != nil || n != limit || limited.N != 1 || checksum(h.Sum(nil)) != digest || checksum(raw.Sum(nil)) != cp["sourceChecksumSHA256"] {
			return nil, errFrame
		}
	}
	receipt := Object{"bucket": r.target.Bucket, "key": key, "length": length, "checksumSHA256": digest, "etag": *head.ETag, "lastModified": head.LastModified.UnixMilli()}
	if head.VersionId != nil {
		receipt["versionId"] = *head.VersionId
	}
	return receipt, nil
}
func (r *retention) expire(ctx context.Context, raw string) error {
	var row Object
	if json.Unmarshal([]byte(raw), &row) != nil {
		return errFrame
	}
	if cp := obj(row["uncommitted"]); cp != nil {
		receipt, e := r.verify(ctx, cp)
		if e != nil || receipt == nil {
			return e
		}
		row = receipt
		row["expiresAt"] = time.Now().UnixMilli()
	}
	key := str(row["key"])
	version := ptr(row["versionId"])
	expiry := num(row["expiresAt"], 0)
	if !r.valid(str(row["bucket"]), key) || expiry <= num(row["lastModified"], 0) || expiry > time.Now().UnixMilli() {
		return errFrame
	}
	if r.sink != nil {
		return r.sink.DeleteExpired(ctx, row)
	}
	h, e := r.head(ctx, key, version)
	if e != nil || h == nil {
		return e
	}
	if aws.ToString(h.ETag) != str(row["etag"]) || h.ETag == nil || h.LastModified == nil || h.LastModified.UnixMilli() != num(row["lastModified"], 0) || aws.ToString(h.ChecksumSHA256) != str(row["checksumSHA256"]) || h.ChecksumSHA256 == nil || aws.ToString(h.VersionId) != str(row["versionId"]) || aws.ToInt64(h.ContentLength) != num(row["length"], 0) {
		return nil
	}
	d := &s3.DeleteObjectInput{Bucket: &r.target.Bucket, Key: &key, VersionId: version}
	if version == nil || *version == "null" {
		d.IfMatch = h.ETag
	}
	_, e = r.client.DeleteObject(ctx, d)
	if statusCode(e) == 404 || statusCode(e) == 412 {
		return nil
	}
	return e
}
func readArchive(raw []byte, limit int) (Object, error) {
	if limit < 1 || limit > 1<<30 || len(raw) > 2*limit+64 {
		return nil, errFrame
	}
	z, e := gzip.NewReader(bytes.NewReader(raw))
	if e != nil {
		return nil, e
	}
	defer z.Close()
	data, e := io.ReadAll(io.LimitReader(z, int64(limit)+1))
	if e != nil || len(data) > limit || len(data) < 21 {
		return nil, errFrame
	}
	version := 1
	switch string(data[:17]) {
	case "TAMMAR-ARCHIVE/1\n":
	case "TAMMAR-ARCHIVE/2\n":
		version = 2
	default:
		return nil, errFrame
	}
	data = data[17:]
	header := func(n int) (Object, int, error) {
		if len(data) < n {
			return nil, 0, errFrame
		}
		size := int(be.Uint32(data))
		length := 0
		if n == 8 {
			length = int(be.Uint32(data[4:]))
		}
		if size < 1 || size > 65536 || len(data)-n < size+length {
			return nil, 0, errFrame
		}
		h := data[n : n+size]
		data = data[n+size:]
		var row Object
		if !utf8.Valid(h) || json.Unmarshal(h, &row) != nil || str(row["id"]) == "" {
			return nil, 0, errFrame
		}
		return row, length, nil
	}
	page, _, e := header(4)
	if e != nil {
		return nil, e
	}
	src := obj(page["source"])
	if src == nil || src["kind"] != "group" && src["kind"] != "dlq" || str(src["queue"]) == "" || str(src["namespace"]) == "" {
		return nil, errFrame
	}
	var records []Object
	budget := limit
	for len(data) != 0 {
		row, size, e := header(8)
		if e != nil || len(records) >= 65536 {
			return nil, errFrame
		}
		payload := data[:size:size]
		data = data[size:]
		s := obj(row["source"])
		if version == 2 && (s["kind"] != src["kind"] || s["namespace"] != src["namespace"] || s["shard"] != src["shard"] || str(s["queue"]) == "" || len(records) == 0 && (s["queue"] != src["queue"] || s["group"] != src["group"])) {
			return nil, errFrame
		}
		if v, ok := row["payloadRef"]; ok {
			i := int(num(v, -1))
			if version != 2 || size != 0 || i < 0 || i >= len(records) || len(records)-i >= 8192 {
				return nil, errFrame
			}
			ref := records[i]
			rs := obj(ref["source"])
			if ref["id"] != row["id"] || ref["payloadRef"] != nil || rs["queue"] != s["queue"] || rs["group"] == s["group"] {
				return nil, errFrame
			}
			b := ref["payload"].([]byte)
			if len(b) == 0 || len(b) > budget {
				return nil, errFrame
			}
			budget -= len(b)
			payload = bytes.Clone(b)
		}
		row["payload"] = payload
		records = append(records, row)
	}
	for _, v := range records {
		delete(v, "payloadRef")
	}
	page["version"] = version
	page["records"] = records
	return page, nil
}
