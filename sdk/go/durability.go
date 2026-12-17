package tammar

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/valkey-io/valkey-go"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

var errDurability = errors.New("tammar: expected healthy AOF with appendfsync always and noeviction")

func connectionOptions(o Options, opts *valkey.ClientOption) error {
	if o.RequireAOF && o.Cluster {
		return errInvalid
	}
	if o.CommandTimeoutMS == 0 {
		o.CommandTimeoutMS = 10000
	}
	if o.ConnectTimeoutMS == 0 {
		o.ConnectTimeoutMS = 5000
	}
	if o.CommandTimeoutMS < 1 || o.ConnectTimeoutMS < 1 || o.CommandTimeoutMS > 2147483647 || o.ConnectTimeoutMS > 2147483647 {
		return errInvalid
	}
	opts.ConnWriteTimeout = time.Duration(o.CommandTimeoutMS) * time.Millisecond
	opts.Dialer.Timeout = time.Duration(min(o.ConnectTimeoutMS, o.CommandTimeoutMS)) * time.Millisecond
	if len(o.CA) > 0 {
		if opts.TLSConfig == nil {
			return errInvalid
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(o.CA) {
			return errInvalid
		}
		opts.TLSConfig.RootCAs = pool
	}
	if !o.RequireAOF {
		return nil
	}
	user, password := opts.Username, opts.Password
	// Validate each physical connection, including automatic reconnects, before client use.
	opts.DialCtxFn = func(ctx context.Context, addr string, dialer *net.Dialer, secure *tls.Config) (net.Conn, error) {
		var conn net.Conn
		var e error
		if secure != nil {
			conn, e = (&tls.Dialer{NetDialer: dialer, Config: secure}).DialContext(ctx, "tcp", addr)
		} else {
			conn, e = dialer.DialContext(ctx, "tcp", addr)
		}
		if e != nil {
			return nil, e
		}
		if conn.SetDeadline(time.Now().Add(opts.ConnWriteTimeout)) != nil || !durable(conn, user, password) || conn.SetDeadline(time.Time{}) != nil {
			conn.Close()
			return nil, errDurability
		}
		return conn, nil
	}
	return nil
}
func durable(conn net.Conn, user, password string) bool {
	writer, reader := bufio.NewWriter(conn), bufio.NewReader(conn)
	command := func(args ...string) {
		fmt.Fprintf(writer, "*%d\r\n", len(args))
		for _, s := range args {
			fmt.Fprintf(writer, "$%d\r\n%s\r\n", len(s), s)
		}
	}
	auth := user != "" || password != ""
	if auth {
		if user != "" {
			command("AUTH", user, password)
		} else {
			command("AUTH", password)
		}
	}
	command("CONFIG", "GET", "appendonly", "appendfsync", "no-appendfsync-on-rewrite", "maxmemory-policy")
	command("INFO", "persistence")
	if writer.Flush() != nil {
		return false
	}
	line := func() string {
		s, e := reader.ReadSlice('\n')
		if e != nil {
			return ""
		}
		return strings.TrimSuffix(string(s), "\r\n")
	}
	bulk := func() string {
		s := line()
		if !strings.HasPrefix(s, "$") {
			return ""
		}
		n, e := strconv.Atoi(s[1:])
		if e != nil || n < 1 || n > 1<<20 {
			return ""
		}
		body := make([]byte, n+2)
		if _, e = io.ReadFull(reader, body); e != nil || string(body[n:]) != "\r\n" {
			return ""
		}
		return string(body[:n])
	}
	if auth && line() != "+OK" || line() != "*8" {
		return false
	}
	v := map[string]string{}
	for range 4 {
		k := bulk()
		v[k] = bulk()
	}
	info := "\n" + strings.ReplaceAll(bulk(), "\r\n", "\n")
	return v["appendonly"] == "yes" && v["appendfsync"] == "always" && v["no-appendfsync-on-rewrite"] == "no" && v["maxmemory-policy"] == "noeviction" && strings.Contains(info, "\naof_enabled:1\n") && strings.Contains(info, "\naof_last_write_status:ok\n")
}
