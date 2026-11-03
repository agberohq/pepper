// Package coord abstracts the coordination backend behind a small key-value
// and work-queue interface.
//
// DSNs carry backend configuration as query parameters, in the dialect each
// client library speaks, plus one alias this package normalises:
//
//	redis://host:6379?db=2&pool_size=20&timeout=5s
//	nats://host:4222?timeout=5s
//
// `timeout` is the dial timeout. Redis calls that option dial_timeout, so
// NewFromDSN rewrites it instead of making the operator remember which backend
// spells it which way. Other parameters are passed through untouched.
package coord

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

// DefaultDialTimeout applies when a DSN does not ask for one.
const DefaultDialTimeout = 5 * time.Second

// NewFromDSN opens the backend named by scheme.
//
//	scheme "redis" → NewRedis
//	scheme "nats"  → NewNATS
//
// The returned store is connected and ready; callers own Close.
func NewFromDSN(dsn string) (Store, error) {
	u, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil {
		return nil, fmt.Errorf("coord: invalid DSN: %w", err)
	}

	q := u.Query()
	if v := q.Get("timeout"); v != "" {
		if d, err := time.ParseDuration(v); err != nil || d <= 0 {
			return nil, fmt.Errorf("coord: DSN %q has an invalid timeout %q (want e.g. 5s)", dsn, v)
		}
	}

	switch strings.ToLower(u.Scheme) {
	case "redis", "rediss":
		// go-redis only understands dial_timeout, so translate our alias into
		// it. Everything else (db, pool_size, tls settings, …) is left alone.
		if v := q.Get("timeout"); v != "" {
			q.Set("dial_timeout", v)
			q.Del("timeout")
			u.RawQuery = q.Encode()
		}
		return NewRedis(u.String())
	case "nats", "tls":
		timeout := DefaultDialTimeout
		if v := q.Get("timeout"); v != "" {
			timeout, _ = time.ParseDuration(v) // validated above
			q.Del("timeout")
			u.RawQuery = q.Encode()
		}
		return NewNATSWithTimeout(u.String(), timeout)
	default:
		return nil, fmt.Errorf("coord: DSN %q has unsupported scheme %q — want redis:// or nats://",
			dsn, u.Scheme)
	}
}
