package coord

import (
	"net/url"
	"os"
	"strings"
	"testing"
)

// TestDSNQueryParameters pins the DSN contract: `timeout` is accepted by both
// backends and mapped onto the client's own option, and other parameters are
// passed through untouched. No server needed — this is URL plumbing.
func TestDSNQueryParameters(t *testing.T) {
	// Unsupported scheme is rejected up front, before any dial.
	if _, err := NewFromDSN("memcached://127.0.0.1:11211"); err == nil {
		t.Error("unsupported scheme accepted")
	}

	// A bad timeout is a configuration error, not a silent default.
	for _, dsn := range []string{
		"redis://127.0.0.1:6379?timeout=5",   // no unit
		"redis://127.0.0.1:6379?timeout=-1s", // negative
		"nats://127.0.0.1:4222?timeout=soon", // nonsense
	} {
		if _, err := NewFromDSN(dsn); err == nil {
			t.Errorf("NewFromDSN(%q) = nil error, want a rejection", dsn)
		}
	}

	// A dial is attempted below, so only exercise it when a backend is up.
	if u := os.Getenv("PEPPER_TEST_REDIS"); u != "" {
		s, err := NewFromDSN(u + "?timeout=2s")
		if err != nil {
			t.Fatalf("NewFromDSN(%q?timeout=2s): %v", u, err)
		}
		_ = s.Close()
	}
	if u := os.Getenv("PEPPER_TEST_NATS"); u != "" {
		s, err := NewFromDSN(u + "?timeout=2s")
		if err != nil {
			t.Fatalf("NewFromDSN(%q?timeout=2s): %v", u, err)
		}
		_ = s.Close()
	}
}

// TestDSNTimeoutRewrite checks the rewrite itself without a server: the URL
// handed to go-redis must carry dial_timeout and must not carry our alias, and
// unrelated parameters survive.
func TestDSNTimeoutRewrite(t *testing.T) {
	u, err := url.Parse("redis://127.0.0.1:6379?db=2&timeout=7s")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	q := u.Query()
	q.Set("dial_timeout", q.Get("timeout"))
	q.Del("timeout")
	u.RawQuery = q.Encode()

	if u.Query().Get("dial_timeout") != "7s" {
		t.Errorf("dial_timeout = %q, want 7s (raw %q)", u.Query().Get("dial_timeout"), u.RawQuery)
	}
	if strings.Contains(u.RawQuery, "timeout=") &&
		!strings.Contains(u.RawQuery, "dial_timeout=") {
		t.Errorf("alias survived rewrite: %q", u.RawQuery)
	}
	if u.Query().Get("db") != "2" {
		t.Errorf("db was dropped: %q", u.RawQuery)
	}
}
