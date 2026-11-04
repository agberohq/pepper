package inspect

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/agberohq/pepper/internal/insaddr"
)

// TestInspectorTimeoutOption covers the other half of the timeout story: a host
// that prefers the option over ?timeout=, and the rule that the address wins
// when both are present.
func TestInspectorTimeoutOption(t *testing.T) {
	withTempRegistry(t)

	dir, err := os.MkdirTemp("", "ins")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "tap.sock")

	tests := []struct {
		name  string
		query string
		opts  []Option
		want  time.Duration
	}{
		{name: "option only", opts: []Option{Timeout(3 * time.Second)}, want: 3 * time.Second},
		{name: "address wins", query: "?timeout=750ms", opts: []Option{Timeout(3 * time.Second)}, want: 750 * time.Millisecond},
		{name: "zero option ignored", opts: []Option{Timeout(0)}, want: defaultQueryTimeout},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ins, err := New("unix://"+sock+tc.query, tc.opts...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer func() { _ = ins.Close() }()

			if ins.queryTimeout != tc.want {
				t.Errorf("queryTimeout = %v, want %v", ins.queryTimeout, tc.want)
			}
		})
	}
}

// TestNewQueryTimeout covers ?timeout= on the bind address: the inspector uses
// it as the deadline for writing a query reply, and rejects typos rather than
// silently defaulting.
func TestNewQueryTimeout(t *testing.T) {
	withTempRegistry(t)

	tests := []struct {
		name    string
		query   string
		want    time.Duration
		wantErr bool
	}{
		{name: "default", query: "", want: defaultQueryTimeout},
		{name: "explicit", query: "?timeout=500ms", want: 500 * time.Millisecond},
		{name: "longer", query: "?timeout=90s", want: 90 * time.Second},
		{name: "bad unit", query: "?timeout=5", wantErr: true},
		{name: "bad key", query: "?timout=5s", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Short temp dir: the socket path has a ~104 byte limit on macOS.
			dir, err := os.MkdirTemp("", "ins")
			if err != nil {
				t.Fatalf("MkdirTemp: %v", err)
			}
			defer os.RemoveAll(dir)

			raw := "unix://" + filepath.Join(dir, "tap.sock") + tc.query
			ins, err := New(raw)
			if tc.wantErr {
				if err == nil {
					_ = ins.Close()
					t.Fatalf("New(%q) = nil error, want a rejection", raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("New(%q): %v", raw, err)
			}
			defer func() { _ = ins.Close() }()

			if ins.queryTimeout != tc.want {
				t.Errorf("queryTimeout = %v, want %v", ins.queryTimeout, tc.want)
			}
			// The bound address keeps its parameters so clients see them.
			// Address.String() always uses forward slashes, so normalise the
			// expected value on Windows before comparing.
			want := raw
			if runtime.GOOS == "windows" {
				want = strings.ReplaceAll(want, "\\", "/")
			}
			if got := ins.Addr(); got != want {
				t.Errorf("Addr() = %q, want %q", got, want)
			}
			if _, perr := insaddr.Parse(ins.Addr()); perr != nil {
				t.Fatalf("Addr() no longer parses: %v", perr)
			}
		})
	}
}
