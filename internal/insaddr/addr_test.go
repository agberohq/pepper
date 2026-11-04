package insaddr

import (
	"runtime"
	"testing"
	"time"
)

func TestParseTransport(t *testing.T) {
	tests := []struct {
		raw     string
		network string
		dial    string
		canon   string
	}{
		// Unix sockets, spelled every way operators spell them.
		{"unix:///tmp/tap.sock", "unix", "/tmp/tap.sock", "unix:///tmp/tap.sock"},
		{"file:///tmp/tap.sock", "unix", "/tmp/tap.sock", "unix:///tmp/tap.sock"},
		{"path:///tmp/tap.sock", "unix", "/tmp/tap.sock", "unix:///tmp/tap.sock"},
		{"/tmp/tap.sock", "unix", "/tmp/tap.sock", "unix:///tmp/tap.sock"},
		{"./tap.sock", "unix", "./tap.sock", "unix://./tap.sock"},

		// sniffed values with no slash must be a path when marked explicit.
		{"path://tap.sock", "unix", "./tap.sock", "unix://./tap.sock"},

		// TCP, IPv4 and bracketed IPv6.
		{"tcp://127.0.0.1:9100", "tcp", "127.0.0.1:9100", "tcp://127.0.0.1:9100"},
		{"tcp://[::1]:9100", "tcp", "[::1]:9100", "tcp://[::1]:9100"},
		{"127.0.0.1:9100", "tcp", "127.0.0.1:9100", "tcp://127.0.0.1:9100"},
		{"localhost:0", "tcp", "localhost:0", "tcp://localhost:0"},
	}

	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			a, err := Parse(tc.raw)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.raw, err)
			}
			if a.Kind != KindTransport {
				t.Errorf("Kind = %v, want transport", a.Kind)
			}
			if a.Network() != tc.network {
				t.Errorf("Network() = %q, want %q", a.Network(), tc.network)
			}
			if a.DialString() != tc.dial {
				t.Errorf("DialString() = %q, want %q", a.DialString(), tc.dial)
			}
			if a.String() != tc.canon {
				t.Errorf("String() = %q, want %q", a.String(), tc.canon)
			}
		})
	}
}

func TestParseDiscovery(t *testing.T) {
	tests := []struct {
		raw    string
		scheme Scheme
		canon  string
	}{
		{"auto", SchemeAuto, "auto"},
		{"AUTO", SchemeAuto, "auto"},
		{"mesh", SchemeMesh, "mesh"},
		{"name@build-worker", SchemeName, "name@build-worker"},
		{"redis://prod-redis:6379", SchemeRedis, "redis://prod-redis:6379"},
		{"redis://:pass@h:6379/2?timeout=5s", SchemeRedis, "redis://:pass@h:6379/2?timeout=5s"},
		{"nats://token@nats:4222", SchemeNATS, "nats://token@nats:4222"},
	}

	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			a, err := Parse(tc.raw)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.raw, err)
			}
			if a.Kind != KindDiscovery {
				t.Errorf("Kind = %v, want discovery", a.Kind)
			}
			if a.Scheme != tc.scheme {
				t.Errorf("Scheme = %q, want %q", a.Scheme, tc.scheme)
			}
			if a.Network() != "" || a.DialString() != "" {
				t.Errorf("discovery address must not be dialable (network=%q dial=%q)",
					a.Network(), a.DialString())
			}
			if a.String() != tc.canon {
				t.Errorf("String() = %q, want %q", a.String(), tc.canon)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	for _, raw := range []string{
		"",
		"   ",
		"name@",
		"tcp://127.0.0.1",     // no port
		"tcp://:9100",         // no host
		"tcp://h:notaport",    // port is not a number
		"unix://",             // no path
		"tap.sock",            // no slash, not host:port — needs path://
		"grpc://127.0.0.1:80", // unknown scheme
	} {
		if _, err := Parse(raw); err == nil {
			t.Errorf("Parse(%q) = nil error, want a diagnostic", raw)
		}
	}
}

// TestWindowsPathParsing pins the Windows spellings a runner or operator can
// type: a drive-literal bare path, and a drive path inside unix:// or path://
// (where url.Parse otherwise reads the drive stem as a port). Expectations are
// per-GOOS because the drive form itself only means something on Windows.
func TestWindowsPathParsing(t *testing.T) {
	want := func(posix, win string) string {
		if runtime.GOOS == "windows" {
			return win
		}
		return posix
	}
	cases := []struct {
		raw  string
		want string
	}{
		{`C:\temp\tap.sock`, want("", `C:\temp\tap.sock`)},
		{`unix://C:\temp\tap.sock`, want("/C:/temp/tap.sock", `C:/temp/tap.sock`)},
		// path://C:\... parses everywhere: the separator retry is a parsing
		// behavior, not a platform gate, and the drive spelling survives the
		// host+path fold without the relative ./ prefix.
		{`path://C:\temp\tap.sock`, `C:/temp/tap.sock`},
	}
	for _, c := range cases {
		a, err := Parse(c.raw)
		if err != nil {
			if c.want == "" {
				continue
			}
			t.Errorf("Parse(%q): %v", c.raw, err)
			continue
		}
		if c.want == "" {
			t.Errorf("Parse(%q) = nil error, want a diagnostic on POSIX", c.raw)
			continue
		}
		if a.Path != c.want {
			t.Errorf("Parse(%q).Path = %q, want %q", c.raw, a.Path, c.want)
		}
	}
}

// TestCanonicalRoundTrip pins the invariant the CLI relies on when it prints an
// address back to the operator: String() must re-parse to the same address.
func TestCanonicalRoundTrip(t *testing.T) {
	for _, raw := range []string{
		"unix:///tmp/x.sock", "/tmp/x.sock", "file:///tmp/x.sock", "path:///tmp/x.sock",
		"tcp://127.0.0.1:9100", "tcp://[::1]:9100", "127.0.0.1:9",
		"auto", "mesh", "name@build-worker",
	} {
		a, err := Parse(raw)
		if err != nil {
			t.Fatalf("Parse(%q): %v", raw, err)
		}
		b, err := Parse(a.String())
		if err != nil {
			t.Fatalf("re-parse of canonical %q (from %q): %v", a.String(), raw, err)
		}
		if a.String() != b.String() {
			t.Errorf("unstable canonical form: %q → %q → %q", raw, a.String(), b.String())
		}
		if a.Network() != b.Network() || a.DialString() != b.DialString() {
			t.Errorf("round trip changed dial target: %q/%q → %q/%q",
				a.Network(), a.DialString(), b.Network(), b.DialString())
		}
	}
}

// TestAddressQueryParameters covers ?timeout=, the one transport parameter the
// grammar accepts — dial and query deadlines come from it.
func TestAddressQueryParameters(t *testing.T) {
	ok := []struct {
		raw     string
		timeout time.Duration
		canon   string
	}{
		{"tcp://127.0.0.1:9100?timeout=30s", 30 * time.Second, "tcp://127.0.0.1:9100?timeout=30s"},
		{"unix:///tmp/x.sock?timeout=500ms", 500 * time.Millisecond, "unix:///tmp/x.sock?timeout=500ms"},
		{"path:///tmp/x.sock?timeout=2s", 2 * time.Second, "unix:///tmp/x.sock?timeout=2s"},
	}
	for _, tc := range ok {
		a, err := Parse(tc.raw)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.raw, err)
		}
		got, has := a.Timeout()
		if !has || got != tc.timeout {
			t.Errorf("Parse(%q).Timeout() = %v/%v, want %v/true", tc.raw, got, has, tc.timeout)
		}
		if a.String() != tc.canon {
			t.Errorf("Parse(%q).String() = %q, want %q", tc.raw, a.String(), tc.canon)
		}
		// The canonical form has to survive a re-parse with its parameters.
		b, err := Parse(a.String())
		if err != nil {
			t.Fatalf("re-parse %q: %v", a.String(), err)
		}
		if bt, _ := b.Timeout(); bt != tc.timeout {
			t.Errorf("round trip lost timeout: %v → %v", tc.timeout, bt)
		}
	}

	// A bare address has no query slot; the timeout must come from a scheme.
	if a, err := Parse("127.0.0.1:9100"); err != nil {
		t.Fatalf("Parse bare: %v", err)
	} else if _, has := a.Timeout(); has {
		t.Error("bare host:port should not report a timeout")
	}

	bad := []string{
		"tcp://127.0.0.1:9100?timeout=5",       // no unit
		"tcp://127.0.0.1:9100?timeout=0s",      // not positive
		"tcp://127.0.0.1:9100?timout=5s",       // typo must not be ignored
		"tcp://127.0.0.1:9100?timeout=5s&db=2", // db is not a transport param
		"unix:///tmp/x.sock?timeout=yesterday", // nonsense
	}
	for _, raw := range bad {
		if _, err := Parse(raw); err == nil {
			t.Errorf("Parse(%q) = nil error, want a rejection", raw)
		}
	}
}

func TestIsLoopback(t *testing.T) {
	loopback := []string{"127.0.0.1", "::1", "[::1]", "localhost", "LOCALHOST"}
	for _, h := range loopback {
		if !IsLoopback(h) {
			t.Errorf("IsLoopback(%q) = false, want true", h)
		}
	}
	external := []string{"0.0.0.0", "10.1.2.3", "example.com", "", "[::]"}
	for _, h := range external {
		if IsLoopback(h) {
			t.Errorf("IsLoopback(%q) = true, want false", h)
		}
	}
}
