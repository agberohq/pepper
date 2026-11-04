// Package insaddr parses and canonicalises inspector addresses.
//
// One grammar is shared by the CLI (--socket) and the server
// (pepper.WithInspector), so both ends speak the same dialect. Transport
// schemes dial a tap directly; discovery schemes resolve to a transport scheme
// first and are never dialled themselves.
//
//	unix:///path/tap.sock      transport  Unix domain socket
//	file:///path/tap.sock      transport  alias of unix://
//	path:///path/tap.sock      transport  explicit path (defeats sniffing)
//	/tmp/tap.sock, ./tap.sock  transport  bare path shorthand
//
// A socket has one canonical spelling, unix:// — `path://` only means "do not
// sniff this, it is a path". Relative paths keep their ./ prefix.
//
//	tcp://127.0.0.1:9100       transport  TCP, IPv4
//	tcp://[::1]:9100           transport  TCP, bracketed IPv6
//	host:port                  transport  bare host:port shorthand
//	auto                       discovery  resolve locally (see docs)
//	name@build-worker          discovery  local instance registry
//	redis://host:6379          discovery  taps announced in that Redis
//	nats://host:4222           discovery  taps announced on that NATS
//	mesh                       discovery  coord DSN from env or registry
//
// Transport addresses accept one query parameter, so per-connection tuning needs
// no extra flag:
//
//	tcp://127.0.0.1:9100?timeout=30s   dial and per-query deadline
//	unix:///tmp/tap.sock?timeout=90s   same, for a slow host
//
// Discovery DSNs pass their query string to the backend client unchanged, plus
// the normalised `timeout` alias — see package coord.
package insaddr

import (
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"net"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Kind separates addresses that can be dialled from addresses that must be
// resolved into one first.
type Kind int

const (
	// KindTransport dials a tap directly.
	KindTransport Kind = iota
	// KindDiscovery produces a transport address; it is never dialled itself.
	KindDiscovery
)

func (k Kind) String() string {
	if k == KindTransport {
		return config.KindTransportLabel
	}
	return config.KindDiscoveryLabel
}

// Scheme is the parsed address family.
type Scheme string

const (
	SchemeUnix  Scheme = config.SchemeUnix
	SchemeTCP   Scheme = config.SchemeTCP
	SchemeAuto  Scheme = config.ArgAuto
	SchemeName  Scheme = "name"
	SchemeRedis Scheme = config.SchemeRedis
	SchemeNATS  Scheme = config.SchemeNATS
	SchemeMesh  Scheme = config.ArgMesh
)

// Address is a parsed inspector address. Use Parse to build one and String for
// the canonical spelling (safe to print back to the operator).
type Address struct {
	// Raw is what the operator typed, kept for error messages.
	Raw string

	Scheme Scheme
	Kind   Kind

	// Path is the socket path for unix addresses.
	Path string

	// Host and Port are set for tcp addresses. Port is a string so "0" and
	// "absent" stay distinguishable.
	Host string
	Port string

	// Name is set for name@<name> addresses.
	Name string

	// DSN carries discovery addresses verbatim (credentials, query params) so
	// they can be handed to the backend client unchanged.
	DSN *url.URL

	// Query holds transport parameters such as ?timeout=30s. Unknown keys are an
	// error rather than a silent no-op.
	Query url.Values
}

// addressParams are the query parameters a transport address may carry:
// timeout=30s sets the dial and per-query deadline.
var addressParams = map[string]bool{
	config.QueryTimeout: true,
}

// Timeout returns the deadline asked for in the address, if any.
func (a Address) Timeout() (time.Duration, bool) {
	if len(a.Query) == 0 {
		return 0, false
	}
	raw := strings.TrimSpace(a.Query.Get(config.QueryTimeout))
	if raw == "" {
		return 0, false
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, false
	}
	return d, true
}

// withQuery copies u for a transport address and validates its parameters.
func withQuery(raw string, u *url.URL) (url.Values, error) {
	q := u.Query()
	for k := range q {
		if !addressParams[k] {
			return nil, fmt.Errorf(
				"inspector address %q has unsupported parameter %q — supported: timeout", raw, k)
		}
	}
	if v := q.Get(config.QueryTimeout); v != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("inspector address %q has an invalid timeout %q (want e.g. 30s)", raw, v)
		}
	}
	if len(q) == 0 {
		return nil, nil
	}
	return q, nil
}

// Parse classifies raw into an Address. Bare values are sniffed: anything with
// a slash (or starting with a dot) is a path, anything else must be host:port.
func Parse(raw string) (Address, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return Address{}, fmt.Errorf("empty inspector address")
	}

	lower := strings.ToLower(trimmed)
	switch lower {
	case config.ArgAuto:
		return Address{Raw: raw, Scheme: SchemeAuto, Kind: KindDiscovery}, nil
	case config.ArgMesh:
		return Address{Raw: raw, Scheme: SchemeMesh, Kind: KindDiscovery}, nil
	}

	if strings.HasPrefix(lower, config.NamePrefix) {
		name := strings.TrimSpace(trimmed[len(config.NamePrefix):])
		if name == "" {
			return Address{}, fmt.Errorf("inspector address %q has no instance name", raw)
		}
		return Address{Raw: raw, Scheme: SchemeName, Kind: KindDiscovery, Name: name}, nil
	}

	if strings.Contains(trimmed, config.SchemeSep) {
		return parseURL(raw, trimmed)
	}

	// Bare value: sniff.
	if path := isPathy(trimmed); path {
		return Address{Raw: raw, Scheme: SchemeUnix, Kind: KindTransport, Path: trimmed}, nil
	}
	if host, port, err := net.SplitHostPort(trimmed); err == nil && isPort(port) {
		// Bare host:port carries no parameters — use tcp://host:port?timeout=… .
		return Address{Raw: raw, Scheme: SchemeTCP, Kind: KindTransport, Host: host, Port: port}, nil
	}
	return Address{}, fmt.Errorf(
		"cannot tell what %q is: neither a socket path (no %q) nor host:port — "+
			"use path:// or tcp:// to be explicit", raw, "/")
}

// isPathy reports whether a bare address should be sniffed as a socket path:
// a leading dot, or any forward slash. On Windows a backslash counts as a
// separator too.
func isPathy(raw string) bool {
	if strings.HasPrefix(raw, ".") || strings.ContainsRune(raw, '/') {
		return true
	}
	return runtime.GOOS == config.GOOSWindows && strings.ContainsRune(raw, '\\')
}

func parseURL(raw, trimmed string) (Address, error) {
	u, err := url.Parse(trimmed)
	if err != nil && strings.ContainsRune(trimmed, '\\') {
		// A Windows path inside a URL (unix://C:\tmp\tap.sock) is read as a
		// port by url.Parse. Swap separators for parsing; the Windows drive
		// spelling below puts the path back afterwards.
		u, err = url.Parse(strings.ReplaceAll(trimmed, "\\", "/"))
	}
	if err != nil {
		return Address{}, fmt.Errorf("invalid inspector address %q: %w", raw, err)
	}

	switch strings.ToLower(u.Scheme) {
	case config.SchemeUnix, config.SchemeFile:
		// unix:///tmp/x → Path=/tmp/x; file://tmp/x and unix://tmp/x are read as
		// absolute paths too, which is what people mean when they write them.
		path := u.Path
		if u.Host != "" {
			path = "/" + u.Host + u.Path
		}
		// A Windows drive path reads as /C:/Users after URL folding; the
		// listener wants C:\Users, so drop the leading slash there. Unambiguous
		// on Windows, where a POSIX path cannot be spelled that way with a
		// drive letter.
		if runtime.GOOS == config.GOOSWindows && len(path) > 2 &&
			path[0] == '/' && path[2] == ':' {
			path = path[1:]
		}
		if path == "" {
			return Address{}, fmt.Errorf("inspector address %q has no socket path", raw)
		}
		q, err := withQuery(raw, u)
		if err != nil {
			return Address{}, err
		}
		return Address{Raw: raw, Scheme: SchemeUnix, Kind: KindTransport, Path: path, Query: q}, nil

	case config.SchemePath:
		path := u.Path
		if u.Host != "" {
			path = u.Host + u.Path
			// path://tap.sock is relative to the working directory; an absolute
			// drive spelling from a Windows path is not.
			isDrive := len(path) > 1 && path[0] != '/' && strings.ContainsRune(path, ':') &&
				strings.ContainsRune(path[:2], ':')
			if !strings.HasPrefix(path, "/") && !strings.HasPrefix(path, ".") && !isDrive {
				path = "./" + path
			}
		}
		if path == "" {
			return Address{}, fmt.Errorf("inspector address %q has no path", raw)
		}
		q, err := withQuery(raw, u)
		if err != nil {
			return Address{}, err
		}
		return Address{Raw: raw, Scheme: SchemeUnix, Kind: KindTransport, Path: path, Query: q}, nil

	case config.SchemeTCP:
		host := u.Hostname()
		port := u.Port()
		if host == "" || port == "" {
			return Address{}, fmt.Errorf("inspector address %q needs host and port (tcp://host:port)", raw)
		}
		if !isPort(port) {
			return Address{}, fmt.Errorf("inspector address %q has a non-numeric port %q", raw, port)
		}
		q, err := withQuery(raw, u)
		if err != nil {
			return Address{}, err
		}
		return Address{Raw: raw, Scheme: SchemeTCP, Kind: KindTransport, Host: host, Port: port, Query: q}, nil

	case config.SchemeRedis, config.SchemeNATS:
		scheme := SchemeRedis
		if strings.EqualFold(u.Scheme, "nats") {
			scheme = SchemeNATS
		}
		return Address{Raw: raw, Scheme: scheme, Kind: KindDiscovery, DSN: u}, nil

	default:
		return Address{}, fmt.Errorf(
			"unknown inspector scheme %q — want unix, file, path, tcp, auto, mesh, "+
				"name@<name>, redis or nats", u.Scheme)
	}
}

// Network returns the net.Dial/Listen network for a transport address, or ""
// for a discovery address (which has to be resolved first).
func (a Address) Network() string {
	switch a.Scheme {
	case SchemeUnix:
		return config.SchemeUnix
	case SchemeTCP:
		return config.SchemeTCP
	default:
		return ""
	}
}

// DialString is what net.Dial and net.Listen want. Discovery addresses return
// "" — resolve them first.
func (a Address) DialString() string {
	switch a.Scheme {
	case SchemeUnix:
		return a.Path
	case SchemeTCP:
		return net.JoinHostPort(a.Host, a.Port)
	default:
		return ""
	}
}

// IsDiscovery reports whether this address still needs resolving.
func (a Address) IsDiscovery() bool { return a.Kind == KindDiscovery }

// String is the canonical spelling: unix:// for sockets (file:// is folded in),
// tcp:// for TCP, and the operator's word for discovery schemes.
func (a Address) String() string {
	switch a.Scheme {
	case SchemeUnix:
		// file:// and bare paths both print as unix://, the one canonical form.
		return "unix://" + a.Path + a.query()
	case SchemeTCP:
		return "tcp://" + net.JoinHostPort(a.Host, a.Port) + a.query()
	case SchemeName:
		return "name@" + a.Name
	case SchemeRedis, SchemeNATS:
		if a.DSN != nil {
			return a.DSN.String()
		}
	}
	return string(a.Scheme)
}

// query renders the transport parameters in a stable (sorted) order.
func (a Address) query() string {
	if len(a.Query) == 0 {
		return ""
	}
	return "?" + a.Query.Encode()
}

// IsLoopback reports whether host refers to this machine only. Used to keep the
// unauthenticated tap off the network unless the operator asks for it.
func IsLoopback(host string) bool {
	h := strings.TrimSpace(strings.Trim(host, "[]"))
	if h == "" {
		return false
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func isPort(s string) bool {
	n, err := strconv.Atoi(s)
	return err == nil && n >= 0 && n <= 65535
}

// Dial connects to a transport address. Discovery addresses are rejected — they
// have to be resolved into a transport address first.
//
// Callers that already hold an Address should use DialAddress instead; this
// string form exists so the CLI and tests cannot drift on "unix vs tcp".
func Dial(raw string, timeout time.Duration) (net.Conn, error) {
	a, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	return DialAddress(a, timeout)
}

// DialAddress dials a parsed transport address.
func DialAddress(a Address, timeout time.Duration) (net.Conn, error) {
	if a.IsDiscovery() {
		return nil, fmt.Errorf("%q is a discovery address; resolve it to unix:// or tcp:// first", a.Raw)
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return net.DialTimeout(a.Network(), a.DialString(), timeout)
}
