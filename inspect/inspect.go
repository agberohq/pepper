// Package inspect implements the Pepper live wire inspector.
//
// The inspector mirrors every decoded message to a read-only socket
// without affecting the running process. It supports two modes:
//
//  1. Streaming mode — attach with `pepper inspect` to tail live events
//  2. Query mode — send JSON queries to get plugins, status, metrics, etc.
//
// Query protocol:
//
//	{"query":true,"command":"plugins"}  →  {"data":[...]}
//	{"query":true,"command":"status"}   →  {"data":{...}}
//
// Streaming mode (original):
//
//	{"filter":{...},"format":"text"}  →  streams events
//
// Attach with:
//
//	pepper inspect --socket /tmp/pepper-tap.sock
//	pepper plugins --socket /tmp/pepper-tap.sock
//	pepper status --socket /tmp/pepper-tap.sock
package inspect

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/agberohq/pepper/internal/insaddr"
)

// buildVersion reports the module version this binary was built from.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return "devel"
	}
	return info.Main.Version
}

// Inspector mirrors wire events to connected inspector clients.
// defaultQueryTimeout bounds a query reply write when the address asks for
// nothing specific.
const defaultQueryTimeout = 10 * time.Second

type Inspector struct {
	addr         insaddr.Address
	listener     net.Listener
	mu           sync.RWMutex
	clients      map[net.Conn]*client
	eventCh      chan Event
	stopCh       chan struct{}
	closeOnce    sync.Once
	queryHandler QueryHandler
	public       bool          // allow a non-loopback TCP bind
	queryTimeout time.Duration // write deadline for a query reply

	// Discovery: who this instance is, and where it says so.
	name      string
	coord     string // coordination DSN stamped into the record, for mesh lookup
	version   string
	startedAt time.Time
	announcer Announcer
}

type client struct {
	conn   net.Conn
	filter Filter
	format string // "text" | "json"
}

// Option customises the inspector at construction.
type Option func(*Inspector)

// Name sets the instance name used in the local registry and in mesh
// announcements. Defaults to <process name>-<pid>.
func Name(n string) Option {
	return func(ins *Inspector) { ins.name = n }
}

// CoordDSN stamps the coordination DSN into the instance record so `--socket
// mesh` can find the backend without the operator passing it again.
func CoordDSN(dsn string) Option {
	return func(ins *Inspector) { ins.coord = dsn }
}

// WithAnnouncer publishes this instance to a coordination backend so CLIs on
// other machines can discover it. Pass nil to stay local-only.
func WithAnnouncer(a Announcer) Option {
	return func(ins *Inspector) { ins.announcer = a }
}

// Public allows binding a TCP address that is not loopback. The tap has no
// authentication, so this is explicit opt-in.
func Public(allow bool) Option {
	return func(ins *Inspector) { ins.public = allow }
}

// Timeout bounds how long the inspector waits while writing a query reply to a
// client that stopped reading. A ?timeout= in the bind address wins.
func Timeout(d time.Duration) Option {
	return func(ins *Inspector) {
		if d > 0 {
			ins.queryTimeout = d
		}
	}
}

// New creates an Inspector that listens on the given address.
//
// The address uses the shared inspector grammar (see internal/insaddr):
// unix:///path/tap.sock, file:///path/tap.sock, /path/tap.sock, tcp://host:port.
// Discovery schemes (auto, mesh, name@x, redis://, nats://) are rejected here —
// the host has to bind something concrete; only clients resolve discovery.
func New(raw string, opts ...Option) (*Inspector, error) {
	addr, err := insaddr.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("inspect.New: %w", err)
	}
	if addr.IsDiscovery() {
		return nil, fmt.Errorf(
			"inspect.New: %q is a discovery address — bind a concrete address "+
				"(unix:///path or tcp://host:port); only clients resolve discovery", raw)
	}

	ins := &Inspector{
		addr:         addr,
		clients:      make(map[net.Conn]*client),
		eventCh:      make(chan Event, 1024),
		stopCh:       make(chan struct{}),
		queryTimeout: defaultQueryTimeout,
	}
	// ?timeout=30s in the bind address bounds how long a stuck client can hold
	// a reply write open. It is applied after the options so the address — the
	// thing the operator wrote most recently — wins over Timeout().
	for _, o := range opts {
		o(ins)
	}
	if d, ok := addr.Timeout(); ok {
		ins.queryTimeout = d
	}

	if addr.Scheme == insaddr.SchemeTCP && !insaddr.IsLoopback(addr.Host) && !ins.public {
		return nil, fmt.Errorf(
			"inspect.New: refusing to bind %q — the tap has no authentication and "+
				"%s is not loopback. Use tcp://127.0.0.1:port, or opt in with "+
				"pepper.WithInspectorPublic()", addr.String(), addr.Host)
	}

	if addr.Scheme == insaddr.SchemeUnix {
		// Remove a stale socket left by a crashed process.
		_ = os.Remove(addr.Path)
	}

	ln, err := net.Listen(addr.Network(), addr.DialString())
	if err != nil {
		return nil, fmt.Errorf("inspect.New: listen %q: %w", addr.String(), err)
	}
	ins.listener = ln

	if addr.Scheme == insaddr.SchemeUnix {
		// Owner-only: the tap exposes every payload on the wire.
		_ = os.Chmod(addr.Path, 0600)
	}

	// Defaults that need the bound address: name is <proc>-<pid>, version comes
	// from the build, and the record is written once the tap actually listens.
	if ins.name == "" {
		ins.name = DefaultRecordName()
	}
	if ins.version == "" {
		ins.version = buildVersion()
	}
	ins.startedAt = time.Now().UTC()

	// Register locally so `auto` can find us. A name collision aborts startup:
	// two instances sharing a name would fight over one record.
	if err := WriteRecord(ins.record()); err != nil {
		_ = ln.Close()
		if addr.Scheme == insaddr.SchemeUnix {
			_ = os.Remove(addr.Path)
		}
		return nil, err
	}
	// Announce to the mesh, if the host has a coordination backend.
	_ = Announce(context.Background(), ins.announcer, ins.record())

	go ins.acceptLoop()
	go ins.broadcastLoop()
	go ins.heartbeatLoop()
	return ins, nil
}

// record is this instance as stored and announced.
func (ins *Inspector) record() Record {
	return Record{
		Name:      ins.name,
		PID:       os.Getpid(),
		Addr:      ins.Addr(),
		Coord:     ins.coord,
		Version:   ins.version,
		StartedAt: ins.startedAt,
		UpdatedAt: time.Now().UTC(),
	}
}

// heartbeatLoop refreshes the local record and the mesh announcement. Failures
// are deliberately silent: losing a heartbeat degrades discovery, it does not
// break the tap, and the sweep on the reader side covers the gap.
func (ins *Inspector) heartbeatLoop() {
	ticker := time.NewTicker(RegistryHeartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ins.stopCh:
			return
		case <-ticker.C:
			rec := ins.record()
			_ = WriteRecord(rec)
			_ = Announce(context.Background(), ins.announcer, rec)
		}
	}
}

// Name is the instance name this tap registered under.
func (ins *Inspector) Name() string { return ins.name }

// Addr is the canonical address actually bound. For tcp://host:0 this contains
// the port the kernel picked, which is what a client needs.
func (ins *Inspector) Addr() string {
	if ins.addr.Scheme == insaddr.SchemeTCP {
		if tcp, ok := ins.listener.Addr().(*net.TCPAddr); ok {
			bound := ins.addr
			bound.Host = tcp.IP.String()
			bound.Port = strconv.Itoa(tcp.Port)
			if bound.Host == "::" || bound.Host == "0.0.0.0" {
				bound.Host = ins.addr.Host // keep what the operator asked for
			}
			return bound.String()
		}
	}
	return ins.addr.String()
}

// Emit sends an event to all connected inspector clients.
// Non-blocking — drops events if the buffer is full.
func (ins *Inspector) Emit(e Event) {
	e.Time = time.Now()
	select {
	case ins.eventCh <- e:
	default:
		// Drop — never block the hot path for observability
	}
}

// Close shuts down the inspector, removes the socket file, the local registry
// record and any mesh announcement.
func (ins *Inspector) Close() error {
	var err error
	ins.closeOnce.Do(func() {
		close(ins.stopCh)
		err = ins.listener.Close()

		// Withdraw before touching disk: a reader must stop finding us the
		// moment we stop answering.
		_ = Withdraw(context.Background(), ins.announcer, ins.name)
		_ = RemoveRecord(ins.name)

		// Leave no stale socket behind: the next start would have to clean it up,
		// and until then `pepper ... --socket` would look like a live server.
		if ins.addr.Scheme == insaddr.SchemeUnix {
			_ = os.Remove(ins.addr.Path)
		}
	})
	return err
}

func (ins *Inspector) acceptLoop() {
	for {
		conn, err := ins.listener.Accept()
		if err != nil {
			select {
			case <-ins.stopCh:
				return
			default:
				continue
			}
		}
		go ins.handleClient(conn)
	}
}

func (ins *Inspector) handleClient(conn net.Conn) {
	// Read initial message from client
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil || n == 0 {
		_ = conn.Close()
		return
	}

	// Check if this is a query-mode request
	var queryMsg struct {
		Query   bool              `json:"query"`
		Command string            `json:"command"`
		Filters map[string]string `json:"filters"`
		Args    map[string]string `json:"args"`
	}
	if json.Unmarshal(buf[:n], &queryMsg) == nil && queryMsg.Query {
		// Query mode — handle and respond, then close
		resp := ins.handleQuery(queryMsg.Command, queryMsg.Filters, queryMsg.Args)
		data, _ := json.Marshal(resp)
		_ = conn.SetWriteDeadline(time.Now().Add(ins.queryTimeout))
		_, _ = conn.Write(append(data, '\n'))
		_ = conn.Close()
		return
	}

	// Streaming mode (original behavior)
	c := &client{conn: conn, format: "text", filter: Filter{MinHop: -1}}
	var cfg struct {
		Filter Filter `json:"filter"`
		Format string `json:"format"`
	}
	if json.Unmarshal(buf[:n], &cfg) == nil {
		c.filter = cfg.Filter
		if cfg.Format != "" {
			c.format = cfg.Format
		}
	}

	ins.mu.Lock()
	ins.clients[conn] = c
	ins.mu.Unlock()

	// A human welcome line would break `pepper inspect --format json | jq`.
	if c.format != "json" {
		_, _ = fmt.Fprintf(conn, "# pepper inspector — %s\n", time.Now().Format(time.RFC3339))
	}

	// Keep alive — wait for disconnect
	discard := make([]byte, 1)
	for {
		_, err := conn.Read(discard)
		if err != nil {
			break
		}
	}

	ins.mu.Lock()
	delete(ins.clients, conn)
	ins.mu.Unlock()
	_ = conn.Close()
}

func (ins *Inspector) broadcastLoop() {
	for {
		select {
		case <-ins.stopCh:
			return
		case e := <-ins.eventCh:
			ins.broadcast(e)
		}
	}
}

func (ins *Inspector) broadcast(e Event) {
	ins.mu.RLock()
	clients := make([]*client, 0, len(ins.clients))
	for _, c := range ins.clients {
		clients = append(clients, c)
	}
	ins.mu.RUnlock()

	for _, c := range clients {
		if !c.filter.Matches(e) {
			continue
		}
		var line string
		if c.format == "json" {
			data, _ := json.Marshal(e)
			line = string(data)
		} else {
			line = e.Format()
		}
		_, _ = fmt.Fprintln(c.conn, line)
	}
}

// Response is the reply to a query-mode request.
type Response struct {
	Error string `json:"error,omitempty"`
	Data  any    `json:"data,omitempty"`
}

// QueryHandler answers query-mode requests — plugins, status, metrics and the
// like. It is installed by the host, which owns the live state.
type QueryHandler func(command string, filters map[string]string, args map[string]string) Response

// SetQueryHandler installs the handler used for query-mode requests on this
// inspector. It is a method rather than a package global so a host that runs two
// inspectors does not have them overwrite each other's handler.
func (ins *Inspector) SetQueryHandler(h QueryHandler) {
	ins.mu.Lock()
	ins.queryHandler = h
	ins.mu.Unlock()
}

func (ins *Inspector) handleQuery(command string, filters, args map[string]string) Response {
	ins.mu.RLock()
	h := ins.queryHandler
	ins.mu.RUnlock()
	if h == nil {
		return Response{
			Error: fmt.Sprintf("query %q not handled — the host did not install an inspector query handler", command),
		}
	}
	return h(command, filters, args)
}
