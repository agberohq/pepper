package pepper

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/agberohq/pepper/inspect"
	"github.com/agberohq/pepper/internal/insaddr"
	"github.com/agberohq/pepper/internal/metrics"
)

// inspIn is the payload shape used by the inspector tests.
type inspIn struct {
	Text string `json:"text" msgpack:"text"`
}

// shortSocketPath keeps the path under the ~100 byte unix socket limit and puts
// the local instance registry in a temp dir so tests never touch the real cache.
func shortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "pep")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv(inspect.InstanceDirEnv, dir)
	return filepath.Join(dir, "tap.sock")
}

// ask sends one query-mode request and returns the decoded response.
func ask(t *testing.T, addr, command string, args map[string]string) (error string, data json.RawMessage) {
	t.Helper()
	return askWith(t, addr, command, nil, args)
}

// askWith also carries filters, which is what `--name` on the CLI sends.
func askWith(t *testing.T, addr, command string, filters, args map[string]string) (error string, data json.RawMessage) {
	t.Helper()

	conn, err := insaddr.Dial(addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	req := map[string]any{"query": true, "command": command}
	if len(args) > 0 {
		req["args"] = args
	}
	if len(filters) > 0 {
		req["filters"] = filters
	}
	body, _ := json.Marshal(req)
	if _, err := conn.Write(append(body, '\n')); err != nil {
		t.Fatalf("write: %v", err)
	}

	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		t.Fatalf("read: %v", err)
	}

	var resp struct {
		Error string          `json:"error"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(line, &resp); err != nil {
		t.Fatalf("decode %q: %v (line %q)", command, err, line)
	}
	return resp.Error, resp.Data
}

// TestInspectorStreamsDispatches checks a bound tap sees a request leave and its
// reply come back.
func TestInspectorStreamsDispatches(t *testing.T) {
	sock := shortSocketPath(t)

	pp, err := New(WithInspector(sock))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Func("text.upper", func(_ context.Context, in inspIn) (inspIn, error) {
		return inspIn{Text: strings.ToUpper(in.Text)}, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Streaming mode: send the subscriber config, then read event lines.
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	cfg, _ := json.Marshal(map[string]any{
		"filter": map[string]any{"min_hop": -1},
		"format": "json",
	})
	if _, err := conn.Write(cfg); err != nil {
		t.Fatalf("send stream config: %v", err)
	}
	// Give the inspector a moment to attach the subscriber before dispatching.
	time.Sleep(150 * time.Millisecond)

	call := Call[inspIn]{Cap: "text.upper", Input: inspIn{Text: "hi"}}
	if _, err := call.Bind(pp).Do(ctx); err != nil {
		t.Fatalf("do: %v", err)
	}

	var sawOut, sawBack bool
	deadline := time.Now().Add(5 * time.Second)
	buf := make([]byte, 64<<10)
	for time.Now().Before(deadline) && (!sawOut || !sawBack) {
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		n, err := conn.Read(buf)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(buf[:n]), "\n") {
			if line == "" {
				continue
			}
			var e struct {
				Dir  string `json:"dir"`
				Type string `json:"type"`
				Cap  string `json:"cap"`
			}
			if json.Unmarshal([]byte(line), &e) != nil {
				continue
			}
			if e.Cap != "text.upper" {
				continue
			}
			switch e.Dir {
			case "→":
				sawOut = true
			case "←":
				sawBack = true
			}
		}
	}

	if !sawOut {
		t.Error("no outbound request event reached the tap")
	}
	if !sawBack {
		t.Error("no inbound response event reached the tap")
	}
}

// CLI: WithInspector has to bind the socket and answer queries, otherwise every
// `pepper ... --socket` command fails to connect.
func TestInspectorServesQueries(t *testing.T) {
	sock := shortSocketPath(t)

	pp, err := New(WithInspector(sock), WithTracking(true))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	err = pp.Register(Func("text.upper", func(ctx context.Context, in inspIn) (inspIn, error) {
		return inspIn{Text: strings.ToUpper(in.Text)}, nil
	}))
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	if _, err := os.Stat(sock); err != nil {
		t.Fatalf("socket %s was not created: %v", sock, err)
	}

	// plugins
	qerr, data := ask(t, sock, "plugins", nil)
	if qerr != "" {
		t.Fatalf("plugins: %s", qerr)
	}
	var plugins []struct {
		Name    string `json:"name"`
		Runtime string `json:"runtime"`
	}
	if err := json.Unmarshal(data, &plugins); err != nil {
		t.Fatalf("decode plugins: %v", err)
	}
	if len(plugins) != 1 || plugins[0].Name != "text.upper" {
		t.Errorf("plugins = %+v, want text.upper", plugins)
	}

	// status
	qerr, data = ask(t, sock, "status", nil)
	if qerr != "" {
		t.Fatalf("status: %s", qerr)
	}
	var status struct {
		Workers      int `json:"workers"`
		Capabilities int `json:"capabilities"`
	}
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if status.Capabilities != 1 {
		t.Errorf("capabilities = %d, want 1", status.Capabilities)
	}

	// schema
	qerr, _ = ask(t, sock, "schema", map[string]string{"name": "text.upper"})
	if qerr != "" {
		t.Errorf("schema: %s", qerr)
	}

	// unknown command must be a clean error, not a dropped connection
	if qerr, _ := ask(t, sock, "nonsense", nil); qerr == "" {
		t.Error("unknown query returned no error")
	}
}

// TestInspectorRemovesSocketOnStop keeps `pepper ... --socket` from looking like
// a live server after the host exited, and keeps the registry honest too.
func TestInspectorRemovesSocketOnStop(t *testing.T) {
	sock := shortSocketPath(t)

	pp, err := New(WithInspector(sock))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := pp.Register(Func("text.noop", func(ctx context.Context, in inspIn) (inspIn, error) {
		return in, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	// A running instance must be discoverable locally: this is what `auto` and
	// `name@<name>` rely on.
	name := pp.rt.inspector.Name()
	if _, err := inspect.LookupRecord(name); err != nil {
		t.Errorf("instance record %q missing while running: %v", name, err)
	}

	if err := pp.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(sock); os.IsNotExist(err) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Errorf("socket %s still exists after Stop()", sock)
	}
	if _, err := inspect.LookupRecord(name); err == nil {
		t.Errorf("instance record %q survived Stop()", name)
	}
}

// TestInspectorServesMetrics is the other half of `pepper metrics`: a request has
// to leave numbers behind that the tap can report.
func TestInspectorServesMetrics(t *testing.T) {
	sock := shortSocketPath(t)

	pp, err := New(WithInspector(sock))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Func("text.counted", func(ctx context.Context, in inspIn) (inspIn, error) {
		return in, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	_, err = Call[inspIn]{Cap: "text.counted", Input: inspIn{Text: "x"}}.Bind(pp).Do(ctx)
	if err != nil {
		t.Fatalf("call: %v", err)
	}

	type sample struct {
		Name  string            `json:"name"`
		Kind  string            `json:"kind"`
		Value float64           `json:"value"`
		Count int64             `json:"count"`
		Tags  map[string]string `json:"tags"`
	}

	qerr, data := ask(t, sock, "metrics", nil)
	if qerr != "" {
		t.Fatalf("metrics: %s", qerr)
	}
	var samples []sample
	if err := json.Unmarshal(data, &samples); err != nil {
		t.Fatalf("decode metrics: %v", err)
	}

	byName := map[string]sample{}
	for _, s := range samples {
		byName[s.Name] = s
	}
	if got := byName["pepper.requests.total"]; got.Value < 1 {
		t.Errorf("requests.total = %v, want >= 1 (all samples: %+v)", got.Value, samples)
	}
	if got := byName["pepper.requests.latency_ms"]; got.Kind != "histogram" || got.Count < 1 {
		t.Errorf("latency histogram = %+v, want kind=histogram count>=1", got)
	}

	// The prefix filter is what `--name` maps to.
	qerr, data = askWith(t, sock, "metrics", map[string]string{"name": "pepper.workers"}, nil)
	if qerr != "" {
		t.Fatalf("metrics filtered: %s", qerr)
	}
	var filtered []sample
	if err := json.Unmarshal(data, &filtered); err != nil {
		t.Fatalf("decode filtered metrics: %v", err)
	}
	for _, s := range filtered {
		if !strings.HasPrefix(s.Name, "pepper.workers") {
			t.Errorf("prefix filter leaked %q", s.Name)
		}
	}
}

// TestMetricsRecordedForDirectCalls covers the non-pipeline path: totals, tail
// latency, delivery count, and inflight returning to zero once calls finish
// (the "gauge as delta" bug used to leave it at -1).
func TestMetricsRecordedForDirectCalls(t *testing.T) {
	sink := metrics.NewInMemory()

	pp, err := New(WithMetrics(sink))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Func("text.direct", func(ctx context.Context, in inspIn) (inspIn, error) {
		return in, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	for i := 0; i < 3; i++ {
		_, err = Call[inspIn]{Cap: "text.direct", Input: inspIn{Text: "x"}}.Bind(pp).Do(ctx)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}

	byName := map[string]metrics.Sample{}
	for _, s := range pp.Metrics() {
		byName[s.Name] = s
	}

	if got := byName[metrics.MetricRequestsTotal]; got.Value != 3 {
		t.Errorf("requests.total = %v, want 3", got.Value)
	}
	if got := byName[metrics.MetricRequestsLatencyMs]; got.Count != 3 {
		t.Errorf("latency observations = %d, want 3", got.Count)
	}
	if got, ok := byName[metrics.MetricRequestsInflight]; ok && got.Value != 0 {
		t.Errorf("inflight at rest = %v, want 0", got.Value)
	}
	if _, ok := byName[metrics.MetricRequestsDelivery]; !ok {
		t.Errorf("delivery_count missing: %+v", byName)
	}
}

// TestInspectorMetricsSinkSelection pins the rule that decides what `pepper
// metrics` sees: nobody should have to wire a sink to get numbers in the
// terminal, but an explicit Noop must stay silent.
func TestInspectorMetricsSinkSelection(t *testing.T) {
	if _, ok := inspectorMetrics(nil).(*metrics.InMemorySink); !ok {
		t.Errorf("nil sink should become in-memory, got %T", inspectorMetrics(nil))
	}
	if _, ok := inspectorMetrics(metrics.Noop()).(metrics.NoopSink); !ok {
		t.Errorf("explicit Noop should be left alone, got %T", inspectorMetrics(metrics.Noop()))
	}
	mem := metrics.NewInMemory()
	if got := inspectorMetrics(mem); got != metrics.Sink(mem) {
		t.Errorf("a sink that can snapshot should be kept, got %T", got)
	}
	// An external exporter cannot snapshot, so it gains an in-memory companion.
	if _, ok := inspectorMetrics(metrics.Prometheus()).(*metrics.Multi); !ok {
		t.Errorf("exporter should be wrapped with a companion, got %T", inspectorMetrics(metrics.Prometheus()))
	}
}

// TestInspectorTCP binds TCP on an ephemeral port, dials it, and checks the
// loopback policy: 127.0.0.1 is allowed, 0.0.0.0 needs an explicit opt-in.
func TestInspectorTCP(t *testing.T) {
	pp, err := New(WithInspector("tcp://127.0.0.1:0"))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Func("text.tcp", func(ctx context.Context, in inspIn) (inspIn, error) {
		return in, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	if pp.rt.inspector == nil {
		t.Fatal("inspector was not started")
	}
	bound := pp.rt.inspector.Addr()
	if !strings.HasPrefix(bound, "tcp://127.0.0.1:") || strings.HasSuffix(bound, ":0") {
		t.Fatalf("Addr() = %q, want tcp://127.0.0.1:<port>", bound)
	}

	qerr, data := ask(t, bound, "plugins", nil)
	if qerr != "" {
		t.Fatalf("plugins over tcp: %s", qerr)
	}
	if !strings.Contains(string(data), "text.tcp") {
		t.Errorf("plugins over tcp missing text.tcp: %s", data)
	}
}

// TestInspectorRefusesPublicBind pins the loopback default: the tap has no auth,
// so binding 0.0.0.0 must be an explicit decision.
func TestInspectorRefusesPublicBind(t *testing.T) {
	pp, err := New(WithInspector("tcp://0.0.0.0:0"))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Func("text.x", func(ctx context.Context, in inspIn) (inspIn, error) {
		return in, nil
	})); err != nil {
		t.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = pp.Start(ctx)
	if err == nil {
		t.Fatal("Start() bound 0.0.0.0 without opt-in, want refusal")
	}
	if !strings.Contains(err.Error(), "not loopback") {
		t.Errorf("error = %v, want a loopback explanation", err)
	}
}
