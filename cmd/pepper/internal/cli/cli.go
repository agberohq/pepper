// Package cli implements the Pepper CLI tool.
//
// The CLI connects to a running Pepper instance via a Unix socket
// (the inspector tap) to query live data: plugins, status, metrics,
// processes, schemas, and wire events.
//
// Usage:
//
//	pepper plugins --socket /tmp/pepper-tap.sock
//	pepper status --socket /tmp/pepper-tap.sock
//	pepper inspect --socket /tmp/pepper-tap.sock
//	pepper metrics --socket /tmp/pepper-tap.sock
//	pepper schema text.summarize --socket /tmp/pepper-tap.sock
//	pepper process list --socket /tmp/pepper-tap.sock
//	pepper version
package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/integrii/flaggy"
)

// Run parses flags and dispatches to the selected subcommand.
func Run() {
	parser := flaggy.NewParser("pepper")
	parser.ShowHelpWithHFlag = true
	parser.ShowVersionWithVersionFlag = false

	// --- Global flags ---
	socket := "/tmp/pepper-tap.sock"
	parser.String(&socket, "s", "socket", "Unix socket path for Pepper inspector")

	// --- Subcommands ---

	// Plugins
	pluginsFormat := formatTable
	pluginsGroup := ""
	pluginsRuntime := ""
	pluginsSort := "name"
	pluginsCmd := flaggy.NewSubcommand("plugins")
	pluginsCmd.Description = "List all registered capabilities"
	pluginsCmd.String(&pluginsFormat, "F", "format", "Output format: table, json, plain")
	pluginsCmd.String(&pluginsGroup, "g", "group", "Filter by group")
	pluginsCmd.String(&pluginsRuntime, "r", "runtime", "Filter by runtime")
	pluginsCmd.String(&pluginsSort, "o", "sort", "Sort by: name, runtime, version")

	// Status
	statusFormat := formatTable
	statusCmd := flaggy.NewSubcommand("status")
	statusCmd.Description = "Show runtime health status"
	statusCmd.String(&statusFormat, "F", "format", "Output format: table, json, plain")

	// Inspect
	inspectFormat := "text"
	inspectFilters := []string{}
	inspectCmd := flaggy.NewSubcommand("inspect")
	inspectCmd.Description = "Attach to a live Pepper wire tap and stream events"
	inspectCmd.StringSlice(&inspectFilters, "f", "filter", "Filter expression (repeatable)")
	inspectCmd.String(&inspectFormat, "F", "format", "Output format: text, json")

	// Metrics
	metricsFormat := formatTable
	metricsName := ""
	metricsCmd := flaggy.NewSubcommand("metrics")
	metricsCmd.Description = "Query metrics from the running instance"
	metricsCmd.String(&metricsFormat, "F", "format", "Output format: table, json, plain")
	metricsCmd.String(&metricsName, "n", "name", "Filter by metric name prefix")

	// Schema
	schemaCap := ""
	schemaFormat := formatTable
	schemaCmd := flaggy.NewSubcommand("schema")
	schemaCmd.Description = "Show detailed schema for a capability"
	schemaCmd.AddPositionalValue(&schemaCap, "CAP", 1, true, "Capability name to inspect")
	schemaCmd.String(&schemaFormat, "F", "format", "Output format: table, json, plain")

	// Process
	processCmd := flaggy.NewSubcommand("process")
	processCmd.Description = "Track and list running processes"

	// Process list
	processListFormat := formatTable
	processListCmd := flaggy.NewSubcommand("list")
	processListCmd.Description = "List all tracked processes"
	processListCmd.String(&processListFormat, "F", "format", "Output format: table, json, plain")
	processCmd.AttachSubcommand(processListCmd, 1)

	// Process show
	processID := ""
	processShowFormat := formatTable
	processShowCmd := flaggy.NewSubcommand("show")
	processShowCmd.Description = "Show details of a specific process"
	processShowCmd.AddPositionalValue(&processID, "PROCESS_ID", 1, true, "Process ID to inspect")
	processShowCmd.String(&processShowFormat, "F", "format", "Output format: table, json, plain")
	processCmd.AttachSubcommand(processShowCmd, 2)

	// Version
	versionFormat := formatTable
	versionCmd := flaggy.NewSubcommand("version")
	versionCmd.Description = "Show Pepper version information"
	versionCmd.String(&versionFormat, "F", "format", "Output format: table, json, plain")

	// Attach all top-level subcommands
	parser.AttachSubcommand(pluginsCmd, 1)
	parser.AttachSubcommand(statusCmd, 2)
	parser.AttachSubcommand(inspectCmd, 3)
	parser.AttachSubcommand(metricsCmd, 4)
	parser.AttachSubcommand(schemaCmd, 5)
	parser.AttachSubcommand(processCmd, 6)
	parser.AttachSubcommand(versionCmd, 7)

	// Parse
	if err := parser.Parse(); err != nil {
		fmt.Fprintf(os.Stderr, "pepper: %v\n", err)
		os.Exit(1)
	}

	// Dispatch
	if pluginsCmd.Used {
		runPlugins(socket, pluginsFormat, pluginsGroup, pluginsRuntime, pluginsSort)
	} else if statusCmd.Used {
		runStatus(socket, statusFormat)
	} else if inspectCmd.Used {
		runInspect(socket, inspectFormat, inspectFilters)
	} else if metricsCmd.Used {
		runMetrics(socket, metricsFormat, metricsName)
	} else if schemaCmd.Used {
		runSchema(socket, schemaCap, schemaFormat)
	} else if processListCmd.Used {
		runProcessList(socket, processListFormat)
	} else if processShowCmd.Used {
		runProcessShow(socket, processID, processShowFormat)
	} else if versionCmd.Used {
		runVersion(versionFormat)
	} else {
		parser.ShowHelp()
		os.Exit(1)
	}
}

// --- Plugins ---

func runPlugins(sock, format, group, runtimeFilter, order string) {
	format = validateFormat("plugins", format)

	conn := mustConnect(sock)
	defer conn.Close()

	req := queryRequest{Command: "plugins"}
	if group != "" || runtimeFilter != "" {
		req.Filters = map[string]string{}
		if group != "" {
			req.Filters["group"] = group
		}
		if runtimeFilter != "" {
			req.Filters["runtime"] = runtimeFilter
		}
	}

	var plugins []pluginInfo
	if err := sendQuery(conn, req, &plugins); err != nil {
		fatalf("plugins: %v", err)
	}
	sortPlugins(plugins, order)

	if format == formatJSON {
		encodeJSON(plugins)
		return
	}

	headers := []string{"NAME", "VERSION", "RUNTIME", "GROUPS", "SOURCE"}
	rows := make([][]string, 0, len(plugins))
	for _, p := range plugins {
		rows = append(rows, []string{
			p.Name,
			p.Version,
			p.Runtime,
			strings.Join(p.Groups, ","),
			p.Source,
		})
	}
	renderRows(os.Stdout, format, headers, rows)
	if format == formatTable {
		fmt.Fprintf(os.Stdout, "%d %s\n", len(plugins), plural(len(plugins), "capability", "capabilities"))
	}
}

// sortPlugins orders the list so output is stable across runs (map iteration is
// not). Unknown keys are a usage error, not a silent no-op.
func sortPlugins(plugins []pluginInfo, order string) {
	switch strings.ToLower(strings.TrimSpace(order)) {
	case "", "name":
		sort.SliceStable(plugins, func(i, j int) bool { return plugins[i].Name < plugins[j].Name })
	case "runtime":
		sort.SliceStable(plugins, func(i, j int) bool {
			if plugins[i].Runtime != plugins[j].Runtime {
				return plugins[i].Runtime < plugins[j].Runtime
			}
			return plugins[i].Name < plugins[j].Name
		})
	case "version":
		sort.SliceStable(plugins, func(i, j int) bool {
			if plugins[i].Version != plugins[j].Version {
				return plugins[i].Version < plugins[j].Version
			}
			return plugins[i].Name < plugins[j].Name
		})
	default:
		fatalf("plugins: unknown --sort %q (want name, runtime or version)", order)
	}
}

// --- Status ---

func runStatus(sock, format string) {
	format = validateFormat("status", format)

	conn := mustConnect(sock)
	defer conn.Close()

	var status statusInfo
	if err := sendQuery(conn, queryRequest{Command: "status"}, &status); err != nil {
		fatalf("status: %v", err)
	}
	if format == formatJSON {
		encodeJSON(status)
		return
	}

	verdict, detail := healthVerdict(status)
	pairs := []kv{
		{"health", verdict},
		{"detail", detail},
		{"capabilities", itoa(status.Capabilities)},
		{"workers", fmt.Sprintf("%d (%d ready, %d dead)", status.Workers, status.ReadyWorkers, status.DeadWorkers)},
		{"open circuits", itoa(status.OpenCircuits)},
		{"inflight requests", itoa(status.InflightReqs)},
		{"coordination", coordState(status)},
		{"stream dropped", fmt.Sprint(status.StreamDropped)},
	}
	renderKV(os.Stdout, format, "", pairs)
}

// healthVerdict turns raw counters into the one line an operator actually wants.
func healthVerdict(s statusInfo) (string, string) {
	switch {
	case s.Workers == 0:
		return "NO WORKERS", "no workers registered — nothing can serve requests"
	case s.ReadyWorkers == 0:
		return "UNHEALTHY", "workers exist but none is ready"
	case s.DeadWorkers > 0:
		return "DEGRADED", fmt.Sprintf("%d of %d workers %s dead",
			s.DeadWorkers, s.Workers, plural(s.DeadWorkers, "is", "are"))
	case s.OpenCircuits > 0:
		return "DEGRADED", fmt.Sprintf("%d %s open",
			s.OpenCircuits, plural(s.OpenCircuits, "circuit", "circuits"))
	case !s.CoordHealthy:
		return "DEGRADED", "coordination store unreachable"
	default:
		return "HEALTHY", "all workers ready, no open circuits"
	}
}

func coordState(s statusInfo) string {
	if !s.CoordHealthy {
		return "unreachable"
	}
	if s.CoordLatency > 0 {
		return "healthy (" + humanDuration(s.CoordLatency) + ")"
	}
	return "healthy (single node)"
}

// --- Inspect ---

func runInspect(sock, format string, filters []string) {
	conn := mustConnect(sock)
	defer conn.Close()

	// Build filter from flags
	merged := inspectFilter{MinHop: -1}
	for _, f := range filters {
		parsed := parseFilterArg(f)
		if parsed.Cap != "" {
			merged.Cap = parsed.Cap
		}
		if parsed.Group != "" {
			merged.Group = parsed.Group
		}
		if parsed.Worker != "" {
			merged.Worker = parsed.Worker
		}
		if parsed.Runtime != "" {
			merged.Runtime = parsed.Runtime
		}
		if parsed.MsgType != "" {
			merged.MsgType = parsed.MsgType
		}
		if parsed.MinHop >= 0 {
			merged.MinHop = parsed.MinHop
		}
	}

	cfg := struct {
		Filter inspectFilter `json:"filter"`
		Format string        `json:"format"`
	}{Filter: merged, Format: format}
	data, _ := json.Marshal(cfg)
	if _, err := conn.Write(data); err != nil {
		fmt.Fprintf(os.Stderr, "pepper inspect: send filter: %v\n", err)
		os.Exit(1)
	}

	// Stream events to stdout
	buf := make([]byte, 65536)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if err != io.EOF {
				fmt.Fprintf(os.Stderr, "pepper inspect: %v\n", err)
			}
			return
		}
		if _, err := os.Stdout.Write(buf[:n]); err != nil {
			return
		}
	}
}

// --- Metrics ---

func runMetrics(sock, format, namePrefix string) {
	format = validateFormat("metrics", format)

	conn := mustConnect(sock)
	defer conn.Close()

	req := queryRequest{Command: "metrics"}
	if namePrefix != "" {
		req.Filters = map[string]string{"name": namePrefix}
	}

	var metrics []metricEntry
	if err := sendQuery(conn, req, &metrics); err != nil {
		fatalf("metrics: %v", err)
	}
	sort.SliceStable(metrics, func(i, j int) bool { return metrics[i].Name < metrics[j].Name })

	if format == formatJSON {
		encodeJSON(metrics)
		return
	}

	headers := []string{"METRIC", "VALUE", "TAGS"}
	rows := make([][]string, 0, len(metrics))
	for _, m := range metrics {
		rows = append(rows, []string{m.Name, formatFloat(m.Value), formatTags(m.Tags)})
	}
	// Column 1 is numeric: right-align it.
	renderRows(os.Stdout, format, headers, rows, 1)
}

// --- Schema ---

func runSchema(sock, capName, format string) {
	format = validateFormat("schema", format)

	conn := mustConnect(sock)
	defer conn.Close()

	var schema schemaInfo
	if err := sendQuery(conn,
		queryRequest{Command: "schema", Args: map[string]string{"name": capName}},
		&schema); err != nil {
		fatalf("schema %s: %v", capName, err)
	}
	if format == formatJSON {
		encodeJSON(schema)
		return
	}

	groups := "-"
	if len(schema.Groups) > 0 {
		groups = strings.Join(schema.Groups, ", ")
	}
	description := schema.Description
	if description == "" {
		description = "-"
	}
	pairs := []kv{
		{"capability", schema.Name},
		{"version", schema.Version},
		{"runtime", schema.Runtime},
		{"groups", groups},
		{"description", description},
	}
	renderKV(os.Stdout, format, "", pairs)

	if schema.InputSchema != nil {
		fmt.Println("\nInput Schema")
		prettyJSON(os.Stdout, schema.InputSchema)
	}
	if schema.OutputSchema != nil {
		fmt.Println("\nOutput Schema")
		prettyJSON(os.Stdout, schema.OutputSchema)
	}
}

// --- Process List ---

func runProcessList(sock, format string) {
	format = validateFormat("process list", format)

	conn := mustConnect(sock)
	defer conn.Close()

	var processes []processInfo
	if err := sendQuery(conn, queryRequest{Command: "process_list"}, &processes); err != nil {
		fatalf("process list: %v", err)
	}
	sort.SliceStable(processes, func(i, j int) bool {
		return processes[i].StartedAt.After(processes[j].StartedAt)
	})

	if format == formatJSON {
		encodeJSON(processes)
		return
	}

	headers := []string{"ID", "CAP", "STATUS", "PROGRESS", "STARTED", "ELAPSED"}
	rows := make([][]string, 0, len(processes))
	for _, p := range processes {
		rows = append(rows, []string{
			shortID(p.ID),
			p.Cap,
			p.Status,
			fmt.Sprintf("%d%%", p.PercentDone),
			p.StartedAt.Format("15:04:05"),
			humanAge(p.StartedAt),
		})
	}
	// PROGRESS (3) and ELAPSED (5) are the columns people scan for outliers.
	renderRows(os.Stdout, format, headers, rows, 3)
	if format == formatTable {
		fmt.Fprintf(os.Stdout, "%d %s\n", len(processes), plural(len(processes), "process", "processes"))
	}
}

// --- Process Show ---

func runProcessShow(sock, id, format string) {
	format = validateFormat("process show", format)

	conn := mustConnect(sock)
	defer conn.Close()

	var proc processDetail
	if err := sendQuery(conn,
		queryRequest{Command: "process_show", Args: map[string]string{"id": id}},
		&proc); err != nil {
		fatalf("process show %s: %v", id, err)
	}
	if format == formatJSON {
		encodeJSON(proc)
		return
	}

	pairs := []kv{
		{"id", proc.ID},
		{"capability", proc.Cap},
		{"status", proc.Status},
		{"progress", fmt.Sprintf("%d%%", proc.PercentDone)},
		{"started", proc.StartedAt.Format(time.RFC3339)},
		{"elapsed", humanAge(proc.StartedAt)},
	}
	if proc.Error != "" {
		pairs = append(pairs, kv{"error", proc.Error})
	}
	renderKV(os.Stdout, format, "", pairs)

	if len(proc.Actions) == 0 {
		return
	}

	headers := []string{"STAGE", "WORKER", "STATUS", "DURATION"}
	rows := make([][]string, 0, len(proc.Actions))
	var total int64
	for _, a := range proc.Actions {
		rows = append(rows, []string{
			a.Stage,
			shortID(a.WorkerID),
			a.Status,
			humanDuration(time.Duration(a.DurationMs) * time.Millisecond),
		})
		total += a.DurationMs
	}
	fmt.Printf("\nStages (%s total)\n", humanDuration(time.Duration(total)*time.Millisecond))
	renderRows(os.Stdout, format, headers, rows, 3)
}

// --- Version ---

// version is overridable at build time:
//
//	go build -ldflags "-X github.com/agberohq/pepper/cmd/pepper/internal/cli.version=$(git describe --tags)"
var version = "dev"

func runVersion(format string) {
	format = validateFormat("version", format)
	commit, modified, built := buildInfo()

	pairs := []kv{
		{"cli version", version},
		{"module", moduleVersion()},
		{"go", runtime.Version()},
		{"platform", runtime.GOOS + "/" + runtime.GOARCH},
	}
	if commit != "" {
		pairs = append(pairs, kv{"commit", commit + modified})
	}
	if built != "" {
		pairs = append(pairs, kv{"built", built})
	}
	renderKV(os.Stdout, format, "Pepper CLI", pairs)
}

// buildInfo reads VCS stamping recorded by the Go toolchain.
func buildInfo() (commit, modified, built string) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "", "", ""
	}
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			commit = s.Value
			if len(commit) > 12 {
				commit = commit[:12]
			}
		case "vcs.modified":
			if s.Value == "true" {
				modified = "-dirty"
			}
		case "vcs.time":
			built = s.Value
		}
	}
	return commit, modified, built
}

// moduleVersion returns the built module's version, if the toolchain knows it.
func moduleVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return "devel"
	}
	return info.Main.Version
}

// --- Connection helpers ---

func mustConnect(sock string) net.Conn {
	conn, err := net.DialTimeout("unix", sock, dialTimeout)
	if err != nil {
		fatalf("cannot connect to %q: %v (is the inspector enabled?)", sock, err)
	}
	return conn
}

// --- Query protocol ---

// The inspector answers one JSON line per connection and then closes it.
const (
	dialTimeout    = 3 * time.Second
	queryTimeout   = 15 * time.Second
	maxResponseLen = 8 << 20 // 8 MiB — bounded so a runaway reply cannot OOM the CLI
)

type queryRequest struct {
	Query   bool              `json:"query"`
	Command string            `json:"command"`
	Filters map[string]string `json:"filters,omitempty"`
	Args    map[string]string `json:"args,omitempty"`
}

type queryResponse struct {
	Error string          `json:"error,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// sendQuery performs one query and decodes "data" into out (which may be nil).
// Decoding straight into the caller's type avoids the previous
// resp.Data.([]pluginInfo) assertion, which panicked: encoding/json decodes into
// []any, never into a concrete slice type.
func sendQuery(conn net.Conn, req queryRequest, out any) error {
	req.Query = true
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("encode query: %w", err)
	}
	if err := conn.SetDeadline(time.Now().Add(queryTimeout)); err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}
	if _, err := conn.Write(append(payload, '\n')); err != nil {
		return fmt.Errorf("send query: %w", err)
	}

	line, err := readResponseLine(conn)
	if err != nil {
		return err
	}

	var resp queryResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}
	if resp.Error != "" {
		return errors.New(resp.Error)
	}
	if out == nil || len(resp.Data) == 0 {
		return nil
	}
	if err := json.Unmarshal(resp.Data, out); err != nil {
		return fmt.Errorf("decode %q response: %w", req.Command, err)
	}
	return nil
}

// readResponseLine reads a single response line. The old code did one 64 KiB
// conn.Read, which silently truncated larger payloads (plugin lists, schemas)
// into unparseable JSON.
func readResponseLine(conn net.Conn) ([]byte, error) {
	br := bufio.NewReaderSize(io.LimitReader(conn, maxResponseLen), 64<<10)
	line, err := br.ReadBytes('\n')
	if err != nil && len(line) == 0 {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("inspector closed the connection without a response")
		}
		return nil, fmt.Errorf("read response: %w", err)
	}
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return nil, errors.New("empty response from inspector")
	}
	return line, nil
}

// --- Data types ---

type pluginInfo struct {
	Name    string   `json:"name"`
	Version string   `json:"version"`
	Runtime string   `json:"runtime"`
	Groups  []string `json:"groups"`
	Source  string   `json:"source"`
}

type statusInfo struct {
	Workers       int           `json:"workers"`
	ReadyWorkers  int           `json:"ready_workers"`
	DeadWorkers   int           `json:"dead_workers"`
	OpenCircuits  int           `json:"open_circuits"`
	InflightReqs  int           `json:"inflight_reqs"`
	CoordHealthy  bool          `json:"coord_healthy"`
	CoordLatency  time.Duration `json:"coord_latency"`
	StreamDropped int64         `json:"stream_dropped"`
	Capabilities  int           `json:"capabilities"`
}

type metricEntry struct {
	Name  string            `json:"name"`
	Value float64           `json:"value"`
	Tags  map[string]string `json:"tags,omitempty"`
}

type schemaInfo struct {
	Name         string         `json:"name"`
	Version      string         `json:"version"`
	Runtime      string         `json:"runtime"`
	Groups       []string       `json:"groups"`
	Description  string         `json:"description"`
	InputSchema  map[string]any `json:"input_schema,omitempty"`
	OutputSchema map[string]any `json:"output_schema,omitempty"`
}

type processInfo struct {
	ID          string    `json:"id"`
	Cap         string    `json:"cap"`
	Status      string    `json:"status"`
	PercentDone int       `json:"percent_done"`
	StartedAt   time.Time `json:"started_at"`
}

type processDetail struct {
	ID          string          `json:"id"`
	Cap         string          `json:"cap"`
	Status      string          `json:"status"`
	PercentDone int             `json:"percent_done"`
	StartedAt   time.Time       `json:"started_at"`
	Error       string          `json:"error,omitempty"`
	Actions     []processAction `json:"actions"`
}

type processAction struct {
	Stage      string `json:"stage"`
	WorkerID   string `json:"worker_id"`
	Status     string `json:"status"`
	DurationMs int64  `json:"duration_ms"`
	Error      string `json:"error,omitempty"`
}

type inspectFilter struct {
	Cap     string
	Group   string
	Worker  string
	Runtime string
	MsgType string
	MinHop  int
}

func parseFilterArg(arg string) inspectFilter {
	f := inspectFilter{MinHop: -1}
	parts := strings.SplitN(arg, "=", 2)
	if len(parts) != 2 {
		return f
	}
	key, val := parts[0], parts[1]
	switch key {
	case "cap":
		f.Cap = val
	case "group":
		f.Group = val
	case "worker":
		f.Worker = val
	case "runtime":
		f.Runtime = val
	case "type":
		f.MsgType = val
	case "hop":
		if strings.HasPrefix(val, ">") {
			_, _ = fmt.Sscanf(val[1:], "%d", &f.MinHop)
			f.MinHop++
		}
	}
	return f
}

// --- Utilities ---

func encodeJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fmt.Fprintf(os.Stderr, "pepper: encode json: %v\n", err)
		os.Exit(1)
	}
}

func prettyJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func formatTags(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	parts := make([]string, 0, len(tags))
	for k, v := range tags {
		parts = append(parts, fmt.Sprintf("%s=%s", k, v))
	}
	return strings.Join(parts, ",")
}

func shortID(id string) string {
	// Capability/worker IDs are time-prefixed (ULIDs share long prefixes), so
	// truncating the head shows identical strings for different processes.
	// Keep the tail, which is the random part.
	const keep = 10
	if len(id) > keep {
		return "…" + id[len(id)-keep:]
	}
	return id
}
