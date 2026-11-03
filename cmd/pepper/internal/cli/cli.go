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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/agberohq/pepper/inspect"
	"github.com/agberohq/pepper/internal/coord"
	"github.com/agberohq/pepper/internal/insaddr"
	"github.com/integrii/flaggy"
)

// Run parses flags and dispatches to the selected subcommand.
func Run() {
	// flaggy panics on an empty positional value ("can't add parsed value with
	// no key or value"), which is easy to hit with an unquoted shell variable
	// like `pepper process show $ID`. Refuse it with something readable.
	for _, arg := range os.Args[1:] {
		if arg == "" {
			fatalf("empty argument — check your quoting (e.g. \"$ID\")")
		}
	}

	parser := flaggy.NewParser("pepper")
	parser.ShowHelpWithHFlag = true
	parser.ShowVersionWithVersionFlag = false

	// Global flags
	socket := defaultSocket
	parser.String(&socket, "s", "socket", "Inspector address: auto | mesh | name@<name> |\n"+
		"unix:///path | /path | tcp://host:port | tcp://[::1]:port | redis:// | nats://\n"+
		"(credentialed DSNs belong in PEPPER_SOCKET / PEPPER_MESH, not shell history)")

	// Subcommands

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
	metricsSort := "name"
	metricsTop := 0
	metricsWatch := 0 * time.Second
	metricsCmd := flaggy.NewSubcommand("metrics")
	metricsCmd.Description = "Query metrics from the running instance"
	metricsCmd.String(&metricsFormat, "F", "format", "Output format: table, json, plain")
	metricsCmd.String(&metricsName, "n", "name", "Filter by metric name prefix")
	metricsCmd.String(&metricsSort, "o", "sort", "Sort by: name, value")
	metricsCmd.Int(&metricsTop, "t", "top", "Show only the top N metrics")
	metricsCmd.Duration(&metricsWatch, "w", "watch", "Refresh every interval until Ctrl-C (e.g. 2s)")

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
		runMetrics(socket, metricsFormat, metricsName, metricsSort, metricsTop, metricsWatch)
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

// Plugins

func runPlugins(sock, format, group, runtimeFilter, order string) {
	format = validateFormat("plugins", format)

	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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
		_, _ = fmt.Fprintf(os.Stdout, "%d %s\n", len(plugins), plural(len(plugins), "capability", "capabilities"))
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

// Status

func runStatus(sock, format string) {
	format = validateFormat("status", format)

	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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

	// Metrics turn the counters above into something actionable — traffic and
	// tail latency next to worker health.
	if m, err := fetchMetrics(sock, ""); err == nil {
		if line := metricsStatusLine(m); line != "" {
			renderKV(os.Stdout, format, "", []kv{{"requests", line}})
		}
	}
}

// metricsStatusLine condenses the request metrics into one readable line.
func metricsStatusLine(metrics []metricEntry) string {
	var total, inflight, retries int64
	var p95, p99 float64
	found := false
	for _, m := range metrics {
		switch m.Name {
		case "pepper.requests.total":
			total += int64(m.Value)
			found = true
		case "pepper.requests.inflight":
			inflight += int64(m.Value)
			found = true
		case "pepper.requests.retries":
			retries += int64(m.Value)
		case "pepper.requests.latency_ms":
			if m.P95 > p95 {
				p95 = m.P95
			}
			if m.P99 > p99 {
				p99 = m.P99
			}
		}
	}
	if !found {
		return ""
	}

	parts := []string{
		fmt.Sprintf("%d total", total),
		fmt.Sprintf("%d inflight", inflight),
	}
	if retries > 0 {
		parts = append(parts, fmt.Sprintf("%d retries", retries))
	}
	if p95 > 0 {
		parts = append(parts, fmt.Sprintf("p95 %.1fms", p95))
	}
	if p99 > 0 {
		parts = append(parts, fmt.Sprintf("p99 %.1fms", p99))
	}
	return strings.Join(parts, " · ")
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

// Inspect

func runInspect(sock, format string, filters []string) {
	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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

// Metrics

func runMetrics(sock, format, namePrefix, order string, top int, watch time.Duration) {
	format = validateFormat("metrics", format)

	if watch > 0 {
		watchMetrics(sock, format, namePrefix, order, top, watch)
		return
	}

	metrics, err := fetchMetrics(sock, namePrefix)
	if err != nil {
		fatalf("metrics: %v", err)
	}
	sortMetrics(metrics, order)
	if top > 0 && len(metrics) > top {
		metrics = metrics[:top]
	}

	if format == formatJSON {
		encodeJSON(metrics)
		return
	}

	headers := []string{"METRIC", "KIND", "VALUE", "COUNT", "P95", "TAGS"}
	rows := make([][]string, 0, len(metrics))
	for _, m := range metrics {
		count := ""
		p95 := ""
		if m.Count > 0 {
			count = fmt.Sprint(m.Count)
			p95 = formatFloat(m.P95)
		}
		kind := m.Kind
		if kind == "" {
			kind = "counter"
		}
		rows = append(rows, []string{
			m.Name,
			kind,
			formatFloat(m.Value),
			count,
			p95,
			formatTags(m.Tags),
		})
	}
	// VALUE, COUNT and P95 are numbers: right-align them.
	renderRows(os.Stdout, format, headers, rows, 2, 3, 4)

	if format == formatTable {
		_, _ = fmt.Fprintln(os.Stdout, metricsSummary(metrics))
	}
}

// fetchMetrics opens its own connection: the inspector answers one query per
// connection and closes it.
func fetchMetrics(sock, namePrefix string) ([]metricEntry, error) {
	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

	req := queryRequest{Command: "metrics"}
	if namePrefix != "" {
		req.Filters = map[string]string{"name": namePrefix}
	}

	var metrics []metricEntry
	if err := sendQuery(conn, req, &metrics); err != nil {
		return nil, err
	}
	return metrics, nil
}

func sortMetrics(metrics []metricEntry, order string) {
	switch strings.ToLower(strings.TrimSpace(order)) {
	case "", "name":
		sort.SliceStable(metrics, func(i, j int) bool { return metrics[i].Name < metrics[j].Name })
	case "value":
		sort.SliceStable(metrics, func(i, j int) bool {
			if metrics[i].Value != metrics[j].Value {
				return metrics[i].Value > metrics[j].Value // biggest first
			}
			return metrics[i].Name < metrics[j].Name
		})
	default:
		fatalf("metrics: unknown --sort %q (want name or value)", order)
	}
}

// metricsSummary is the one line people actually read: traffic and tail latency.
func metricsSummary(metrics []metricEntry) string {
	var total, inflight, retries int64
	p95 := 0.0
	for _, m := range metrics {
		switch m.Name {
		case "pepper.requests.total":
			total += int64(m.Value)
		case "pepper.requests.inflight":
			inflight += int64(m.Value)
		case "pepper.requests.retries":
			retries += int64(m.Value)
		case "pepper.requests.latency_ms":
			if m.P95 > p95 {
				p95 = m.P95
			}
		}
	}
	if total == 0 && inflight == 0 {
		return fmt.Sprintf("%d metrics", len(metrics))
	}
	summary := fmt.Sprintf("%d metrics · %d requests · %d inflight", len(metrics), total, inflight)
	if retries > 0 {
		summary += fmt.Sprintf(" · %d retries", retries)
	}
	if p95 > 0 {
		summary += fmt.Sprintf(" · p95 %.1fms", p95)
	}
	return summary
}

// watchMetrics refreshes the table in place until Ctrl-C.
func watchMetrics(sock, format, namePrefix, order string, top int, every time.Duration) {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(stop)

	tty := stdoutIsTerminal()

	for {
		metrics, err := fetchMetrics(sock, namePrefix)
		if err != nil {
			fatalf("metrics: %v", err)
		}
		sortMetrics(metrics, order)
		if top > 0 && len(metrics) > top {
			metrics = metrics[:top]
		}

		if tty && format == formatTable {
			fmt.Print("\033[H\033[2J") // home + clear
		}
		fmt.Printf("%s  (every %s — Ctrl-C to stop)\n", time.Now().Format("15:04:05"), every)

		headers := []string{"METRIC", "KIND", "VALUE", "COUNT", "P95", "TAGS"}
		rows := make([][]string, 0, len(metrics))
		for _, m := range metrics {
			count, p95 := "", ""
			if m.Count > 0 {
				count = fmt.Sprint(m.Count)
				p95 = formatFloat(m.P95)
			}
			rows = append(rows, []string{m.Name, m.Kind, formatFloat(m.Value), count, p95, formatTags(m.Tags)})
		}
		renderRows(os.Stdout, format, headers, rows, 2, 3, 4)
		if format == formatTable {
			_, _ = fmt.Fprintln(os.Stdout, metricsSummary(metrics))
		}

		select {
		case <-stop:
			fmt.Println()
			return
		case <-time.After(every):
		}
	}
}

func stdoutIsTerminal() bool {
	info, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

// Schema

func runSchema(sock, capName, format string) {
	format = validateFormat("schema", format)

	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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

// Process List

func runProcessList(sock, format string) {
	format = validateFormat("process list", format)

	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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
		// Table output can abbreviate; plain/json must keep the full ID or it
		// cannot be piped into `pepper process show`.
		id := p.ID
		if format == formatTable {
			id = shortID(p.ID)
		}
		rows = append(rows, []string{
			id,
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
		_, _ = fmt.Fprintf(os.Stdout, "%d %s\n", len(processes), plural(len(processes), "process", "processes"))
	}
}

// Process Show

func runProcessShow(sock, id, format string) {
	format = validateFormat("process show", format)

	conn := mustConnect(sock)
	defer func() { _ = conn.Close() }()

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
		worker := a.WorkerID
		if format == formatTable {
			worker = shortID(a.WorkerID)
		}
		rows = append(rows, []string{
			a.Stage,
			worker,
			a.Status,
			humanDuration(time.Duration(a.DurationMs) * time.Millisecond),
		})
		total += a.DurationMs
	}
	fmt.Printf("\nStages (%s total)\n", humanDuration(time.Duration(total)*time.Millisecond))
	renderRows(os.Stdout, format, headers, rows, 3)
}

// Version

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

// Connection helpers

// discoveryError explains why an address could not be resolved and what to try
// next. Step numbers match the resolution order in _dev/discovery.md.
type discoveryError struct {
	Step   int
	Hint   string
	Causes []error
}

func (e *discoveryError) Error() string {
	msg := e.Hint
	for _, c := range e.Causes {
		if c != nil {
			msg += ": " + c.Error()
		}
	}
	return msg
}

// defaultSocket is the address used when neither --socket nor PEPPER_SOCKET is
// set. `auto` resolves through the local registry first (P2).
const defaultSocket = "auto"

// resolveInspectorAddr turns whatever the operator typed into a dialable
// address. Transport addresses pass through; discovery addresses are resolved
// in the documented order.
func resolveInspectorAddr(raw string) (insaddr.Address, error) {
	addr, err := insaddr.Parse(raw)
	if err != nil {
		// Already a complete diagnostic — wrapping it again doubles the text.
		return insaddr.Address{}, err
	}
	if !addr.IsDiscovery() {
		return addr, nil
	}

	switch addr.Scheme {
	case insaddr.SchemeAuto:
		// Step 1: operator override always wins.
		if env := os.Getenv("PEPPER_SOCKET"); env != "" {
			envAddr, err := insaddr.Parse(env)
			if err != nil {
				return insaddr.Address{}, &discoveryError{
					Step: 1, Hint: "PEPPER_SOCKET is not a valid address", Causes: []error{err}}
			}
			if envAddr.IsDiscovery() {
				return insaddr.Address{}, &discoveryError{
					Step: 1, Hint: "PEPPER_SOCKET must be a concrete address (unix:// or tcp://)"}
			}
			return envAddr, nil
		}

		// Step 2: the local instance registry.
		recs, err := liveInstances()
		if err != nil {
			return insaddr.Address{}, &discoveryError{
				Step: 2, Hint: "cannot read the local instance registry", Causes: []error{err}}
		}
		switch len(recs) {
		case 1:
			return parseInstanceAddr(recs[0], 2)
		case 0:
			// fall through to step 3
		default:
			return insaddr.Address{}, multipleInstancesError(recs, 2)
		}

		// Step 3: taps announced on the coordination backend.
		if a, err := resolveFromMesh(""); err == nil {
			return a, nil
		}

		// Step 4: give up with something actionable.
		return insaddr.Address{}, &discoveryError{
			Step: 4,
			Hint: "no instances found. Is the inspector enabled? " +
				"Try starting the host with pepper.WithInspector(\"auto\")"}

	case insaddr.SchemeMesh:
		return resolveFromMesh("")

	case insaddr.SchemeRedis, insaddr.SchemeNATS:
		return resolveFromMesh(addr.String())

	case insaddr.SchemeName:
		rec, err := inspect.LookupRecord(addr.Name)
		if err != nil {
			available := ""
			if recs, lerr := liveInstances(); lerr == nil && len(recs) > 0 {
				available = "\n  available: " + instanceNames(recs)
			}
			return insaddr.Address{}, &discoveryError{
				Step: 0,
				Hint: fmt.Sprintf("no instance named %q%s", addr.Name, available)}
		}
		return parseInstanceAddr(rec, 0)
	}

	return insaddr.Address{}, &discoveryError{
		Step: 0, Hint: fmt.Sprintf("unsupported inspector address %q", raw)}
}

// resolveFromMesh enumerates taps announced in a coordination backend. An empty
// dsn means "work it out": PEPPER_MESH, then the coord stamp in a local record.
func resolveFromMesh(dsn string) (insaddr.Address, error) {
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("PEPPER_MESH"))
	}
	if dsn == "" {
		if recs, err := liveInstances(); err == nil {
			for _, rec := range recs {
				if rec.Coord != "" {
					dsn = rec.Coord
					break
				}
			}
		}
	}
	if dsn == "" {
		return insaddr.Address{}, &discoveryError{
			Step: 3,
			Hint: "no coordination backend configured — set PEPPER_MESH, or use " +
				"--socket unix:///path or tcp://host:port"}
	}

	store, err := openCoordStore(dsn)
	if err != nil {
		return insaddr.Address{}, &discoveryError{
			Step: 3, Hint: "cannot reach coordination backend " + dsn, Causes: []error{err}}
	}
	defer func() { _ = store.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	recs, err := inspect.ReadAnnouncements(ctx, store)
	if err != nil {
		return insaddr.Address{}, &discoveryError{
			Step: 3, Hint: "cannot read tap announcements from " + dsn, Causes: []error{err}}
	}

	switch len(recs) {
	case 0:
		return insaddr.Address{}, &discoveryError{Step: 3, Hint: "no taps announced in " + dsn}
	case 1:
		return parseInstanceAddr(recs[0], 3)
	default:
		return insaddr.Address{}, multipleInstancesError(recs, 3)
	}
}

// openCoordStore builds a read-only client for the coordination backend the
// operator named — the same DSN they already use for pepper.WithTransportURL,
// query parameters included (?timeout=5s, redis ?db=2, …).
func openCoordStore(dsn string) (coord.Store, error) {
	return coord.NewFromDSN(dsn)
}

// liveInstances lists the local registry. Dead pids are swept by ListRecords.
func liveInstances() ([]inspect.Record, error) {
	return inspect.ListRecords()
}

func parseInstanceAddr(rec inspect.Record, step int) (insaddr.Address, error) {
	if !rec.Fresh(time.Now()) {
		return insaddr.Address{}, &discoveryError{
			Step: step,
			Hint: fmt.Sprintf("instance %q heartbeat is stale (pid %d) — the process "+
				"may have crashed; records are swept once the pid is gone", rec.Name, rec.PID)}
	}
	addr, err := insaddr.Parse(rec.Addr)
	if err != nil {
		return insaddr.Address{}, &discoveryError{
			Step:   step,
			Hint:   fmt.Sprintf("instance %q has an unusable address %q", rec.Name, rec.Addr),
			Causes: []error{err}}
	}
	return addr, nil
}

func multipleInstancesError(recs []inspect.Record, step int) error {
	var b strings.Builder
	b.WriteString("multiple pepper instances found:\n")
	for _, rec := range recs {
		stale := ""
		if !rec.Fresh(time.Now()) {
			stale = " (stale)"
		}
		fmt.Fprintf(&b, "    %-20s pid %-7d since %s, addr %s%s\n",
			rec.Name, rec.PID, rec.StartedAt.Local().Format("15:04:05"), rec.Addr, stale)
	}
	b.WriteString("pick one: pepper <command> --socket name@<name>, or pass the address above")
	return &discoveryError{Step: step, Hint: b.String()}
}

func instanceNames(recs []inspect.Record) string {
	names := make([]string, 0, len(recs))
	for _, rec := range recs {
		names = append(names, rec.Name)
	}
	return strings.Join(names, ", ")
}

func mustConnect(raw string) *tapConn {
	addr, err := resolveInspectorAddr(raw)
	if err != nil {
		fatalf("%v", err)
	}

	// ?timeout=30s in the address overrides the default dial timeout.
	timeout := dialTimeout
	if d, ok := addr.Timeout(); ok {
		timeout = d
	}

	conn, err := insaddr.DialAddress(addr, timeout)
	if err != nil {
		if addr.Scheme == insaddr.SchemeUnix {
			fatalf("no inspector at %s (%v). Is the host running with "+
				"pepper.WithInspector(%q)?", addr.String(), err, addr.String())
		}
		fatalf("cannot connect to %s: %v", addr.String(), err)
	}
	return &tapConn{Conn: conn, timeout: timeout}
}

// tapConn carries the deadline its address asked for, so ?timeout= applies to the
// query as well as the dial.
type tapConn struct {
	net.Conn
	timeout time.Duration
}

// deadline is the read/write deadline for a single query.
func (c *tapConn) deadline() time.Duration {
	if c.timeout > queryTimeout {
		return c.timeout
	}
	return queryTimeout
}

// Query protocol

// The inspector answers one JSON line per connection and then closes it.
const (
	dialTimeout    = 5 * time.Second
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
func sendQuery(conn *tapConn, req queryRequest, out any) error {
	req.Query = true
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("encode query: %w", err)
	}
	if err := conn.SetDeadline(time.Now().Add(conn.deadline())); err != nil {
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

// Data types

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
	Kind  string            `json:"kind,omitempty"`
	Value float64           `json:"value"`
	Count int64             `json:"count,omitempty"`
	Min   float64           `json:"min,omitempty"`
	Max   float64           `json:"max,omitempty"`
	P50   float64           `json:"p50,omitempty"`
	P95   float64           `json:"p95,omitempty"`
	P99   float64           `json:"p99,omitempty"`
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

// Utilities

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
	_ = enc.Encode(v)
}

// formatTags renders tags in sorted order so a metric's tags do not shuffle
// between rows.
func formatTags(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, tags[k]))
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
