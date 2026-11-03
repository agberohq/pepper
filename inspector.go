package pepper

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/agberohq/pepper/inspect"
	"github.com/agberohq/pepper/internal/insaddr"
	"github.com/agberohq/pepper/internal/metrics"
	"github.com/agberohq/pepper/internal/tracker"
)

// startInspector binds the wire tap and makes it answer CLI queries.
//
// The address comes from pepper.WithInspector and uses the shared grammar, so
// the host can bind a unix socket or TCP (loopback unless the host opts in).
// Nothing is bound unless the host asked for it, which is why a bare
// `pepper plugins` has nothing to talk to by default.
func (p *Pepper) startInspector() error {
	raw := p.cfg.InspectorAddr
	if raw == "" {
		return nil
	}

	addr, err := insaddr.Parse(raw)
	if err != nil {
		return fmt.Errorf("pepper: inspector: %w", err)
	}
	if addr.IsDiscovery() {
		return fmt.Errorf(
			"pepper: inspector: %q is a discovery address — the host must bind a "+
				"concrete address (unix:///path or tcp://host:port); discovery is "+
				"for clients", raw)
	}

	opts := []inspect.Option{}
	if p.cfg.InspectorName != "" {
		opts = append(opts, inspect.Name(p.cfg.InspectorName))
	}
	if p.cfg.InspectorPublic {
		opts = append(opts, inspect.Public(true))
	}
	// Fallback write deadline for a query reply; ?timeout= in the address wins.
	if p.cfg.InspectorTimeout > 0 {
		opts = append(opts, inspect.Timeout(p.cfg.InspectorTimeout))
	}
	// The record carries our coordination DSN so `--socket mesh` works without
	// the operator passing it again; the announcer publishes to that same backend.
	if p.cfg.TransportURL != "" {
		opts = append(opts, inspect.CoordDSN(p.cfg.TransportURL))
	}
	if p.cfg.Coord != nil {
		opts = append(opts, inspect.WithAnnouncer(p.cfg.Coord))
	}

	ins, err := inspect.New(raw, opts...)
	if err != nil {
		return fmt.Errorf("pepper: inspector: %w", err)
	}

	ins.SetQueryHandler(p.answerQuery)
	p.rt.inspector = ins

	// Addr() carries the real port when the host asked for :0, which is what a
	// client needs to dial.
	p.logger.Fields("addr", ins.Addr()).Info("inspector listening")
	_ = p.shutdown.RegisterWithContext(shutdownInspector, func(context.Context) error {
		return ins.Close()
	})
	return nil
}

// answerQuery serves the read-only queries the CLI sends over the socket.
func (p *Pepper) answerQuery(command string, filters, args map[string]string) inspect.Response {
	switch command {
	case "plugins":
		return inspect.Response{Data: p.queryPlugins(filters)}
	case "status":
		return inspect.Response{Data: p.queryStatus()}
	case "schema":
		return p.querySchema(args["name"])
	case "process_list":
		return p.queryProcessList()
	case "process_show":
		return p.queryProcess(args["id"])
	case "metrics":
		return p.queryMetrics(filters)
	default:
		return inspect.Response{Error: fmt.Sprintf("unknown query %q", command)}
	}
}

// queryMetrics reports the configured sink's snapshot, filtered by name prefix.
func (p *Pepper) queryMetrics(filters map[string]string) inspect.Response {
	sn, ok := p.cfg.Metrics.(metrics.Snapshotter)
	if !ok {
		return inspect.Response{Error: fmt.Sprintf(
			"the configured metrics sink (%T) cannot report a snapshot — "+
				"the inspector keeps one itself unless you passed Noop()", p.cfg.Metrics)}
	}

	samples := sn.Snapshot()
	prefix := filters["name"]
	if prefix == "" {
		return inspect.Response{Data: samples}
	}

	matched := make([]metrics.Sample, 0, len(samples))
	for _, s := range samples {
		if strings.HasPrefix(s.Name, prefix) {
			matched = append(matched, s)
		}
	}
	return inspect.Response{Data: matched}
}

type queryPlugin struct {
	Name        string   `json:"name"`
	Version     string   `json:"version"`
	Runtime     string   `json:"runtime"`
	Groups      []string `json:"groups"`
	Source      string   `json:"source"`
	Description string   `json:"description,omitempty"`
}

func (p *Pepper) queryPlugins(filters map[string]string) []queryPlugin {
	group := filters["group"]
	runtimeFilter := filters["runtime"]

	specs := p.reg.All()
	out := make([]queryPlugin, 0, len(specs))
	for _, spec := range specs {
		if group != "" && !containsString(spec.Groups, group) {
			continue
		}
		if runtimeFilter != "" && string(spec.Runtime) != runtimeFilter {
			continue
		}
		out = append(out, queryPlugin{
			Name:        spec.Name,
			Version:     spec.Version,
			Runtime:     string(spec.Runtime),
			Groups:      spec.Groups,
			Source:      spec.Source,
			Description: spec.Description,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

type queryStatus struct {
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

func (p *Pepper) queryStatus() queryStatus {
	h := p.Health()
	return queryStatus{
		Workers:       h.Workers,
		ReadyWorkers:  h.ReadyWorkers,
		DeadWorkers:   h.DeadWorkers,
		OpenCircuits:  h.OpenCircuits,
		InflightReqs:  h.InflightReqs,
		CoordHealthy:  h.CoordHealthy,
		CoordLatency:  h.CoordLatency,
		StreamDropped: h.StreamDropped,
		Capabilities:  len(p.reg.All()),
	}
}

type querySchema struct {
	Name         string         `json:"name"`
	Version      string         `json:"version"`
	Runtime      string         `json:"runtime"`
	Groups       []string       `json:"groups"`
	Description  string         `json:"description,omitempty"`
	InputSchema  map[string]any `json:"input_schema,omitempty"`
	OutputSchema map[string]any `json:"output_schema,omitempty"`
}

func (p *Pepper) querySchema(name string) inspect.Response {
	if name == "" {
		return inspect.Response{Error: "schema: capability name is required"}
	}
	s, err := p.reg.Schema(name)
	if err != nil {
		return inspect.Response{Error: err.Error()}
	}
	return inspect.Response{Data: querySchema{
		Name:         s.Name,
		Version:      s.Version,
		Runtime:      s.Runtime,
		Groups:       s.Groups,
		Description:  s.Description,
		InputSchema:  s.InputSchema,
		OutputSchema: s.OutputSchema,
	}}
}

type queryAction struct {
	Stage      string `json:"stage"`
	WorkerID   string `json:"worker_id"`
	Status     string `json:"status"`
	DurationMs int64  `json:"duration_ms"`
	Error      string `json:"error,omitempty"`
}

type queryProcess struct {
	ID          string        `json:"id"`
	Cap         string        `json:"cap"`
	Status      string        `json:"status"`
	PercentDone int           `json:"percent_done"`
	StartedAt   time.Time     `json:"started_at"`
	Error       string        `json:"error,omitempty"`
	Actions     []queryAction `json:"actions,omitempty"`
}

func (p *Pepper) queryProcessList() inspect.Response {
	if p.tracker == nil {
		return inspect.Response{Error: "process tracking is off — start pepper with pepper.WithTracking(true)"}
	}
	list := p.tracker.List()
	out := make([]queryProcess, 0, len(list))
	for _, proc := range list {
		out = append(out, convertProcess(proc))
	}
	return inspect.Response{Data: out}
}

func (p *Pepper) queryProcess(id string) inspect.Response {
	if p.tracker == nil {
		return inspect.Response{Error: "process tracking is off — start pepper with pepper.WithTracking(true)"}
	}
	if id == "" {
		return inspect.Response{Error: "process: id is required"}
	}
	proc, ok := p.tracker.Check(id)
	if !ok {
		return inspect.Response{Error: fmt.Sprintf("process %q not found", id)}
	}
	return inspect.Response{Data: convertProcess(proc)}
}

func convertProcess(proc tracker.Process) queryProcess {
	out := queryProcess{
		ID:          proc.ID,
		Cap:         proc.Cap,
		Status:      proc.Status,
		PercentDone: proc.PercentDone,
		StartedAt:   proc.StartedAt,
		Error:       proc.Error,
	}
	for _, a := range proc.Actions {
		out.Actions = append(out.Actions, queryAction{
			Stage:      a.Stage,
			WorkerID:   a.WorkerID,
			Status:     a.Status,
			DurationMs: a.DurationMs,
			Error:      a.Error,
		})
	}
	return out
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
