package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// ProtocolV1 is the only describe-protocol version this build understands.
// A response declaring anything else is a failed plugin, never guessed at.
const ProtocolV1 = 1

// Probe budgets.
const (
	defaultProbeTimeout = 2 * time.Second
	defaultTotalBudget  = 5 * time.Second
	maxDescribeStdout   = 256 << 10 // 256 KiB
	maxStderrTail       = 4 << 10   // 4 KiB
)

// NotAPluginError reports that no describe candidate produced a protocol
// response. It is a verdict about the file, not a failure of the host: the
// caller skips the file instead of failing discovery.
type NotAPluginError struct {
	Path    string
	Reasons []string
}

func (e *NotAPluginError) Error() string {
	return fmt.Sprintf("pepper/discovery: %s is not a Pepper plugin (tried: %s)",
		e.Path, strings.Join(e.Reasons, "; "))
}

// InvalidPluginError reports that a binary answered a describe flag but the
// answer is unusable (unknown protocol, missing identity, bad invocation).
// Unlike NotAPluginError this is a genuine discovery failure for that file.
type InvalidPluginError struct {
	Path  string
	Stage string // probe | decode | protocol | validate
	Err   error
}

func (e *InvalidPluginError) Error() string {
	return fmt.Sprintf("pepper/discovery: %s: invalid plugin (%s): %v", e.Path, e.Stage, e.Err)
}

func (e *InvalidPluginError) Unwrap() error { return e.Err }

// Prober discovers capabilities from executable binaries by probing them
// with describe flags.
type Prober struct {
	// Timeout for each probe attempt.
	Timeout time.Duration

	// TotalBudget bounds all candidates for one executable.
	TotalBudget time.Duration

	// DescribeArgs are host-supplied flags, tried before the built-ins.
	DescribeArgs []string
}

// DefaultDescribeFlags are the flags tried in order when probing an executable.
var DefaultDescribeFlags = []string{"--pepper", "-pepper", "pepper"}

// Probe executes the binary with each describe candidate until one answers with
// a protocol-bearing response, and returns its PluginInfo.
//
// Errors are typed: *InvalidPluginError means "this is a plugin, and it is
// broken"; *NotAPluginError means "no candidate described this file".
func (p *Prober) Probe(path string) (*PluginInfo, error) {
	flags := make([]string, 0, len(p.DescribeArgs)+len(DefaultDescribeFlags))
	flags = append(flags, p.DescribeArgs...)
	flags = append(flags, DefaultDescribeFlags...)

	timeout := p.Timeout
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	total := p.TotalBudget
	if total <= 0 {
		// Room for every candidate, so a generous per-candidate timeout is not cut
		// short by the default total.
		total = timeout * time.Duration(len(flags))
		if total < defaultTotalBudget {
			total = defaultTotalBudget
		}
	}
	deadline := time.Now().Add(total)

	var reasons []string
	for _, flag := range flags {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			reasons = append(reasons, "total probe budget exhausted")
			break
		}
		budget := timeout
		if remaining < budget {
			budget = remaining
		}

		info, err := p.probeWith(path, flag, budget)
		if err == nil {
			return info, nil
		}

		var invalid *InvalidPluginError
		if errors.As(err, &invalid) {
			return nil, invalid // stated plugin with a broken response
		}
		reasons = append(reasons, fmt.Sprintf("%s: %v", flag, err))
	}

	return nil, &NotAPluginError{Path: path, Reasons: reasons}
}

func (p *Prober) probeWith(path, flag string, timeout time.Duration) (*PluginInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Anchor the path: a bare name is resolved through $PATH by exec.Command, so
	// a plugin called "plugin" could probe /usr/bin/plugin instead.
	if anchored, err := filepath.Abs(path); err == nil {
		path = anchored
	}

	cmd := exec.CommandContext(ctx, path, flag) //nolint:gosec
	// A killed plugin can leave a grandchild holding the stdout/stderr pipes,
	// which would otherwise block Wait() long past the probe budget. WaitDelay
	// bounds that: the budget must bound wall time, not just the process.
	cmd.WaitDelay = 250 * time.Millisecond
	stdout := &cappedBuffer{limit: maxDescribeStdout}
	stderr := &tailBuffer{max: maxStderrTail}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		if stdout.over {
			return nil, &InvalidPluginError{Path: path, Stage: "probe",
				Err: fmt.Errorf("describe output exceeded %d bytes", maxDescribeStdout)}
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("probe timed out after %s", timeout)
		}
		if tail := stderr.Tail(); tail != "" {
			return nil, fmt.Errorf("exit error: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("exit error: %w", err)
	}

	out := stdout.Bytes()
	if len(out) == 0 {
		return nil, fmt.Errorf("empty describe output")
	}

	// A describe response must be a JSON object carrying an integer protocol.
	// Anything else means this candidate missed — never "register it and see".
	var envelope struct {
		Protocol *int `json:"protocol"`
	}
	if err := json.Unmarshal(out, &envelope); err != nil {
		return nil, fmt.Errorf("describe output is not a JSON object")
	}
	if envelope.Protocol == nil {
		return nil, fmt.Errorf("describe output has no protocol field")
	}
	if *envelope.Protocol != ProtocolV1 {
		return nil, &InvalidPluginError{Path: path, Stage: "protocol",
			Err: fmt.Errorf("unsupported protocol %d (this build supports %d)", *envelope.Protocol, ProtocolV1)}
	}

	var info PluginInfo
	if err := json.Unmarshal(out, &info); err != nil {
		return nil, &InvalidPluginError{Path: path, Stage: "decode", Err: err}
	}
	if strings.TrimSpace(info.Name) == "" {
		return nil, &InvalidPluginError{Path: path, Stage: "validate",
			Err: errors.New("describe response has no plugin name")}
	}
	if len(info.Capabilities) == 0 {
		return nil, &InvalidPluginError{Path: path, Stage: "validate",
			Err: errors.New("describe response declares no capabilities")}
	}

	info.Protocol = *envelope.Protocol
	info.Kind = KindExecutable
	info.Source = path
	info.DescribeFlag = flag
	return &info, nil
}

// CompileToSpecs converts PluginInfo to CompiledSpec values.
// This is the compiler that turns discovery results into registration data.
func CompileToSpecs(info *PluginInfo) ([]*CompiledSpec, error) {
	if info == nil {
		return nil, errors.New("pepper/discovery: nil PluginInfo")
	}

	version := strings.TrimSpace(info.Version)
	if version == "" {
		version = config.DefaultScriptVersion
	}

	var specs []*CompiledSpec
	for _, cap := range info.Capabilities {
		if strings.TrimSpace(cap.Name) == "" {
			cap.Name = info.Name
		}
		if err := ValidateName(cap.Name); err != nil {
			return nil, fmt.Errorf("pepper/discovery: %s: %w", info.Source, err)
		}

		capVersion := strings.TrimSpace(cap.Version)
		if capVersion == "" {
			capVersion = version
		}

		inv := cap.Invocation
		if info.Kind == KindExecutable {
			compiled, err := compileInvocation(info, inv)
			if err != nil {
				return nil, fmt.Errorf("pepper/discovery: %s: capability %q: %w", info.Source, cap.Name, err)
			}
			inv = compiled
		}

		specs = append(specs, &CompiledSpec{
			Name:          cap.Name,
			Version:       capVersion,
			Description:   cap.Description,
			Source:        info.Source,
			Groups:        cap.Groups,
			Deps:          cap.Deps,
			Timeout:       cap.Timeout,
			MaxConcurrent: cap.MaxConcurrent,
			InputSchema:   cap.InputSchema,
			OutputSchema:  cap.OutputSchema,
			Kind:          info.Kind,
			Invocation:    inv,
		})
	}

	if len(specs) == 0 {
		return nil, fmt.Errorf("pepper/discovery: %s declares no capabilities", info.Source)
	}
	return specs, nil
}

// compileInvocation applies the protocol-v1 defaults and validates the
// invocation contract.
func compileInvocation(info *PluginInfo, inv Invocation) (Invocation, error) {
	if inv.Command == "" {
		// A plugin is invoked through its own executable unless it says otherwise.
		inv.Command = info.Source
	}
	if len(inv.Args) == 0 {
		inv.Args = []string{"--invoke", config.PlaceholderCap}
	}

	// Resolve WorkDir against the executable now: the runner
	// assigns it to cmd.Dir, where a relative value would resolve against the
	// host's working directory.
	if inv.WorkDir != "" && !filepath.IsAbs(inv.WorkDir) {
		if dir := filepath.Dir(info.Source); dir != "" && dir != "." {
			inv.WorkDir = filepath.Join(dir, inv.WorkDir)
		}
	}

	inMode, err := normalizeInputMode(inv.InputMode)
	if err != nil {
		return inv, err
	}
	outMode, err := normalizeOutputMode(inv.OutputMode)
	if err != nil {
		return inv, err
	}

	if inMode == "tempfile" && inv.InputGlob == "" {
		return inv, errors.New("input mode temp-file requires input_glob")
	}
	if outMode == "tempfile" && inv.OutputGlob == "" {
		return inv, errors.New("output mode temp-file requires output_glob")
	}
	if inMode == "tempfile" && !usesPlaceholder(inv.Args, config.PlaceholderIn) {
		// The runner writes the temp file, but with no {input} placeholder the
		// tool never receives its path: the payload is silently discarded and
		// every invocation fails downstream with no discovery-time signal.
		return inv, errors.New("input mode temp-file requires {input} in args")
	}
	if inMode != "tempfile" && usesPlaceholder(inv.Args, config.PlaceholderIn) {
		return inv, errors.New("{input} requires input mode temp-file")
	}
	if usesPlaceholder(inv.Args, config.PlaceholderOut) && outMode != "tempfile" {
		return inv, errors.New("{output} requires output mode temp-file")
	}

	// A plugin with several capabilities must say which one to run.
	if len(info.Capabilities) > 1 && !usesPlaceholder(inv.Args, config.PlaceholderCap) {
		return inv, errors.New("multi-capability plugin requires {cap} in args")
	}

	inv.InputMode = inMode
	inv.OutputMode = outMode
	return inv, nil
}

func usesPlaceholder(args []string, placeholder string) bool {
	for _, a := range args {
		if strings.Contains(a, placeholder) {
			return true
		}
	}
	return false
}

// Modes are normalised so both the hyphenated spellings used by the protocol
// ("json-stdin", "temp-file") and the historical underscore spellings are
// accepted. Unknown modes are errors, never defaults.
func normalizeInputMode(mode string) (string, error) {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(mode), "-", "_")) {
	case "", "json", "json_stdin", "stdin":
		return "json_stdin", nil
	case "tempfile", "temp_file":
		return "tempfile", nil
	case "msgpack", "msgpack_stdin":
		return "", errors.New("input mode msgpack-stdin is reserved but not supported in protocol v1")
	default:
		return "", fmt.Errorf("unknown input mode %q", mode)
	}
}

func normalizeOutputMode(mode string) (string, error) {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(mode), "-", "_")) {
	case "", "json", "json_stdout", "stdout":
		return "json_stdout", nil
	case "tempfile", "temp_file":
		return "tempfile", nil
	case "msgpack", "msgpack_stdout":
		return "", errors.New("output mode msgpack-stdout is reserved but not supported in protocol v1")
	default:
		return "", fmt.Errorf("unknown output mode %q", mode)
	}
}

// cappedBuffer fails the write when the limit is exceeded, so an oversized
// describe response aborts the probe instead of exhausting host memory.
type cappedBuffer struct {
	buf   bytes.Buffer
	limit int
	over  bool
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	if c.buf.Len()+len(p) > c.limit {
		c.over = true
		return 0, fmt.Errorf("output exceeded %d bytes", c.limit)
	}
	return c.buf.Write(p)
}

func (c *cappedBuffer) Bytes() []byte { return c.buf.Bytes() }

// tailBuffer keeps only the last max bytes written to it, for operator-facing
// diagnostics that never enter the protocol stream.
type tailBuffer struct {
	buf bytes.Buffer
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	_, _ = t.buf.Write(p)
	if t.buf.Len() > 2*t.max {
		keep := t.buf.Bytes()[t.buf.Len()-t.max:]
		next := bytes.NewBuffer(append(make([]byte, 0, t.max), keep...))
		t.buf = *next
	}
	return len(p), nil
}

func (t *tailBuffer) Tail() string {
	s := t.buf.String()
	if len(s) > t.max {
		s = s[len(s)-t.max:]
	}
	return strings.TrimSpace(s)
}

// CompiledSpec is the intermediate representation between discovery and registration.
type CompiledSpec struct {
	Name          string
	Version       string
	Description   string
	Source        string
	Groups        []string
	Deps          []string
	Timeout       time.Duration
	MaxConcurrent int
	InputSchema   map[string]any
	OutputSchema  map[string]any
	Kind          PluginKind
	Invocation    Invocation
}
