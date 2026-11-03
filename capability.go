package pepper

//
// Every runtime type (Go function, Python script, HTTP adapter, CLI tool,
// directory of scripts) implements the Capability interface. Users call
// pp.Register() once regardless of runtime type.
//
// Before (four methods, inconsistent):
//
//	pp.Register("echo", "./caps/echo.py")           // Python
//	pp.Include("text.upper", &UpperWorker{})         // Go
//	pp.Adapt("llm", adapter.HTTP("...").With(...))   // HTTP
//	pp.Prepare("ffmpeg", cli.CMD("ffmpeg"))          // CLI
//
// After (one method):
//
//	pp.Register(pepper.Script("echo", "./caps/echo.py"))
//	pp.Register(pepper.Func("text.upper", upperFn))
//	pp.Register(pepper.HTTP("llm", "http://...").With(pepper.Ollama))
//	pp.Register(pepper.CLI("ffmpeg", "ffmpeg", "-i", "{input}"))
//	pp.Register(pepper.Dir("./caps"))   // registers all .py files in a directory

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/agberohq/pepper/internal/core"
	"github.com/agberohq/pepper/internal/discovery"
	"github.com/agberohq/pepper/internal/registry"
	"github.com/agberohq/pepper/runtime/adapter"
	"github.com/agberohq/pepper/runtime/cli"
)

// Capability is implemented by every registerable unit regardless of runtime.
// Users obtain a Capability via Func, Script, HTTP, CLI, or Dir.
type Capability interface {
	// name returns the capability's registered name.
	name() string
	// buildSpecs returns one or more registry.Spec values.
	// Dir returns multiple; all others return exactly one.
	buildSpecs() ([]*registry.Spec, error)
}

// Use registers a Capability of any runtime type.
// This is the unified replacement for Register/Include/Adapt/Prepare.
//
//	pp.Register(pepper.Script("echo", "./caps/echo.py"))
//	pp.Register(pepper.Func("text.upper", upperFn))
//	pp.Register(pepper.HTTP("llm", "http://localhost:11434").With(pepper.Ollama))
//	pp.Register(pepper.CLI("convert", "ffmpeg"))
//	pp.Register(pepper.Dir("./caps"))
func (p *Pepper) Register(cap Capability, opts ...CapOption) error {
	specs, err := cap.buildSpecs()
	if err != nil {
		return fmt.Errorf("pepper: use %q: %w", cap.name(), err)
	}
	for _, spec := range specs {
		for _, o := range opts {
			o(spec)
		}
		// Fail here, not on the first request: the script runtimes decode
		// envelopes as msgpack, so a JSON codec would leave every worker deaf.
		if isScriptRuntime(spec.Runtime) && p.codec.Name() != string(CodecMsgPack) {
			return fmt.Errorf("pepper: capability %q: the %s runtime speaks msgpack only, "+
				"but the runtime codec is %q — start pepper with pepper.WithCodec(pepper.CodecMsgPack)",
				spec.Name, spec.Runtime, p.codec.Name())
		}
		if err := p.reg.Add(spec); err != nil {
			return fmt.Errorf("pepper: use %q: %w", spec.Name, err)
		}
		p.logRegistered(spec)
	}

	// Non-fatal problems from walking a directory, reported by Register.
	if a, ok := cap.(*attachCap); ok && len(a.skipped) > 0 {
		return &DiscoverError{Skipped: a.skipped}
	}
	return nil
}

// DiscoverError lists paths Attach could not turn into capabilities. The
// capabilities that did parse are registered regardless.
type DiscoverError struct {
	Skipped []error
}

func (e *DiscoverError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "pepper: %d path(s) skipped during discovery ", len(e.Skipped))
	for i, err := range e.Skipped {
		if i == 5 {
			fmt.Fprintf(&b, "; and %d more", len(e.Skipped)-i)
			break
		}
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(err.Error())
	}
	return b.String()
}

// Unwrap exposes every skipped error to errors.Is/As.
func (e *DiscoverError) Unwrap() []error { return e.Skipped }

// isScriptRuntime reports whether rt is served by a bundled subprocess runtime,
// all of which speak msgpack envelopes.
func isScriptRuntime(rt registry.Runtime) bool {
	switch rt {
	case registry.RuntimePython, registry.RuntimeJulia, registry.RuntimeNode, registry.RuntimeRust:
		return true
	default:
		return false
	}
}

func (p *Pepper) logRegistered(spec *registry.Spec) {
	switch spec.Runtime {
	case registry.RuntimePython:
		p.logger.Fields("name", spec.Name, "source", spec.Source).Debug("registered Python capability")
	case registry.RuntimeJulia:
		p.logger.Fields("name", spec.Name, "source", spec.Source).Debug("registered Julia capability")
	case registry.RuntimeNode:
		p.logger.Fields("name", spec.Name, "source", spec.Source).Debug("registered Node capability")
	case registry.RuntimeGo:
		p.logger.Fields("name", spec.Name).Debug("registered Go capability")
	case registry.RuntimeHTTP:
		p.logger.Fields("name", spec.Name).Debug("registered HTTP/adapter capability")
	case registry.RuntimeCLI:
		p.logger.Fields("name", spec.Name).Debug("registered CLI capability")
	}
}

// Script

// scriptCap is a script-based capability. The runtime is inferred from the
// file extension: .py → Python, .jl → Julia. Future runtimes (e.g. .rb, .js)
// follow the same pattern — no API change needed at the call site.
type scriptCap struct {
	capName string
	source  string
	opts    []CapOption
}

// Script creates a script capability. The runtime is inferred from the file
// extension so the same constructor works for every scripted language:
//
//	  .py → Python,  .jl → Julia,  .js / .mjs → Node.js,  .rs → Rust
//
//		pp.Register(pepper.Script("echo",      "./caps/echo.py"))   // Python
//		pp.Register(pepper.Script("embed",     "./caps/embed.jl"))  // Julia
//		pp.Register(pepper.Script("search",    "./caps/search.js")) // Node.js
//		pp.Register(pepper.Script("rerank",    "./caps/rerank.rs")) // Rust
//		pp.Register(pepper.Script("transcribe", "./caps/transcribe.py").
//		    Groups("gpu", "asr").
//		    Config(map[string]any{"model_size": "small"}))
func Script(name, path string) *scriptCap {
	return &scriptCap{capName: name, source: path}
}

func (s *scriptCap) name() string { return s.capName }

func (s *scriptCap) Groups(groups ...string) *scriptCap {
	s.opts = append(s.opts, Groups(groups...))
	return s
}

func (s *scriptCap) Version(v string) *scriptCap {
	s.opts = append(s.opts, Version(v))
	return s
}

func (s *scriptCap) Config(cfg map[string]any) *scriptCap {
	s.opts = append(s.opts, WithConfig(cfg))
	return s
}

func (s *scriptCap) Timeout(d time.Duration) *scriptCap {
	s.opts = append(s.opts, func(spec *registry.Spec) { spec.Timeout = d })
	return s
}

func (s *scriptCap) buildSpecs() ([]*registry.Spec, error) {
	runtime, err := runtimeFromExt(s.source)
	if err != nil {
		return nil, fmt.Errorf("Script %q: %w", s.capName, err)
	}
	spec := &registry.Spec{
		Name:    s.capName,
		Runtime: runtime,
		Source:  s.source,
		Version: defaultCapVersion,
	}
	for _, o := range s.opts {
		o(spec)
	}
	return []*registry.Spec{spec}, nil
}

// runtimeFromExt maps a file extension to the appropriate registry.Runtime.
// Adding support for a new scripted language only requires adding an entry here.
func runtimeFromExt(path string) (registry.Runtime, error) {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".py":
		return registry.RuntimePython, nil
	case ".jl":
		return registry.RuntimeJulia, nil
	case ".js", ".mjs":
		return registry.RuntimeNode, nil
	case ".rs":
		return registry.RuntimeRust, nil
	default:
		return "", fmt.Errorf("unsupported script extension %q — supported: .py, .jl, .js, .mjs, .rs", filepath.Ext(path))
	}
}

// Attach

// attachCap discovers and registers capabilities from a source path.
// The source can be a single file or a directory.
// Attach replaces Dir() entirely and supports:
//   - Static header parsing for scripts (no execution required)
//   - Dynamic probing of executables (opt-in via Probe())
//   - HTTP/MCP service discovery (opt-in via MCP())
type attachCap struct {
	source string
	opts   attachOptions

	// Non-fatal problems from walking a directory, reported by Register.
	skipped []error
}

// attachOptions holds configuration for Attach discovery.
type attachOptions struct {
	probeBinaries bool
	describeArgs  []string
	scriptsOnly   bool
	flat          bool
	maxDepth      int
	globs         []string
	excludes      []string
	filter        func(string) bool
	nameOverride  string
	description   string
	groups        []string
	timeout       time.Duration
	// MCP options
	mcpServer string
	mcpName   string
	mcpAuth   map[string]string
}

// Attach discovers and registers capabilities from a source path.
// The source can be a single file or a directory.
//
//	// Single script file — static header parsing only
//	pp.Register(pepper.Attach("./caps/echo.py"))
//
//	// Directory of scripts — static header parsing only
//	pp.Register(pepper.Attach("./plugins"))
//
//	// Directory with scripts + binaries — static + dynamic probing
//	pp.Register(pepper.Attach("./plugins").Probe())
//
//	// Custom describe flag for binaries
//	pp.Register(pepper.Attach("./plugins").Probe().Args("--introspect"))
//
//	// Restrict to scripts only, even if binaries are present
//	pp.Register(pepper.Attach("./plugins").ScriptsOnly())
//
//	// Top-level directory only (no recursion)
//	pp.Register(pepper.Attach("./plugins").Flat())
//
//	// Match only Python files
//	pp.Register(pepper.Attach("./plugins").Glob("*.py"))
//
//	// Exclude test files
//	pp.Register(pepper.Attach("./plugins").Exclude("test_*.py"))
//
//	// MCP server discovery
//	pp.Register(pepper.Attach("./plugins").MCP("http://localhost:3000/mcp"))
func Attach(source string) *attachCap {
	return &attachCap{source: source}
}

func (a *attachCap) name() string { return a.source }

// Probe enables dynamic probing of executables with describe flags.
func (a *attachCap) Probe() *attachCap {
	a.opts.probeBinaries = true
	a.opts.scriptsOnly = false
	return a
}

// Args sets custom describe flags for executable probing.
func (a *attachCap) Args(args ...string) *attachCap {
	a.opts.describeArgs = args
	return a
}

// ScriptsOnly restricts discovery to scripts, skipping executable probing.
func (a *attachCap) ScriptsOnly() *attachCap {
	a.opts.scriptsOnly = true
	a.opts.probeBinaries = false
	return a
}

// Flat limits discovery to the top-level directory (no recursion).
func (a *attachCap) Flat() *attachCap {
	a.opts.flat = true
	return a
}

// Recursive enables recursive directory traversal (default behavior).
func (a *attachCap) Recursive() *attachCap {
	a.opts.flat = false
	return a
}

// MaxDepth limits directory recursion depth.
func (a *attachCap) MaxDepth(depth int) *attachCap {
	a.opts.maxDepth = depth
	return a
}

// Glob restricts discovery to files matching the given patterns.
func (a *attachCap) Glob(patterns ...string) *attachCap {
	a.opts.globs = patterns
	return a
}

// Exclude skips files matching the given patterns.
func (a *attachCap) Exclude(patterns ...string) *attachCap {
	a.opts.excludes = patterns
	return a
}

// Filter applies a custom predicate to include or exclude files.
func (a *attachCap) Filter(fn func(path string) bool) *attachCap {
	a.opts.filter = fn
	return a
}

// Name overrides the derived name for single-file Attach.
func (a *attachCap) Name(name string) *attachCap {
	a.opts.nameOverride = name
	return a
}

// Description prepends a description for discovered capabilities.
func (a *attachCap) Description(desc string) *attachCap {
	a.opts.description = desc
	return a
}

// Groups sets default groups for discovered capabilities.
func (a *attachCap) Groups(groups ...string) *attachCap {
	a.opts.groups = groups
	return a
}

// Timeout sets the timeout for executable probing.
func (a *attachCap) Timeout(d time.Duration) *attachCap {
	a.opts.timeout = d
	return a
}

// MCP enables HTTP/MCP service discovery from the given server URL.
func (a *attachCap) MCP(serverURL string) *attachCap {
	a.opts.mcpServer = serverURL
	return a
}

// MCPName sets the name for MCP-discovered capabilities.
func (a *attachCap) MCPName(name string) *attachCap {
	a.opts.mcpName = name
	return a
}

// MCPAuth sets authentication headers for MCP discovery.
func (a *attachCap) MCPAuth(headers map[string]string) *attachCap {
	a.opts.mcpAuth = headers
	return a
}

func (a *attachCap) buildSpecs() ([]*registry.Spec, error) {
	// If MCP server is configured, use MCP discovery
	if a.opts.mcpServer != "" {
		return a.buildMCPSpecs()
	}

	// Check if source is a single file or directory
	info, err := os.Stat(a.source)
	if err != nil {
		return nil, fmt.Errorf("pepper.Attach: stat %s: %w", a.source, err)
	}

	if !info.IsDir() {
		return a.buildSingleFileSpecs(a.source)
	}

	// Directory: walk and discover
	return a.buildDirSpecs(a.source)
}

func (a *attachCap) buildSingleFileSpecs(path string) ([]*registry.Spec, error) {
	ext := strings.ToLower(filepath.Ext(path))

	// Script file: parse headers
	if discovery.IsScriptExt(ext) {
		return a.buildScriptSpecs(path)
	}

	// Executable: probe if enabled
	if a.opts.probeBinaries {
		return a.buildExecutableSpecs(path)
	}

	return nil, fmt.Errorf("pepper.Attach: %s is not a recognized script; use .Probe() to discover executables", path)
}

func (a *attachCap) buildScriptSpecs(path string) ([]*registry.Spec, error) {
	var info *discovery.PluginInfo

	if strings.ToLower(filepath.Ext(path)) == ".rs" {
		// Rust identity lives in the capability! macro, never in headers.
		var err error
		info, err = discovery.ParseRustPluginInfo(path)
		if err != nil {
			return nil, fmt.Errorf("pepper.Attach: %w", err)
		}
	} else {
		parser := &discovery.HeaderParser{}
		headers, err := parser.Parse(path)
		if err != nil {
			return nil, fmt.Errorf("pepper.Attach: parse headers %s: %w", path, err)
		}
		info = discovery.ParsePluginInfo(path, headers)
	}

	if a.opts.nameOverride != "" {
		for i := range info.Capabilities {
			info.Capabilities[i].Name = a.opts.nameOverride
		}
	}

	return a.compilePluginInfo(info)
}

func (a *attachCap) buildDirSpecs(dir string) ([]*registry.Spec, error) {
	walker := &discovery.Walker{
		Flat:          a.opts.flat,
		MaxDepth:      a.opts.maxDepth,
		Globs:         a.opts.globs,
		Excludes:      a.opts.excludes,
		Filter:        a.opts.filter,
		ProbeBinaries: a.opts.probeBinaries,
		DescribeArgs:  a.opts.describeArgs,
		// Attach(...).Probe().Timeout(d) applies to walked probes too.
		ProbeTimeout: a.opts.timeout.String(),
	}

	plugins, err := walker.Walk(dir)
	if err != nil {
		return nil, fmt.Errorf("pepper.Attach: walk %s: %w", dir, err)
	}

	// The walker records unreadable dirs and unparsable files rather than
	// aborting; carry them out so Register can surface them.
	a.skipped = append(a.skipped, walker.Errors...)

	var specs []*registry.Spec
	for _, info := range plugins {
		if a.opts.nameOverride != "" && len(info.Capabilities) == 1 {
			info.Capabilities[0].Name = a.opts.nameOverride
		}
		moreSpecs, err := a.compilePluginInfo(info)
		if err != nil {
			// One broken plugin does not kill the directory (SPEC §3.6):
			// record it and carry on.
			a.skipped = append(a.skipped,
				fmt.Errorf("pepper.Attach: %s: %w", info.Source, err))
			continue
		}
		specs = append(specs, moreSpecs...)
	}

	return specs, nil
}

func (a *attachCap) buildExecutableSpecs(path string) ([]*registry.Spec, error) {
	prober := &discovery.Prober{
		Timeout:      a.opts.timeout,
		DescribeArgs: a.opts.describeArgs,
	}

	info, err := prober.Probe(path)
	if err != nil {
		return nil, fmt.Errorf("pepper.Attach: probe %s: %w", path, err)
	}

	return a.compilePluginInfo(info)
}

func (a *attachCap) buildMCPSpecs() ([]*registry.Spec, error) {
	// MCP auto-registration (tools/list → one capability per tool, docs/SPEC.md §6)
	// is specified but not implemented yet. Refuse loudly instead of registering a
	// single nameless wildcard capability that looks like success and then fails on
	// every call.
	return nil, fmt.Errorf(
		"pepper.Attach: MCP auto-registration is not implemented yet (docs/SPEC.md §6); "+
			"use pepper.MCP(name, %q) or pp.AdaptMCP(%q) to register the server as a single "+
			"wildcard capability", a.opts.mcpServer, a.opts.mcpServer)
}

func (a *attachCap) compilePluginInfo(info *discovery.PluginInfo) ([]*registry.Spec, error) {
	compiled, err := discovery.CompileToSpecs(info)
	if err != nil {
		return nil, err
	}

	var specs []*registry.Spec
	for _, cs := range compiled {
		var runtime registry.Runtime
		var cliSpec any

		switch info.Kind {
		case discovery.KindScript:
			runtime, err = runtimeFromExt(info.Source)
			if err != nil {
				return nil, err
			}
		case discovery.KindExecutable:
			runtime = registry.RuntimeCLI
			cliSpec = a.compileCLISpec(cs)
		case discovery.KindMCP:
			runtime = registry.RuntimeHTTP
		}

		spec := &registry.Spec{
			Name:          cs.Name,
			Version:       cs.Version,
			Description:   cs.Description,
			Runtime:       runtime,
			Source:        cs.Source,
			Groups:        cs.Groups,
			Deps:          cs.Deps,
			Timeout:       cs.Timeout,
			MaxConcurrent: cs.MaxConcurrent,
			InputSchema:   cs.InputSchema,
			OutputSchema:  cs.OutputSchema,
			CLISpec:       cliSpec,
		}

		// Apply default groups from Attach options
		if len(a.opts.groups) > 0 && len(spec.Groups) == 0 {
			spec.Groups = append(spec.Groups, a.opts.groups...)
		}

		// Apply description prepend
		if a.opts.description != "" && spec.Description != "" {
			spec.Description = a.opts.description + ": " + spec.Description
		} else if a.opts.description != "" {
			spec.Description = a.opts.description
		}

		specs = append(specs, spec)
	}

	return specs, nil
}

func (a *attachCap) compileCLISpec(cs *discovery.CompiledSpec) *cli.CMDSpec {
	inputMode := cli.InputJSONStdin
	switch cs.Invocation.InputMode {
	case "msgpack_stdin":
		inputMode = cli.InputMsgPackStdin
	case "tempfile":
		inputMode = cli.InputTempFile
	}

	outputMode := cli.OutputJSONStdout
	switch cs.Invocation.OutputMode {
	case "msgpack_stdout":
		outputMode = cli.OutputMsgPackOut
	case "tempfile":
		outputMode = cli.OutputTempFile
	}

	return &cli.CMDSpec{
		Command:    cs.Invocation.Command,
		Args:       cs.Invocation.Args,
		InputMode:  inputMode,
		OutputMode: outputMode,
		InputGlob:  cs.Invocation.InputGlob,
		OutputGlob: cs.Invocation.OutputGlob,
		WorkDir:    cs.Invocation.WorkDir,
		Env:        cs.Invocation.Env,
		Groups:     cs.Groups,
	}
}

// isScriptFile reports whether a filename is a registerable capability script.
// Hidden files (starting with "."), infrastructure files (runtime.py, runtime.jl,
// cap.py, cap.jl, transport.jl), and unsupported extensions are excluded.
//
// .rs is deliberately excluded: Dir() freezes its historic behaviour, and a Rust
// capability's identity comes from its capability! macro, not its path. Attach
// discovers .rs files through ParseRustPluginInfo instead.
func isScriptFile(name string) bool {
	if strings.HasPrefix(name, ".") {
		return false
	}
	if discovery.SkipFiles[name] {
		return false
	}
	ext := strings.ToLower(filepath.Ext(name))
	return ext == ".py" || ext == ".jl" || ext == ".js" || ext == ".mjs"
}

// Dir — deprecated compatibility constructor

// dirCap registers every script file under a directory using path-derived names.
type dirCap struct {
	dir  string
	opts []CapOption
}

// Dir registers every script file found under dir as a capability.
//
// Behaviour is frozen for compatibility with existing hosts: the runtime is
// inferred from each file's extension, the capability name is derived from the
// file path (e.g. "audio/convert.py" → "audio.convert"), and pepper: headers
// are ignored.
//
// Deprecated: use Attach, which reads headers and is the single discovery
// constructor (docs/SPEC.md §3).
func Dir(dir string) *dirCap {
	return &dirCap{dir: dir}
}

func (d *dirCap) name() string { return d.dir }

func (d *dirCap) Groups(groups ...string) *dirCap {
	d.opts = append(d.opts, Groups(groups...))
	return d
}

func (d *dirCap) Config(cfg map[string]any) *dirCap {
	d.opts = append(d.opts, WithConfig(cfg))
	return d
}

func (d *dirCap) buildSpecs() ([]*registry.Spec, error) {
	var specs []*registry.Spec
	err := d.walkDir(d.dir, func(path string) error {
		rt, err := runtimeFromExt(path)
		if err != nil {
			// Unknown extension — skip silently (e.g. README.md, .gitignore)
			return nil
		}
		spec := &registry.Spec{
			Name:    registry.DirNameToCap(path),
			Runtime: rt,
			Source:  path,
			Version: defaultCapVersion,
		}
		for _, o := range d.opts {
			o(spec)
		}
		specs = append(specs, spec)
		return nil
	})
	return specs, err
}

func (d *dirCap) walkDir(dir string, fn func(string) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("Dir %q: %w", dir, err)
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || name == "__pycache__" || name == "node_modules" {
			continue
		}
		fullPath := filepath.Join(dir, name)
		if e.IsDir() {
			if err := d.walkDir(fullPath, fn); err != nil {
				return err
			}
			continue
		}
		if isScriptFile(name) {
			if err := fn(fullPath); err != nil {
				return err
			}
		}
	}
	return nil
}

// Func

// funcCap wraps a typed Go function as a capability.
// The framework handles map[string]any ↔ typed struct conversion.
type funcCap[In any, Out any] struct {
	capName string
	fn      func(context.Context, In) (Out, error)
	opts    []CapOption
}

// Func creates a typed Go capability from a plain function.
// The framework handles conversion between the wire map[string]any and
// the typed In/Out structs — users never see map[string]any.
//
//	type TextInput  struct { Text string `json:"text"` }
//	type TextOutput struct { Text string `json:"text"` }
//
//	pp.Register(pepper.Func("text.upper", func(ctx context.Context, in TextInput) (TextOutput, error) {
//	    return TextOutput{Text: strings.ToUpper(in.Text)}, nil
//	}))
func Func[In any, Out any](name string, fn func(context.Context, In) (Out, error), opts ...CapOption) *funcCap[In, Out] {
	return &funcCap[In, Out]{capName: name, fn: fn, opts: opts}
}

func (f *funcCap[In, Out]) name() string { return f.capName }

func (f *funcCap[In, Out]) Groups(groups ...string) *funcCap[In, Out] {
	f.opts = append(f.opts, Groups(groups...))
	return f
}

func (f *funcCap[In, Out]) Version(v string) *funcCap[In, Out] {
	f.opts = append(f.opts, Version(v))
	return f
}

func (f *funcCap[In, Out]) buildSpecs() ([]*registry.Spec, error) {
	wrapper := &typedWorkerWrapper[In, Out]{capName: f.capName, fn: f.fn}
	spec := &registry.Spec{
		Name:     f.capName,
		Runtime:  registry.RuntimeGo,
		GoWorker: wrapper,
		Version:  defaultCapVersion,
	}
	for _, o := range f.opts {
		o(spec)
	}
	return []*registry.Spec{spec}, nil
}

// typedWorkerWrapper adapts a typed func(In) (Out, error) to the internal
// core.Worker interface. This is the single conversion boundary.
type typedWorkerWrapper[In any, Out any] struct {
	capName   string
	fn        func(context.Context, In) (Out, error)
	marshal   func(any) ([]byte, error) // set at boot by bootGoWorkers via CodecSetter
	unmarshal func([]byte, any) error   // set at boot
}

func (w *typedWorkerWrapper[In, Out]) Setup(cap string, config map[string]any) error {
	return nil
}

func (w *typedWorkerWrapper[In, Out]) Run(ctx context.Context, _ string, in core.In) (core.In, error) {
	// Decode map[string]any → typed In via JSON round-trip (respects json: tags).
	// The input map has JSON-tagged keys because toWireInput uses json.Marshal.
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("pepper.Func: encode input: %w", err)
	}
	var typed In
	if err := json.Unmarshal(raw, &typed); err != nil {
		return nil, fmt.Errorf("pepper.Func: decode input into %T: %w", typed, err)
	}

	// Call the user function.
	out, err := w.fn(ctx, typed)
	if err != nil {
		return nil, err
	}

	// Encode Out → map[string]any.
	// When the wire codec is msgpack with SetCustomStructTag("msgpack"), encoding
	// Out directly via the codec produces map keys from the struct field names
	// (e.g. "Text"), which the caller's codec.Unmarshal can match back to the
	// same field. JSON tags (e.g. json:"text") are NOT used by msgpack, so the
	// naive json.Marshal→json.Unmarshal path produces lowercase keys ("text")
	// that msgpack cannot decode back into the struct field ("Text") → empty result.
	// Encoding Out via the wire codec then decoding to map preserves round-trip fidelity.
	if w.marshal != nil {
		outBytes, err := w.marshal(out)
		if err != nil {
			return nil, fmt.Errorf("pepper.Func: encode output: %w", err)
		}
		var result core.In
		if err := w.unmarshal(outBytes, &result); err != nil {
			return nil, fmt.Errorf("pepper.Func: decode output to map: %w", err)
		}
		return result, nil
	}
	// No codec set (should not happen in production) — JSON fallback.
	outRaw, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("pepper.Func: encode output: %w", err)
	}
	var result core.In
	if err := json.Unmarshal(outRaw, &result); err != nil {
		return nil, fmt.Errorf("pepper.Func: decode output: %w", err)
	}
	return result, nil
}

// SetCodec injects the wire codec's marshal/unmarshal functions so that
// typed output structs are encoded with the correct tag semantics.
// Called by bootGoWorkers immediately after the wrapper is created.
func (w *typedWorkerWrapper[In, Out]) SetCodec(
	marshal func(any) ([]byte, error),
	unmarshal func([]byte, any) error,
) {
	w.marshal = marshal
	w.unmarshal = unmarshal
}

func (w *typedWorkerWrapper[In, Out]) Capabilities() []core.Capability {
	return []core.Capability{{Name: w.capName, Version: defaultCapVersion}}
}

// HTTP

// httpCap wraps an HTTP adapter builder as a Capability.
type httpCap struct {
	capName string
	builder *adapter.HTTPBuilder
}

// HTTP creates an HTTP adapter capability.
//
//	pp.Register(pepper.HTTP("llm", "http://localhost:11434").With(pepper.Ollama))
//	pp.Register(pepper.HTTP("weather", "https://api.weather.com").
//	    Auth(pepper.BearerToken(key)).
//	    Timeout(10*time.Second))
func HTTP(name, baseURL string) *httpCap {
	return &httpCap{capName: name, builder: adapter.HTTP(baseURL)}
}

func (h *httpCap) name() string { return h.capName }

func (h *httpCap) With(a adapter.Adapter) *httpCap {
	h.builder = h.builder.With(a)
	return h
}

func (h *httpCap) Auth(auth adapter.AuthProvider) *httpCap {
	h.builder = h.builder.Auth(auth)
	return h
}

func (h *httpCap) Timeout(d time.Duration) *httpCap {
	h.builder = h.builder.Timeout(d)
	return h
}

func (h *httpCap) Groups(groups ...string) *httpCap {
	h.builder = h.builder.Groups(groups...)
	return h
}

func (h *httpCap) MapRequest(fn func(map[string]any) (*adapter.Request, error)) *httpCap {
	h.builder = h.builder.MapRequest(fn)
	return h
}

func (h *httpCap) MapResponse(fn func(*adapter.Response) (map[string]any, error)) *httpCap {
	h.builder = h.builder.MapResponse(fn)
	return h
}

func (h *httpCap) buildSpecs() ([]*registry.Spec, error) {
	spec := h.builder.BuildSpec(h.capName)
	if spec == nil {
		spec = &registry.Spec{Name: h.capName, Runtime: registry.RuntimeHTTP, Version: defaultCapVersion}
	}
	return []*registry.Spec{spec}, nil
}

// MCP creates an MCP adapter capability.
//
//	pp.Register(pepper.MCP("tools", "https://mcp.example.com/sse"))
func MCP(name, serverURL string) *mcpCap {
	return &mcpCap{capName: name, builder: adapter.MCP(serverURL)}
}

type mcpCap struct {
	capName string
	builder *adapter.MCPBuilder
}

func (m *mcpCap) name() string { return m.capName }

func (m *mcpCap) Groups(groups ...string) *mcpCap {
	m.builder = m.builder.Groups(groups...)
	return m
}

func (m *mcpCap) buildSpecs() ([]*registry.Spec, error) {
	spec := m.builder.BuildSpec(m.capName)
	if spec == nil {
		spec = &registry.Spec{Name: m.capName, Runtime: registry.RuntimeHTTP, Version: defaultCapVersion}
	}
	return []*registry.Spec{spec}, nil
}

// CLI

// cliCap wraps a CLI builder as a Capability.
type cliCap struct {
	capName string
	builder *cli.Builder
	opts    []CapOption
}

// CLI creates a CLI tool capability.
//
// The default I/O contract is temp-file based: the payload is written to a
// temp file whose path replaces {input} in the args, and the result is read
// back from the temp file whose path replaces {output}. Pass glob patterns
// with Input/Output, or switch to stdin/stdout with Stdin/Stdout.
//
//	pp.Register(pepper.CLI("video.thumbs", "ffmpeg", "-y", "-i", "{input}", "{output}").
//	    Input("frame-*.png").
//	    Output("thumbs-*.png"))
//
//	pp.Register(pepper.CLI("video.probe", "ffprobe", "-v", "quiet",
//	    "-print_format", "json", "-show_format", "-").
//	    Stdin(pepper.JSONStdin).
//	    Stdout(pepper.JSONStdout))
func CLI(name, command string, args ...string) *cliCap {
	return &cliCap{capName: name, builder: cli.CMD(command, args...)}
}

func (c *cliCap) name() string { return c.capName }

func (c *cliCap) Groups(groups ...string) *cliCap {
	c.builder = c.builder.Groups(groups...)
	return c
}

// Args replaces the command arguments. They may contain {input}, {output}, and
// {field_name} placeholders, where field names are substituted from the input map.
func (c *cliCap) Args(args ...string) *cliCap {
	c.builder = c.builder.Args(args...)
	return c
}

// Input passes the payload to the process as a temp file whose name matches
// glob, and substitutes {input} in the args with that path.
func (c *cliCap) Input(glob string) *cliCap {
	c.builder = c.builder.Input(glob)
	return c
}

// Output reads the result from a temp file whose name matches glob, and
// substitutes {output} in the args with that path.
func (c *cliCap) Output(glob string) *cliCap {
	c.builder = c.builder.Output(glob)
	return c
}

// Stdin encodes the payload onto the process stdin instead of a temp file.
// Use pepper.JSONStdin or pepper.MsgPackStdin.
func (c *cliCap) Stdin(mode cli.InputMode) *cliCap {
	c.builder = c.builder.Stdin(mode)
	return c
}

// Stdout decodes the result from the process stdout instead of a temp file.
// Use pepper.JSONStdout.
func (c *cliCap) Stdout(mode cli.OutputMode) *cliCap {
	c.builder = c.builder.Stdout(mode)
	return c
}

// WorkDir sets the working directory the process runs in.
func (c *cliCap) WorkDir(dir string) *cliCap {
	c.builder = c.builder.WorkDir(dir)
	return c
}

// Pool keeps n warm processes alive behind a line-framed protocol.
func (c *cliCap) Pool(n int) *cliCap {
	c.builder = c.builder.Pool(n)
	return c
}

// Env appends extra environment variables ("KEY=value" pairs) to the process.
func (c *cliCap) Env(kv ...string) *cliCap {
	c.builder = c.builder.Env(kv...)
	return c
}

func (c *cliCap) Timeout(d time.Duration) *cliCap {
	// cli.Builder has no Timeout method; store it as a CapOption applied at buildSpecs time.
	c.opts = append(c.opts, func(spec *registry.Spec) { spec.Timeout = d })
	return c
}

func (c *cliCap) buildSpecs() ([]*registry.Spec, error) {
	spec := c.builder.BuildSpec(c.capName)
	if spec == nil {
		spec = &registry.Spec{Name: c.capName, Runtime: registry.RuntimeCLI, Version: defaultCapVersion}
	}
	for _, o := range c.opts {
		o(spec)
	}
	return []*registry.Spec{spec}, nil
}
