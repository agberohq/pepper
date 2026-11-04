package discovery

import (
	"encoding/json"
	"errors"
	"github.com/agberohq/pepper/internal/config"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestHeaderParserConformance(t *testing.T) {
	tests := []struct {
		name    string
		src     string
		want    map[string]string
		notWant []string
	}{
		{
			name: "python header",
			src:  "# pepper:name = text.echo\n# pepper:version = 1.2.3\n\ndef run(inputs):\n    pass\n",
			want: map[string]string{"name": "text.echo", "version": "1.2.3"},
		},
		{
			name: "shebang skipped",
			src:  "#!/usr/bin/env python3\n# pepper:name = x\nimport os\n",
			want: map[string]string{"name": "x"},
		},
		{
			name: "slash comments for js and rust",
			src:  "// pepper:name = search.web\n// pepper:groups = search\n\nasync function run(inputs) {}\n",
			want: map[string]string{"name": "search.web", "groups": "search"},
		},
		{
			name: "rust doc comments skipped",
			src:  "//! crate docs\n// pepper:name = rust.echo\nuse foo::bar;\n",
			want: map[string]string{"name": "rust.echo"},
		},
		{
			name: "last key wins",
			src:  "# pepper:name = first\n# pepper:name = second\n\ndef run():\n    pass\n",
			want: map[string]string{"name": "second"},
		},
		{
			name:    "stops at first code line",
			src:     "# pepper:name = keep\ndef run():\n    # pepper:name = dropped\n",
			want:    map[string]string{"name": "keep"},
			notWant: []string{"dropped"},
		},
		{
			// Regression: the final header line often has no trailing newline and
			// arrived together with io.EOF, silently losing pepper:name.
			name: "header on last line without newline",
			src:  "# pepper:version = 2.0.0\n# pepper:name = tail.end",
			want: map[string]string{"name": "tail.end", "version": "2.0.0"},
		},
		{
			// Regression: values must stay verbatim, as cap.py/cap.jl keep quotes.
			name: "values are not unquoted",
			src:  `# pepper:description = "quoted value"` + "\ndef run():\n    pass\n",
			want: map[string]string{"description": `"quoted value"`},
		},
	}

	p := &HeaderParser{}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := p.ParseString(tc.src)
			if err != nil {
				t.Fatalf("ParseString: %v", err)
			}
			for k, want := range tc.want {
				if got[k] != want {
					t.Errorf("header %q = %q, want %q (all: %v)", k, got[k], want, got)
				}
			}
			for _, k := range tc.notWant {
				for _, v := range got {
					if v == k {
						t.Errorf("header %q unexpectedly parsed as %q", k, v)
					}
				}
			}
		})
	}
}

func TestParsePluginInfoDefaults(t *testing.T) {
	info := ParsePluginInfo("/tmp/caps/audio/convert.py", map[string]string{})
	if info.Kind != KindScript {
		t.Errorf("Kind = %v, want KindScript", info.Kind)
	}
	if len(info.Capabilities) != 1 {
		t.Fatalf("capabilities = %d, want 1", len(info.Capabilities))
	}
	if got, want := info.Capabilities[0].Name, "audio.convert"; got != want {
		t.Errorf("derived name = %q, want %q", got, want)
	}
	if got, want := info.Version, config.DefaultScriptVersion; got != want {
		t.Errorf("default version = %q, want %q", got, want)
	}

	// Unknown header keys must be ignored, not invented.
	info = ParsePluginInfo("/tmp/x.py", map[string]string{
		"name": "x.cap", "capability": "a,b", "input_schema": `{"type":"object"}`,
	})
	if len(info.Capabilities) != 1 || info.Capabilities[0].Name != "x.cap" {
		t.Errorf("unexpected capabilities: %+v", info.Capabilities)
	}
	if info.Capabilities[0].InputSchema != nil {
		t.Error("input_schema header must not be interpreted")
	}
}

func TestParseRustPluginInfo(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "echo.rs")
	src := `use pepper_runtime::prelude::*;

capability! {
    name: "rust.echo",
    version: "0.1.0",
    groups: ["default", "fast"],
    max_concurrent: 4,
    description: "Uppercase a string",
    handler: Echo,
}
`
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}

	info, err := ParseRustPluginInfo(path)
	if err != nil {
		t.Fatalf("ParseRustPluginInfo: %v", err)
	}
	cap := info.Capabilities[0]
	if cap.Name != "rust.echo" || cap.Version != "0.1.0" || cap.MaxConcurrent != 4 {
		t.Errorf("unexpected capability: %+v", cap)
	}
	if len(cap.Groups) != 2 || cap.Groups[1] != "fast" {
		t.Errorf("groups = %v, want [default fast]", cap.Groups)
	}

	// A file with a header but no macro is an error: the runtime would reject it.
	bad := filepath.Join(dir, "bad.rs")
	_ = os.WriteFile(bad, []byte("// pepper:name = rust.bad\nfn main() {}\n"), 0o600)
	if _, err := ParseRustPluginInfo(bad); err == nil {
		t.Error("expected an error for a Rust file without a capability! macro")
	}
}

func TestValidateName(t *testing.T) {
	valid := []string{"search", "text.summarize", "audio.denoise-v2", "mcp.get_weather", "a1.b2"}
	for _, n := range valid {
		if err := ValidateName(n); err != nil {
			t.Errorf("ValidateName(%q) = %v, want nil", n, err)
		}
	}
	invalid := []string{"", "pepper:inline", "Text.Upper", "trailing.", ".leading", "has space"}
	for _, n := range invalid {
		if err := ValidateName(n); err == nil {
			t.Errorf("ValidateName(%q) = nil, want error", n)
		}
	}
}

func TestCompileToSpecsExecutableDefaults(t *testing.T) {
	info := &PluginInfo{
		Kind:    KindExecutable,
		Name:    "search.plugin",
		Version: "1.0.0",
		Source:  "/opt/plugins/search",
		Capabilities: []PluginCapability{
			{Name: "search.wikipedia"},
		},
	}

	specs, err := CompileToSpecs(info)
	if err != nil {
		t.Fatalf("CompileToSpecs: %v", err)
	}
	if len(specs) != 1 {
		t.Fatalf("specs = %d, want 1", len(specs))
	}
	s := specs[0]
	if s.Version != "1.0.0" {
		t.Errorf("version = %q, want 1.0.0", s.Version)
	}
	if s.Invocation.Command != info.Source {
		t.Errorf("command = %q, want %q", s.Invocation.Command, info.Source)
	}
	if len(s.Invocation.Args) != 2 || s.Invocation.Args[1] != "{cap}" {
		t.Errorf("args = %v, want [--invoke {cap}]", s.Invocation.Args)
	}
	if s.Invocation.InputMode != "json_stdin" || s.Invocation.OutputMode != "json_stdout" {
		t.Errorf("modes = %q/%q, want json_stdin/json_stdout", s.Invocation.InputMode, s.Invocation.OutputMode)
	}
}

func TestCompileToSpecsModeNormalisation(t *testing.T) {
	base := func(inv Invocation) *PluginInfo {
		return &PluginInfo{
			Kind: KindExecutable, Name: "p", Source: "/p",
			Capabilities: []PluginCapability{{Name: "p.one", Invocation: inv}},
		}
	}

	// The hyphenated protocol spelling must work, and temp-file needs globs.
	if _, err := CompileToSpecs(base(Invocation{
		Args: []string{"--in", "{input}"}, InputMode: "temp-file",
		OutputMode: "json-stdout", InputGlob: "in-*.bin",
	})); err != nil {
		t.Errorf("temp-file with glob should compile, got %v", err)
	}

	if _, err := CompileToSpecs(base(Invocation{InputMode: "temp-file"})); err == nil {
		t.Error("temp-file without input_glob must be rejected")
	}
	if _, err := CompileToSpecs(base(Invocation{InputMode: "msgpack-stdin"})); err == nil {
		t.Error("msgpack-stdin must be rejected in protocol v1")
	}
	if _, err := CompileToSpecs(base(Invocation{InputMode: "carrier-pigeon"})); err == nil {
		t.Error("unknown mode must be rejected")
	}
	if _, err := CompileToSpecs(base(Invocation{Args: []string{"--in", "{input}"}})); err == nil {
		t.Error("{input} without temp-file mode must be rejected")
	}
}

func TestCompileToSpecsMultiCapabilityRequiresCap(t *testing.T) {
	info := &PluginInfo{
		Kind: KindExecutable, Name: "multi", Source: "/multi",
		Capabilities: []PluginCapability{
			{Name: "multi.a", Invocation: Invocation{Args: []string{"--run"}}},
			{Name: "multi.b", Invocation: Invocation{Args: []string{"--run", "{cap}"}}},
		},
	}
	if _, err := CompileToSpecs(info); err == nil {
		t.Error("multi-capability plugin without {cap} must be rejected")
	}
}

// writeScript creates an executable shell script fixture.
func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	return path
}

func TestProbeVerdicts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script fixtures are POSIX-only")
	}
	dir := t.TempDir()

	valid := writeScript(t, dir, "good",
		"#!/bin/sh\necho '{\"protocol\":1,\"name\":\"demo.plugin\",\"capabilities\":[{\"name\":\"demo.echo\"}]}'\n")
	notPlugin := writeScript(t, dir, "plain", "#!/bin/sh\nexit 2\n")
	noProtocol := writeScript(t, dir, "noproto",
		"#!/bin/sh\necho '{\"name\":\"x\",\"capabilities\":[{\"name\":\"x.y\"}]}'\n")
	badProtocol := writeScript(t, dir, "v2",
		"#!/bin/sh\necho '{\"protocol\":2,\"name\":\"x\",\"capabilities\":[{\"name\":\"x.y\"}]}'\n")
	noCaps := writeScript(t, dir, "nocaps", "#!/bin/sh\necho '{\"protocol\":1,\"name\":\"x\"}'\n")

	p := &Prober{Timeout: 10 * time.Second, TotalBudget: 30 * time.Second}

	info, err := p.Probe(valid)
	if err != nil {
		t.Fatalf("Probe(valid): %v", err)
	}
	if info.Kind != KindExecutable || info.DescribeFlag == "" || info.Protocol != ProtocolV1 {
		t.Errorf("unexpected info: %+v", info)
	}

	var notAPlugin *NotAPluginError
	if _, err := p.Probe(notPlugin); !errors.As(err, &notAPlugin) {
		t.Errorf("Probe(non-plugin) error = %v, want *NotAPluginError", err)
	}
	if _, err := p.Probe(noProtocol); !errors.As(err, &notAPlugin) {
		t.Errorf("Probe(no protocol) error = %v, want *NotAPluginError", err)
	}

	var invalid *InvalidPluginError
	if _, err := p.Probe(badProtocol); !errors.As(err, &invalid) {
		t.Errorf("Probe(protocol 2) error = %v, want *InvalidPluginError", err)
	}
	if _, err := p.Probe(noCaps); !errors.As(err, &invalid) {
		t.Errorf("Probe(no caps) error = %v, want *InvalidPluginError", err)
	}
}

func TestProbeBudgetEnforced(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script fixtures are POSIX-only")
	}
	dir := t.TempDir()
	slow := writeScript(t, dir, "slow", "#!/bin/sh\nsleep 5\necho '{\"protocol\":1}'\n")

	start := time.Now()
	p := &Prober{Timeout: 200 * time.Millisecond, TotalBudget: 700 * time.Millisecond}
	_, err := p.Probe(slow)

	var notAPlugin *NotAPluginError
	if !errors.As(err, &notAPlugin) {
		t.Fatalf("Probe(slow) error = %v, want *NotAPluginError", err)
	}
	// Three candidates × 200ms, plus process teardown — must not run to 5s.
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("probe took %v; the per-candidate/total budget was not enforced", elapsed)
	}
}

func TestWalkerMaxDepth(t *testing.T) {
	root := t.TempDir()
	deep := filepath.Join(root, "a", "b")
	if err := os.MkdirAll(deep, 0o755); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	for _, p := range []string{
		filepath.Join(root, "top.py"),
		filepath.Join(root, "a", "mid.py"),
		filepath.Join(deep, "bottom.py"),
	} {
		if err := os.WriteFile(p, []byte("# pepper:name = x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	names := func(w *Walker) []string {
		infos, err := w.Walk(root)
		if err != nil {
			t.Fatalf("Walk: %v", err)
		}
		var out []string
		for _, i := range infos {
			out = append(out, filepath.Base(i.Source))
		}
		return out
	}

	// MaxDepth 1 means "top level only" — it must not mean "unlimited".
	if got := names(&Walker{MaxDepth: 1}); len(got) != 1 || got[0] != "top.py" {
		t.Errorf("MaxDepth 1 = %v, want [top.py]", got)
	}
	if got := names(&Walker{MaxDepth: 2}); !strings.Contains(strings.Join(got, ","), "mid.py") {
		t.Errorf("MaxDepth 2 = %v, want mid.py included", got)
	}
	if got := names(&Walker{}); len(got) != 3 {
		t.Errorf("unlimited = %v, want 3 files", got)
	}
}

// spec54Body is a describe response exactly as the spec spells it: timeout as a
// duration string, snake_case keys.
const spec54Body = `{
  "protocol": 1,
  "name": "search.wiki-plugin",
  "version": "1.0.0",
  "description": "Wikipedia search integration",
  "capabilities": [
    {
      "name": "search.wikipedia",
      "version": "1.0.0",
      "description": "Search Wikipedia",
      "groups": ["search"],
      "deps": ["pydantic>=2.0"],

      "invocation": {
        "args":   ["--invoke", "{cap}"],
        "input":  "json-stdin",
        "output": "json-stdout"
      },

      "timeout": "30s",
      "max_concurrent": 4,

      "input_schema":  { "type": "object" },
      "output_schema": { "type": "object" }
    }
  ]
}`

func TestProbeDecodesSpecFiveFourResponse(t *testing.T) {
	// Decode directly, the same call the prober makes after the protocol gate,
	// then exercise the compiler like the prober does.
	var info PluginInfo
	if err := json.Unmarshal([]byte(spec54Body), &info); err != nil {
		t.Fatalf("decode §5.4 body: %v", err)
	}
	info.Kind = KindExecutable
	info.Source = "/opt/plugins/wiki-plugin"

	specs, err := CompileToSpecs(&info)
	if err != nil {
		t.Fatalf("CompileToSpecs: %v", err)
	}
	if len(specs) != 1 {
		t.Fatalf("specs = %d, want 1", len(specs))
	}
	s := specs[0]
	if s.Timeout != 30*time.Second {
		t.Errorf("timeout = %v, want 30s (string form)", s.Timeout)
	}
	if s.MaxConcurrent != 4 {
		t.Errorf("max_concurrent = %d, want 4", s.MaxConcurrent)
	}
	if s.InputSchema == nil || s.OutputSchema == nil {
		t.Error("schemas must survive the snake_case wire keys")
	}
	if len(s.Deps) != 1 || s.Deps[0] != "pydantic>=2.0" {
		t.Errorf("deps = %v, want [pydantic>=2.0]", s.Deps)
	}
	if s.Groups == nil || len(s.Groups) != 1 || s.Groups[0] != "search" {
		t.Errorf("groups = %v, want [search]", s.Groups)
	}
	if s.Invocation.InputMode != "json_stdin" || s.Invocation.OutputMode != "json_stdout" {
		t.Errorf("modes = %q/%q, want json_stdin/json_stdout", s.Invocation.InputMode, s.Invocation.OutputMode)
	}
}

func TestProbeDecodesTempFileInvocation(t *testing.T) {
	// A plugin that declares temp-file I/O must compile to temp-file, not be
	// defaulted into json_stdin/json_stdout.
	body := `{
  "protocol": 1, "name": "media", "capabilities": [{
    "name": "media.convert",
    "invocation": { "args": ["--in", "{input}", "--out", "{output}"],
                    "input": "temp-file", "input_glob": "in-*.bin",
                    "output": "temp-file", "output_glob": "out-*.bin" }
  }]
}`
	var info PluginInfo
	if err := json.Unmarshal([]byte(body), &info); err != nil {
		t.Fatalf("decode: %v", err)
	}
	info.Kind = KindExecutable
	info.Source = "/opt/plugins/media"

	specs, err := CompileToSpecs(&info)
	if err != nil {
		t.Fatalf("CompileToSpecs: %v", err)
	}
	inv := specs[0].Invocation
	if inv.InputMode != "tempfile" || inv.OutputMode != "tempfile" {
		t.Errorf("modes = %q/%q, want tempfile/tempfile", inv.InputMode, inv.OutputMode)
	}
	if inv.InputGlob != "in-*.bin" || inv.OutputGlob != "out-*.bin" {
		t.Errorf("globs = %q/%q", inv.InputGlob, inv.OutputGlob)
	}
}

func TestCompileToSpecsTempFileRequiresInput(t *testing.T) {
	info := &PluginInfo{
		Kind: KindExecutable, Name: "p", Source: "/p",
		Capabilities: []PluginCapability{{
			Name:       "p.one",
			Invocation: Invocation{InputMode: "temp-file", InputGlob: "in-*.bin"},
		}},
	}
	if _, err := CompileToSpecs(info); err == nil {
		t.Error("temp-file input without {input} in args must be rejected")
	}
}

func TestCompileInvocationWorkDirResolved(t *testing.T) {
	// WorkDir must be made absolute against the executable's own directory at
	// compile time: the CLI runner assigns WorkDir directly to cmd.Dir, where a
	// relative value resolves against the host process's cwd instead.
	body := `{
  "protocol": 1, "name": "assets", "capabilities": [{
    "name": "assets.load",
    "invocation": { "args": ["--invoke", "{cap}"], "work_dir": "assets" }
  }]
}`
	var info PluginInfo
	if err := json.Unmarshal([]byte(body), &info); err != nil {
		t.Fatalf("decode: %v", err)
	}
	info.Kind = KindExecutable
	info.Source = "/opt/plugins/assets/bundle"

	specs, err := CompileToSpecs(&info)
	if err != nil {
		t.Fatalf("CompileToSpecs: %v", err)
	}
	wd := specs[0].Invocation.WorkDir
	// The executable is /opt/plugins/assets/bundle, so its directory is
	// /opt/plugins/assets; "assets" resolves inside it (SPEC §5.5). "Driveless
	// absolute" differs per platform, so assert the exact join, which is the
	// contract: WorkDir is expressed against the executable's directory.
	if want := filepath.Join("/opt/plugins/assets", "assets"); wd != want {
		t.Errorf("work_dir = %q, want %q", wd, want)
	}
}

func TestWalkerNestedErrorsPropagate(t *testing.T) {
	if runtime.GOOS == "windows" {
		// chmod 000 does not deny ReadDir on Windows; the unreadable-directory
		// semantics this pins are POSIX ones.
		t.Skip("posix permissions")
	}
	// An unreadable nested directory must be reported on the root walker;
	// walker copies must not fork the Errors slice into a dead branch.
	root := t.TempDir()
	nested := filepath.Join(root, "a", "locked")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "good.py"), []byte("# pepper:name = good\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Unreadable permissions on the nested dir keep ReadDir failing.
	if err := os.Chmod(nested, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(nested, 0o755) })

	w := &Walker{}
	_, err := w.Walk(root)
	if err != nil {
		t.Fatalf("Walk: %v", err)
	}
	if len(w.Errors) == 0 {
		t.Error("nested unreadable directory must be reported in Walker.Errors")
	}
}
