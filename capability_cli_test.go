package pepper

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/agberohq/pepper/internal/registry"
	"github.com/agberohq/pepper/runtime/cli"
)

var exeExt = ""

func init() {
	if runtime.GOOS == "windows" {
		exeExt = ".exe"
	}
}

// TestCoordConstructorsCompile pins the public shape of the cluster coord
// constructors. They are thin wrappers over internal/coord, which external users
// cannot import directly.
//
// The pinning happens through parameter types: passing the function to a helper
// only compiles if the signature still matches.
func pinCoordCtor(f func(string) (Coord, error)) { _ = f }
func pinMulaClusterCtor(f func(string, int, int, []string) (Coord, error)) {
	_ = f
}

func TestCoordConstructorsCompile(t *testing.T) {
	pinCoordCtor(Redis)
	pinCoordCtor(NATS)
	pinCoordCtor(Mula)
	pinMulaClusterCtor(MulaCluster)
}

// TestAttachSurfacesSkippedPaths checks that a directory with one broken plugin
// still registers the rest and reports what it skipped.
func TestAttachSurfacesSkippedPaths(t *testing.T) {
	dir := t.TempDir()

	good := filepath.Join(dir, "good.py")
	if err := os.WriteFile(good, []byte("# pepper:name ok.echo\n"), 0o644); err != nil {
		t.Fatalf("write good: %v", err)
	}
	// A Rust file with no capability! macro cannot declare an identity, so the
	// walker records it as a problem instead of registering a nameless spec.
	bad := filepath.Join(dir, "bad.rs")
	if err := os.WriteFile(bad, []byte("fn main() {}\n"), 0o644); err != nil {
		t.Fatalf("write bad: %v", err)
	}

	pp, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	err = pp.Register(Attach(dir))
	var derr *DiscoverError
	if !errors.As(err, &derr) {
		t.Fatalf("Register error = %v (%T), want *DiscoverError", err, err)
	}
	if len(derr.Skipped) == 0 {
		t.Fatal("DiscoverError carries no skipped paths")
	}
	if !strings.Contains(err.Error(), "skipped") {
		t.Errorf("message does not explain itself: %q", err.Error())
	}

	// The good capability still landed: surfacing a problem must not undo work.
	all := pp.reg.All()
	if len(all) != 1 {
		t.Fatalf("registered %d capabilities, want 1 (the good script)", len(all))
	}
	if !strings.HasSuffix(all[0].Source, "good.py") {
		t.Errorf("registered %q, want the good.py capability", all[0].Source)
	}
}

// TestCompiledPluginThroughCLIWorker builds a real plugin, discovers it with
// Attach().Probe(), registers it as a CLI capability and calls it.
//
// The plugin is compiled at test time so the whole path is exercised: probe
// protocol, spec, CLI worker, JSON in and out. Skipped without a Go toolchain.
func TestCompiledPluginThroughCLIWorker(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain not available")
	}

	dir := t.TempDir()
	src := filepath.Join(dir, "plugin.go")
	bin := filepath.Join(dir, "echo-plugin"+exeExt)

	// --describe prints the capability list; --invoke runs one call over JSON
	// stdin/stdout. The invocation it declares points at its own binary.
	plugin := `package main

import (
	"encoding/json"
	"os"
	"strings"
)

// describe answers the probe protocol; any other invocation is a call.
func main() {
	args := os.Args[1:]
	for _, a := range args {
		if a == "--pepper" || a == "-pepper" || a == "pepper" {
			json.NewEncoder(os.Stdout).Encode(map[string]any{
				"protocol": 1,
				"name":     "text.echo",
				"version":  "1.2.3",
				"capabilities": []map[string]any{{
					"name":        "text.echo",
					"description": "echoes text back",
				}},
				"invocation": map[string]any{
					// ToSlash keeps the generated Go source valid on Windows:
					// "C:\Users" inside a quoted string reads as \U hex escapes.
					"command": "` + filepath.ToSlash(bin) + `",
					"args":    []string{"--invoke", "{cap}"},
					"mode":    "json-stdin",
				},
			})
			return
		}
	}

	capName := ""
	for i, a := range args {
		if a == "--invoke" && i+1 < len(args) {
			capName = args[i+1]
		}
	}

	var in map[string]any
	_ = json.NewDecoder(os.Stdin).Decode(&in)
	text, _ := in["text"].(string)
	json.NewEncoder(os.Stdout).Encode(map[string]any{
		"cap":  capName,
		"text": strings.ToUpper(text),
	})
}
`
	if err := os.WriteFile(src, []byte(plugin), 0o644); err != nil {
		t.Fatalf("write plugin source: %v", err)
	}
	if out, err := exec.Command(goBin, "build", "-o", bin, src).CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v\n%s", err, out)
	}

	pp, err := New(WithShutdownTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	if err := pp.Register(Attach(bin).Probe().Timeout(20 * time.Second)); err != nil {
		t.Fatalf("Register(Attach(%q).Probe()): %v", bin, err)
	}

	spec := pp.reg.Get("text.echo")
	if spec == nil {
		t.Fatal("text.echo was not registered by discovery")
	}
	if spec.Version != "1.2.3" {
		t.Errorf("version = %q, want 1.2.3 from --describe", spec.Version)
	}
	if spec.Runtime != registry.RuntimeCLI {
		t.Errorf("runtime = %q, want %q", spec.Runtime, registry.RuntimeCLI)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := pp.Do(ctx, "text.echo", In{"text": "hello"})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	var got map[string]any
	if err := res.Into(&got); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if got["text"] != "HELLO" {
		t.Errorf("result text = %v, want HELLO", got["text"])
	}
}

// so the stdin/stdout contract documented on pepper.CLI actually takes effect.
func TestCLICapStdinStdout(t *testing.T) {
	specs, err := CLI("video.probe", "ffprobe", "-v", "quiet").
		Args("-print_format", "json", "-").
		Stdin(JSONStdin).
		Stdout(JSONStdout).
		Groups("tools").
		Timeout(5 * time.Second).
		buildSpecs()
	if err != nil {
		t.Fatalf("buildSpecs: %v", err)
	}
	if len(specs) != 1 {
		t.Fatalf("buildSpecs returned %d specs, want 1", len(specs))
	}
	spec := specs[0]
	if spec.Runtime != registry.RuntimeCLI {
		t.Errorf("Runtime = %q, want %q", spec.Runtime, registry.RuntimeCLI)
	}
	if spec.Name != "video.probe" {
		t.Errorf("Name = %q, want video.probe", spec.Name)
	}
	if spec.Source != "ffprobe" {
		t.Errorf("Source = %q, want ffprobe", spec.Source)
	}
	if spec.Timeout != 5*time.Second {
		t.Errorf("Timeout = %v, want 5s", spec.Timeout)
	}
	if !reflect.DeepEqual(spec.Groups, []string{"tools"}) {
		t.Errorf("Groups = %v, want [tools]", spec.Groups)
	}

	cmd, ok := spec.CLISpec.(cli.CMDSpec)
	if !ok {
		t.Fatalf("CLISpec = %T, want cli.CMDSpec", spec.CLISpec)
	}
	if cmd.InputMode != cli.InputJSONStdin {
		t.Errorf("InputMode = %v, want InputJSONStdin", cmd.InputMode)
	}
	if cmd.OutputMode != cli.OutputJSONStdout {
		t.Errorf("OutputMode = %v, want OutputJSONStdout", cmd.OutputMode)
	}
	if want := []string{"-print_format", "json", "-"}; !reflect.DeepEqual(cmd.Args, want) {
		t.Errorf("Args = %v, want %v", cmd.Args, want)
	}
}

// TestCLICapTempFileIO verifies the {input}/{output} temp-file contract used by
// tools such as ffmpeg, including WorkDir, Pool and Env pass-throughs.
func TestCLICapTempFileIO(t *testing.T) {
	specs, err := CLI("video.thumbs", "ffmpeg", "-y", "-i", "{input}", "{output}").
		Input("frame-*.png").
		Output("thumbs-*.png").
		WorkDir("/tmp").
		Pool(2).
		Env("FFREPORT=file=/tmp/ffmpeg.log").
		buildSpecs()
	if err != nil {
		t.Fatalf("buildSpecs: %v", err)
	}

	cmd, ok := specs[0].CLISpec.(cli.CMDSpec)
	if !ok {
		t.Fatalf("CLISpec = %T, want cli.CMDSpec", specs[0].CLISpec)
	}
	if cmd.InputMode != cli.InputTempFile {
		t.Errorf("InputMode = %v, want InputTempFile", cmd.InputMode)
	}
	if cmd.OutputMode != cli.OutputTempFile {
		t.Errorf("OutputMode = %v, want OutputTempFile", cmd.OutputMode)
	}
	if cmd.InputGlob != "frame-*.png" {
		t.Errorf("InputGlob = %q, want frame-*.png", cmd.InputGlob)
	}
	if cmd.OutputGlob != "thumbs-*.png" {
		t.Errorf("OutputGlob = %q, want thumbs-*.png", cmd.OutputGlob)
	}
	if cmd.WorkDir != "/tmp" {
		t.Errorf("WorkDir = %q, want /tmp", cmd.WorkDir)
	}
	if cmd.Pool != 2 {
		t.Errorf("Pool = %d, want 2", cmd.Pool)
	}
	if want := []string{"FFREPORT=file=/tmp/ffmpeg.log"}; !reflect.DeepEqual(cmd.Env, want) {
		t.Errorf("Env = %v, want %v", cmd.Env, want)
	}
	// Groups default when unset.
	if !reflect.DeepEqual(specs[0].Groups, []string{"default"}) {
		t.Errorf("Groups = %v, want [default]", specs[0].Groups)
	}
}

// TestAttachDirectorySkipsInvalidDerivedName checks a file whose derived name is
// invalid is skipped and reported, not fatal for the directory.
func TestAttachDirectorySkipsInvalidDerivedName(t *testing.T) {
	dir := t.TempDir()

	good := filepath.Join(dir, "good.py")
	if err := os.WriteFile(good, []byte("# pepper:name = good.echo\n"), 0o644); err != nil {
		t.Fatalf("write good: %v", err)
	}
	// é sanitizes to '-', producing a name whose segment ends in a hyphen.
	bad := filepath.Join(dir, "café.py")
	if err := os.WriteFile(bad, []byte("def run(inputs):\n    pass\n"), 0o644); err != nil {
		t.Fatalf("write bad: %v", err)
	}

	pp, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	err = pp.Register(Attach(dir))
	var derr *DiscoverError
	if !errors.As(err, &derr) {
		t.Fatalf("Register error = %v (%T), want *DiscoverError", err, derr)
	}
	if len(derr.Skipped) == 0 {
		t.Fatal("skipped plugins must be reported")
	}

	all := pp.reg.All()
	if len(all) != 1 {
		t.Fatalf("registered %d capabilities, want 1 (good.echo)", len(all))
	}
	if all[0].Name != "good.echo" {
		t.Errorf("registered %q, want good.echo", all[0].Name)
	}
}
