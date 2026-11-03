// Package cli implements the Pepper CLI tool runtime.
//
// Any executable — ffmpeg, ImageMagick, pandoc, node, php, terraform —
// becomes a Pepper capability. The CLI runtime spawns the process,
// pipes the payload via stdin or temp file, and reads the result from stdout.
//
// Usage:
//
//	pp.Prepare("audio.convert",
//	    pepper.CMD("ffmpeg").
//	        Args("-i", "{input}", "-ar", "16000", "{output}").
//	        Input(pepper.TempFile("audio-*.wav")).
//	        Output(pepper.TempFile("clean-*.wav")).
//	        Groups("cpu"),
//	)
package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/agberohq/pepper/internal/blob"
	"github.com/oklog/ulid/v2"
)

// InputMode controls how the payload is passed to the process.
type InputMode int

const (
	InputTempFile     InputMode = iota // write to temp file, pass path as {input}
	InputJSONStdin                     // JSON-encode payload to stdin
	InputMsgPackStdin                  // msgpack-encode payload to stdin
)

// OutputMode controls how the result is read from the process.
type OutputMode int

const (
	OutputTempFile   OutputMode = iota // read from {output} temp file
	OutputJSONStdout                   // JSON-decode stdout
	OutputMsgPackOut                   // msgpack-decode stdout
)

// CMDSpec fully describes a CLI capability.
type CMDSpec struct {
	Command     string
	Args        []string // may contain {input}, {output}, and {field_name} placeholders
	InputMode   InputMode
	OutputMode  OutputMode
	InputGlob   string // temp file pattern e.g. "audio-*.wav"
	OutputGlob  string // temp file pattern e.g. "clean-*.wav"
	WorkDir     string
	Env         []string // additional environment variables
	Groups      []string
	Pool        int // if >0, keep N processes warm with line-framed protocol
	MaxRequests int // recycle pool worker after N requests
}

// Builder builds a CMDSpec with method chaining.
type Builder struct {
	spec CMDSpec
}

// CMD starts building a CLI capability spec.
func CMD(command string, args ...string) *Builder {
	return &Builder{spec: CMDSpec{Command: command, Args: args}}
}

func (b *Builder) Args(args ...string) *Builder {
	b.spec.Args = args
	return b
}

// Input sets the input mode to TempFile with the given glob pattern.
func (b *Builder) Input(glob string) *Builder {
	b.spec.InputMode = InputTempFile
	b.spec.InputGlob = glob
	return b
}

// Output sets the output mode to TempFile with the given glob pattern.
func (b *Builder) Output(glob string) *Builder {
	b.spec.OutputMode = OutputTempFile
	b.spec.OutputGlob = glob
	return b
}

// Stdin sets JSON stdin input mode.
func (b *Builder) Stdin(mode InputMode) *Builder {
	b.spec.InputMode = mode
	return b
}

// Stdout sets JSON stdout output mode.
func (b *Builder) Stdout(mode OutputMode) *Builder {
	b.spec.OutputMode = mode
	return b
}

func (b *Builder) WorkDir(dir string) *Builder {
	b.spec.WorkDir = dir
	return b
}

func (b *Builder) Groups(groups ...string) *Builder {
	b.spec.Groups = groups
	return b
}

func (b *Builder) Pool(n int) *Builder {
	b.spec.Pool = n
	return b
}

func (b *Builder) Env(kv ...string) *Builder {
	b.spec.Env = append(b.spec.Env, kv...)
	return b
}

// Build returns the final CMDSpec.
func (b *Builder) Build() CMDSpec { return b.spec }

// Runner

// Runner executes CLI capabilities.
type Runner struct {
	spec    CMDSpec
	tmpDir  string
	blobs   *blob.Manager
	blobTTL time.Duration
	capName string // capability name for PEPPER_CAP_NAME and {cap}
	execDir string // directory of the executable for relative WorkDir resolution
	codec   Codec  // codec for msgpack stdin/stdout
}

// Codec is a marshal/unmarshal pair for msgpack serialization.
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// RunnerOption configures a Runner.
type RunnerOption func(*Runner)

// WithCapName sets the capability name for PEPPER_CAP_NAME and {cap} placeholder.
func WithCapName(name string) RunnerOption {
	return func(r *Runner) { r.capName = name }
}

// WithExecDir sets the executable directory for relative WorkDir resolution.
func WithExecDir(dir string) RunnerOption {
	return func(r *Runner) { r.execDir = dir }
}

// WithCodec sets the codec for msgpack serialization.
func WithCodec(c Codec) RunnerOption {
	return func(r *Runner) { r.codec = c }
}

// NewRunner creates a Runner for the given spec.
// blobMgr may be nil — if set, OutputTempFile results are registered as
// zero-copy BlobRefs instead of being read fully into memory.
func NewRunner(spec CMDSpec, tmpDir string, blobMgr *blob.Manager, blobTTL time.Duration, opts ...RunnerOption) *Runner {
	r := &Runner{spec: spec, tmpDir: tmpDir, blobs: blobMgr, blobTTL: blobTTL}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Run executes the CLI tool with the given inputs and returns the result.
func (r *Runner) Run(ctx context.Context, in map[string]any) (map[string]any, error) {
	var inputPath, outputPath string
	var cleanup []func()

	// Prepare input
	switch r.spec.InputMode {
	case InputTempFile:
		path, borrowed, err := r.writeTempFile(in)
		if err != nil {
			return nil, fmt.Errorf("cli.Run: write input: %w", err)
		}
		inputPath = path
		if !borrowed {
			// A blob backing file may outlive this invocation (other callers
			// read the same blob), so only file paths the runner created are
			// deleted here.
			cleanup = append(cleanup, func() { _ = os.Remove(path) })
		}
	}

	// Prepare output path
	if r.spec.OutputMode == OutputTempFile {
		glob := r.spec.OutputGlob
		if glob == "" {
			glob = "output-*.bin"
		}
		outputPath = r.tmpFilePath(glob)
		cleanup = append(cleanup, func() { _ = os.Remove(outputPath) })
	}

	defer func() {
		for _, fn := range cleanup {
			fn()
		}
	}()

	// Build command with substituted args
	args := r.substituteArgs(in, inputPath, outputPath)
	cmd := exec.CommandContext(ctx, r.spec.Command, args...) //nolint:gosec

	// Resolve WorkDir: relative paths are resolved against the executable's directory
	if r.spec.WorkDir != "" && r.execDir != "" {
		if !filepath.IsAbs(r.spec.WorkDir) {
			cmd.Dir = filepath.Join(r.execDir, r.spec.WorkDir)
		} else {
			cmd.Dir = r.spec.WorkDir
		}
	} else {
		cmd.Dir = r.spec.WorkDir
	}

	// Set environment variables including PEPPER_CAP_NAME
	env := append(os.Environ(), r.spec.Env...)
	if r.capName != "" {
		env = append(env, "PEPPER_CAP_NAME="+r.capName)
	}
	cmd.Env = env

	// Set up stdin for stdin-mode inputs
	switch r.spec.InputMode {
	case InputJSONStdin:
		data, err := json.Marshal(in)
		if err != nil {
			return nil, fmt.Errorf("cli.Run: marshal stdin: %w", err)
		}
		cmd.Stdin = bytes.NewReader(data)
	case InputMsgPackStdin:
		// MsgPack without a codec would send JSON that the tool cannot parse;
		// fail loudly instead.
		if r.codec == nil {
			return nil, fmt.Errorf(
				"cli.Run: input mode msgpack requires a codec; construct the runner with WithCodec()")
		}
		data, err := r.codec.Marshal(in)
		if err != nil {
			return nil, fmt.Errorf("cli.Run: msgpack marshal stdin: %w", err)
		}
		cmd.Stdin = bytes.NewReader(data)
	}

	// Execute
	// Output is capped so a runaway tool cannot grow host RSS until OOM. The
	// prober (discovery) uses the same pattern for the same reason.
	var stdout = newCappedBuffer(maxStdoutBytes)
	var stderr = newCappedBuffer(maxStderrBytes)
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	// A grandchild holding the pipes would otherwise block Wait long after the
	// context kill.
	cmd.WaitDelay = cliWaitDelay

	if err := cmd.Run(); err != nil {
		capDesc := r.spec.Command
		if r.capName != "" {
			capDesc = fmt.Sprintf("cap %q (%s)", r.capName, r.spec.Command)
		}
		if stderr.over {
			return nil, fmt.Errorf("cli.Run: %s: stderr exceeded %d bytes; %w",
				capDesc, maxStderrBytes, err)
		}
		return nil, fmt.Errorf("cli.Run: %s: %w (stderr: %s)",
			capDesc, err, truncate(stderr.String(), 256))
	}

	// Parse output
	return r.parseOutput(stdout.Bytes(), outputPath, in)
}

// Helpers

func (r *Runner) writeTempFile(in map[string]any) (string, bool, error) {
	// A blob reference points at a file the blob manager owns; the process gets
	// the path directly and nobody may delete it after the run (the blob may
	// still be shared by later pipeline stages or callers).
	if path, ok := blobInputFile(in); ok {
		return path, true, nil
	}

	glob := r.spec.InputGlob
	if glob == "" {
		glob = "input-*.bin"
	}
	path := r.tmpFilePath(glob)

	// Look for a raw bytes field in the input.
	var data []byte
	if first, ok := firstBytesField(in); ok {
		data = first
	}
	if data == nil {
		// Serialise entire input as JSON
		var err error
		data, err = json.Marshal(in)
		if err != nil {
			return "", false, err
		}
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		return "", false, err
	}
	return path, false, nil
}

// blobInputFile returns the backing path of the first Pepper blob reference in
// the input, in sorted key order so repeated runs of the same input always pick
// the same field.
//
// The _pepper_blob marker is required: a payload field that merely looks like
// {"path": "/etc/passwd"} must not become a readable path for the subprocess.
// Mirrors adapter.IsBlobRef.
func blobInputFile(in map[string]any) (string, bool) {
	for _, k := range sortedKeys(in) {
		m, ok := in[k].(map[string]any)
		if !ok {
			continue
		}
		if isBlob, _ := m["_pepper_blob"].(bool); !isBlob {
			continue
		}
		if p, ok := m["path"].(string); ok && p != "" {
			return p, true
		}
	}
	return "", false
}

// firstBytesField returns the first raw []byte field of the input, in sorted
// key order. Several []byte fields is a malformed ask for a single-file input
// mode; picking deterministically beats letting map iteration order decide.
func firstBytesField(in map[string]any) ([]byte, bool) {
	for _, k := range sortedKeys(in) {
		if b, ok := in[k].([]byte); ok {
			return b, true
		}
	}
	return nil, false
}

func sortedKeys(in map[string]any) []string {
	keys := make([]string, 0, len(in))
	for k := range in {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Output caps for subprocess I/O. Generous for real workloads, but a runaway
// or looping tool now fails the call instead of growing host RSS until OOM.
const (
	maxStdoutBytes = 64 << 20 // 64 MiB
	maxStderrBytes = 1 << 20  // 1 MiB
	cliWaitDelay   = 250 * time.Millisecond
)

// cappedBuffer is a bytes.Buffer that fails the write once the cap is hit,
// so the recorded `over` flag can distinguish "exceeded the cap" from other
// output errors.
type cappedBuffer struct {
	buf   bytes.Buffer
	limit int
	over  bool
}

func newCappedBuffer(limit int) *cappedBuffer {
	return &cappedBuffer{limit: limit}
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	if c.buf.Len()+len(p) > c.limit {
		c.over = true
		return 0, fmt.Errorf("output exceeded %d bytes", c.limit)
	}
	return c.buf.Write(p)
}

func (c *cappedBuffer) Bytes() []byte { return c.buf.Bytes() }
func (c *cappedBuffer) String() string {
	return c.buf.String()
}

func (r *Runner) parseOutput(stdout []byte, outputPath string, in map[string]any) (map[string]any, error) {
	switch r.spec.OutputMode {
	case OutputTempFile:
		// Zero-copy path: register the file as a blob so the next pipeline
		// stage receives a pointer, not the entire file contents in RAM.
		if r.blobs != nil && outputPath != "" {
			ttl := r.blobTTL
			if ttl <= 0 {
				ttl = 5 * time.Minute
			}
			b, err := r.blobs.WriteFile(outputPath, ttl)
			if err != nil {
				return nil, fmt.Errorf("cli.Run: register output blob: %w", err)
			}
			ref := b.Ref()
			return map[string]any{"output": ref}, nil
		}
		// Fallback (no blob manager): read the file — only used in tests.
		data, err := os.ReadFile(outputPath)
		if err != nil {
			return nil, fmt.Errorf("cli.Run: read output file: %w", err)
		}
		return map[string]any{"data": data, "path": outputPath}, nil

	case OutputJSONStdout:
		var result map[string]any
		if err := json.Unmarshal(stdout, &result); err != nil {
			return nil, fmt.Errorf("cli.Run: parse JSON stdout: %w (output: %s)",
				err, truncate(string(stdout), 256))
		}
		return result, nil

	case OutputMsgPackOut:
		// A silent raw-bytes fallback would hand callers a dict instead of
		// decoded msgpack with no signal. Fail loudly.
		if r.codec == nil {
			return nil, fmt.Errorf(
				"cli.Run: output mode msgpack requires a codec; construct the runner with WithCodec()")
		}
		var result map[string]any
		if err := r.codec.Unmarshal(stdout, &result); err != nil {
			return nil, fmt.Errorf("cli.Run: parse msgpack stdout: %w (output: %s)",
				err, truncate(string(stdout), 256))
		}
		return result, nil

	default:
		return map[string]any{"stdout": stdout}, nil
	}
}

func (r *Runner) substituteArgs(in map[string]any, inputPath, outputPath string) []string {
	// Substitutions read the templated arg, not the result of the previous
	// substitution, so a value like "{b}" cannot expand again through another
	// field and make argv depend on map order.
	args := make([]string, len(r.spec.Args))
	for i, arg := range r.spec.Args {
		arg = strings.ReplaceAll(arg, "{input}", inputPath)
		arg = strings.ReplaceAll(arg, "{output}", outputPath)
		// Substitute {cap} with the capability name
		if r.capName != "" {
			arg = strings.ReplaceAll(arg, "{cap}", r.capName)
		}
		args[i] = arg
	}
	for i, arg := range args {
		rendered := arg
		for k, v := range in {
			placeholder := "{" + k + "}"
			if strings.Contains(arg, placeholder) {
				rendered = strings.ReplaceAll(rendered, placeholder, fmt.Sprintf("%v", v))
			}
		}
		args[i] = rendered
	}
	return args
}

func (r *Runner) tmpFilePath(glob string) string {
	dir := r.tmpDir
	if dir == "" {
		dir = os.TempDir()
	}
	// Replace * with a ULID for uniqueness
	name := strings.ReplaceAll(glob, "*", ulid.Make().String())
	return filepath.Join(dir, name)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// TempFile is a convenience constant for Input/Output modes.
const (
	JSONStdin    = InputJSONStdin
	JSONStdout   = OutputJSONStdout
	MsgPackStdin = InputMsgPackStdin
)
