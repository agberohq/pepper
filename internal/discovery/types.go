// Package discovery provides the common plugin information model shared by
// all three discovery paths: source scripts, compiled executables, and HTTP/MCP services.
//
// Every discovery path produces PluginInfo values, which are then validated
// and compiled into registry.Spec values for registration.
package discovery

import (
	"encoding/json"
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// PluginKind identifies how a plugin was discovered.
type PluginKind int

const (
	KindScript     PluginKind = iota // Source script with pepper: headers
	KindExecutable                   // Compiled binary with describe-flag protocol
	KindMCP                          // HTTP/MCP service with tools/list
)

// PluginInfo is the self-description returned by a discovered plugin.
// All three discovery paths produce this type before compilation to registry.Spec.
//
// The json tags are the describe-protocol wire form. Fields
// marked json:"-" are filled by Pepper after decoding. Every wire field needs an
// explicit tag: snake_case keys do not match Go field names by fallback.
type PluginInfo struct {
	// Kind identifies the discovery path.
	Kind PluginKind `json:"-"`

	// Identity
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`

	// Source location
	Source string `json:"-"` // file path, executable path, or MCP server URL

	// Protocol is the describe-protocol version reported by an executable.
	// Zero for scripts and MCP services, which have no describe wire protocol.
	// Set from the envelope, never from this struct's own decode.
	Protocol int `json:"-"`

	// DescribeFlag records which candidate flag produced this description
	// (executables only). Kept for logs and inspection output.
	DescribeFlag string `json:"-"`

	// Capabilities declared by this plugin
	Capabilities []PluginCapability `json:"capabilities"`
}

// PluginCapability describes one capability within a plugin.
// A single plugin (file or binary) may declare multiple capabilities.
type PluginCapability struct {
	// Name is the capability name (e.g. "audio.denoise").
	// If empty, derived from the plugin name and source.
	Name string `json:"name"`

	// Version is the capability version. Empty means "inherit the plugin version".
	Version string `json:"version"`

	// Description is a human-readable description of what this capability does.
	Description string `json:"description"`

	// Groups are routing tags for this capability.
	Groups []string `json:"groups"`

	// Deps are declared runtime dependencies. They surface through
	// registry.Spec.Deps and cap_load; Pepper never installs them.
	Deps []string `json:"deps"`

	// Timeout is the maximum execution time for this capability. Accepts a
	// Go duration string ("30s", "500ms") or a bare number of seconds.
	Timeout time.Duration

	// MaxConcurrent limits parallel invocations. 0 means unlimited.
	MaxConcurrent int `json:"max_concurrent"`

	// InputSchema is the JSON Schema for the capability's input.
	InputSchema map[string]any `json:"input_schema"`

	// OutputSchema is the JSON Schema for the capability's output.
	OutputSchema map[string]any `json:"output_schema"`

	// Invocation describes how to run this capability.
	Invocation Invocation `json:"invocation"`
}

// UnmarshalJSON decodes a capability from the describe protocol. "timeout" may
// be a duration string or a number of seconds, so it needs its own decoding.
// Unknown fields are ignored (SPEC §5.4); known but invalid ones are errors.
func (c *PluginCapability) UnmarshalJSON(data []byte) error {
	var wire struct {
		Name          string          `json:"name"`
		Version       string          `json:"version"`
		Description   string          `json:"description"`
		Groups        []string        `json:"groups"`
		Deps          []string        `json:"deps"`
		Timeout       json.RawMessage `json:"timeout"`
		MaxConcurrent int             `json:"max_concurrent"`
		InputSchema   map[string]any  `json:"input_schema"`
		OutputSchema  map[string]any  `json:"output_schema"`
		Invocation    Invocation      `json:"invocation"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}

	timeout, err := parseWireDuration(wire.Timeout)
	if err != nil {
		return err
	}

	*c = PluginCapability{
		Name:          wire.Name,
		Version:       wire.Version,
		Description:   wire.Description,
		Groups:        wire.Groups,
		Deps:          wire.Deps,
		Timeout:       timeout,
		MaxConcurrent: wire.MaxConcurrent,
		InputSchema:   wire.InputSchema,
		OutputSchema:  wire.OutputSchema,
		Invocation:    wire.Invocation,
	}
	return nil
}

// parseWireDuration accepts a duration string ("30s", "500ms") or a bare
// number of seconds. null and absent mean "unset".
func parseWireDuration(raw json.RawMessage) (time.Duration, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		d, err := time.ParseDuration(strings.TrimSpace(s))
		if err != nil {
			return 0, fmt.Errorf("invalid timeout %q: not a duration (e.g. \"30s\")", s)
		}
		if d < 0 {
			return 0, fmt.Errorf("timeout %q must not be negative", s)
		}
		return d, nil
	}
	var seconds float64
	if err := json.Unmarshal(raw, &seconds); err == nil {
		if seconds < 0 {
			return 0, fmt.Errorf("timeout %v seconds must not be negative", seconds)
		}
		return time.Duration(seconds * float64(time.Second)), nil
	}
	return 0, fmt.Errorf("timeout must be a duration string (e.g. \"30s\") or seconds")
}

// Invocation describes how to execute a capability.
// For scripts, this is filled by the script runtime conventions.
// For executables, this comes from the describe-flag protocol.
// For MCP, this comes from the tools/list response.
type Invocation struct {
	// Mode is the execution mode.
	Mode InvocationMode `json:"-"`

	// Command is the executable to run (for KindExecutable).
	// Compiled (defaults applied), never decoded from the wire.
	Command string `json:"-"`

	// Args are the command-line arguments with placeholders.
	// Placeholders: {input}, {output}, {cap}, {field_name}
	Args []string `json:"args"`

	// InputMode controls how input is passed (for CLI).
	// Wire spellings: "json-stdin" (default), "temp-file".
	InputMode string `json:"input"` // "tempfile", "json_stdin", "msgpack_stdin"

	// OutputMode controls how output is read (for CLI).
	// Wire spellings: "json-stdout" (default), "temp-file".
	OutputMode string `json:"output"` // "tempfile", "json_stdout", "msgpack_stdout"

	// InputGlob is the temp file pattern for input (for CLI).
	InputGlob string `json:"input_glob"`

	// OutputGlob is the temp file pattern for output (for CLI).
	OutputGlob string `json:"output_glob"`

	// WorkDir is the working directory. Relative paths resolve against the executable's directory.
	WorkDir string `json:"work_dir"`

	// Env are additional environment variables (NAME=VALUE entries).
	Env []string `json:"env"`

	// URL is the HTTP endpoint (for KindMCP). Reserved for the MCP phase —
	// the current build never calls tools/list.
	URL string `json:"-"`

	// Method is the HTTP method (for KindMCP).
	Method string `json:"-"`

	// Path is the HTTP path relative to the base URL (for KindMCP).
	Path string `json:"-"`

	// Headers are additional HTTP headers (for KindMCP).
	Headers map[string]string `json:"-"`
}

// InvocationMode identifies how a capability is executed.
type InvocationMode int

const (
	InvocationScript InvocationMode = iota // Script runtime (Python, Julia, Node, Rust)
	InvocationCLI                          // CLI subprocess
	InvocationHTTP                         // HTTP request
)

// NameRegex validates capability names.
// Names must be lowercase alphanumeric with dots, hyphens and underscores,
// starting and ending each segment with an alphanumeric character.
// Underscores are permitted in the middle of a segment because MCP tool names
// commonly use them (e.g. "get_weather"), and discovery must not reject tools
// it has just listed.
// Examples: "text.summarize", "audio.denoise-v2", "search", "mcp.get_weather"
var NameRegex = regexp.MustCompile(`^[a-z0-9]([a-z0-9_\-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9_\-]*[a-z0-9])?)*$`)

// ValidateName checks whether a capability name is valid.
func ValidateName(name string) error {
	if name == "" {
		return fmt.Errorf("pepper/discovery: capability name must not be empty")
	}
	if name == config.ReservedInlineName {
		return fmt.Errorf("pepper/discovery: capability name %q is reserved", name)
	}
	if !NameRegex.MatchString(name) {
		return fmt.Errorf("pepper/discovery: capability name %q is invalid: "+
			"must be lowercase alphanumeric with dots and hyphens, "+
			"e.g. \"text.summarize\"", name)
	}
	return nil
}

// DeriveName generates a capability name from a file path.
// e.g., "./plugins/audio/convert.py" → "audio.convert"
func DeriveName(path string) string {
	// Use only the last two path components for the name
	base := filepath.Base(path)
	dir := filepath.Base(filepath.Dir(path))

	// Drop extension
	for i := len(base) - 1; i >= 0; i-- {
		if base[i] == '.' {
			base = base[:i]
			break
		}
	}

	// Sanitize: replace non-alphanumeric chars with hyphens
	sanitize := func(s string) string {
		var result strings.Builder
		for _, r := range s {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' {
				result.WriteRune(r)
			} else if r != '.' {
				result.WriteRune('-')
			}
		}
		return strings.ToLower(result.String())
	}

	base = sanitize(base)
	if dir != "." && dir != "/" && dir != "" {
		dir = sanitize(dir)
		// Drop leading "plugins" or "caps"
		if dir == "plugins" || dir == "caps" {
			return base
		}
		return dir + "." + base
	}
	return base
}
