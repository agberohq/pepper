// Package discovery provides the common plugin information model shared by
// all three discovery paths: source scripts, compiled executables, and HTTP/MCP services.
//
// Every discovery path produces PluginInfo values, which are then validated
// and compiled into registry.Spec values for registration.
package discovery

import (
	"fmt"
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
type PluginInfo struct {
	// Kind identifies the discovery path.
	Kind PluginKind

	// Identity
	Name        string // plugin-level name (e.g. "audio" for a multi-cap plugin)
	Version     string
	Description string

	// Source location
	Source string // file path, executable path, or MCP server URL

	// Protocol is the describe-protocol version reported by an executable.
	// Zero for scripts and MCP services, which have no describe wire protocol.
	Protocol int

	// DescribeFlag records which candidate flag produced this description
	// (executables only). Kept for logs and inspection output.
	DescribeFlag string

	// Capabilities declared by this plugin
	Capabilities []PluginCapability
}

// PluginCapability describes one capability within a plugin.
// A single plugin (file or binary) may declare multiple capabilities.
type PluginCapability struct {
	// Name is the capability name (e.g. "audio.denoise").
	// If empty, derived from the plugin name and source.
	Name string

	// Version is the capability version. Empty means "inherit the plugin version".
	Version string

	// Description is a human-readable description of what this capability does.
	Description string

	// Groups are routing tags for this capability.
	Groups []string

	// Timeout is the maximum execution time for this capability.
	Timeout time.Duration

	// MaxConcurrent limits parallel invocations. 0 means unlimited.
	MaxConcurrent int

	// InputSchema is the JSON Schema for the capability's input.
	InputSchema map[string]any

	// OutputSchema is the JSON Schema for the capability's output.
	OutputSchema map[string]any

	// Invocation describes how to run this capability.
	Invocation Invocation
}

// Invocation describes how to execute a capability.
// For scripts, this is filled by the script runtime conventions.
// For executables, this comes from the describe-flag protocol.
// For MCP, this comes from the tools/list response.
type Invocation struct {
	// Mode is the execution mode.
	Mode InvocationMode

	// Command is the executable to run (for KindExecutable).
	Command string

	// Args are the command-line arguments with placeholders.
	// Placeholders: {input}, {output}, {cap}, {field_name}
	Args []string

	// InputMode controls how input is passed (for CLI).
	InputMode string // "tempfile", "json_stdin", "msgpack_stdin"

	// OutputMode controls how output is read (for CLI).
	OutputMode string // "tempfile", "json_stdout", "msgpack_stdout"

	// InputGlob is the temp file pattern for input (for CLI).
	InputGlob string

	// OutputGlob is the temp file pattern for output (for CLI).
	OutputGlob string

	// WorkDir is the working directory. Relative paths resolve against the executable's directory.
	WorkDir string

	// Env are additional environment variables.
	Env []string

	// URL is the HTTP endpoint (for KindMCP).
	URL string

	// Method is the HTTP method (for KindMCP).
	Method string

	// Path is the HTTP path relative to the base URL (for KindMCP).
	Path string

	// Headers are additional HTTP headers (for KindMCP).
	Headers map[string]string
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
	if name == "pepper:inline" {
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
