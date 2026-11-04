package discovery

import (
	"bufio"
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// HeaderParser reads pepper: metadata from script source files.
// This is the Go-side parser that conforms to the same format as the
// Python, Julia, Node, and Rust worker parsers.
type HeaderParser struct{}

// Parse reads pepper: headers from a script file and returns the parsed metadata.
func (p *HeaderParser) Parse(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("pepper/discovery: open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	return p.parseReaderGeneric(bufio.NewReader(f), path)
}

// ParseString parses pepper: headers from a string.
func (p *HeaderParser) ParseString(content string) (map[string]string, error) {
	return p.parseReaderGeneric(bufio.NewReader(strings.NewReader(content)), "<string>")
}

func (p *HeaderParser) parseReaderGeneric(r *bufio.Reader, name string) (map[string]string, error) {
	headers := make(map[string]string)
	lineNum := 0
	inHeader := true

	for inHeader {
		line, readErr := r.ReadString('\n')

		// Process what was read *before* acting on the error. The last line of a
		// header block is often the last line of the file and arrives together
		// with io.EOF; breaking first would silently drop the final header — in
		// practice usually pepper:name.
		if line != "" {
			lineNum++
			line = strings.TrimRight(line, "\r\n")

			switch {
			case lineNum == 1 && strings.HasPrefix(line, config.Shebang):
				// shebang — skip
			case strings.TrimSpace(line) == "":
				// blank — skip
			case strings.HasPrefix(line, config.CommentHash):
				if key, value, ok := p.parseHashComment(line); ok {
					headers[key] = value // last key wins, matching cap.py/cap.jl
				}
			case strings.HasPrefix(line, config.CommentSlash):
				if key, value, ok := p.parseSlashComment(line); ok {
					headers[key] = value // last key wins, matching cap.js/main.rs
				}
			default:
				// first code line — the header block is over
				inHeader = false
			}
		}

		if readErr != nil {
			break
		}
	}

	return headers, nil
}

func (p *HeaderParser) parseHashComment(line string) (string, string, bool) {
	// # pepper:key = value
	rest := strings.TrimPrefix(line, config.CommentHash)
	rest = strings.TrimSpace(rest)

	if !strings.HasPrefix(rest, config.PepperPrefix) {
		// Plain comment, not a pepper header — don't stop, just skip
		return "", "", false
	}

	rest = strings.TrimPrefix(rest, config.PepperPrefix)
	rest = strings.TrimSpace(rest)

	idx := strings.Index(rest, "=")
	if idx < 0 {
		return "", "", false
	}

	// Values are returned verbatim: cap.py and cap.jl keep surrounding quotes,
	// so stripping them here would make the Go parser disagree with the
	// runtimes on the very same file.
	return strings.TrimSpace(rest[:idx]), strings.TrimSpace(rest[idx+1:]), true
}

func (p *HeaderParser) parseSlashComment(line string) (string, string, bool) {
	// // pepper:key = value
	// Skip Rust doc comments: //!
	if strings.HasPrefix(line, config.CommentRustDoc) {
		return "", "", false
	}

	rest := strings.TrimPrefix(line, config.CommentSlash)
	rest = strings.TrimSpace(rest)

	if !strings.HasPrefix(rest, config.PepperPrefix) {
		return "", "", false
	}

	rest = strings.TrimPrefix(rest, config.PepperPrefix)
	rest = strings.TrimSpace(rest)

	idx := strings.Index(rest, "=")
	if idx < 0 {
		return "", "", false
	}

	// Verbatim values, for the same reason as parseHashComment: cap.js and the
	// Rust runtime do not unquote either.
	return strings.TrimSpace(rest[:idx]), strings.TrimSpace(rest[idx+1:]), true
}

// ParsePluginInfo converts parsed headers to a PluginInfo for a script file.
//
// Only the documented header keys are read. Unknown keys
// are ignored, exactly as the worker parsers ignore them — discovery must not
// invent header keys that no runtime understands.
func ParsePluginInfo(path string, headers map[string]string) *PluginInfo {
	// Name: header wins, otherwise derived from the path (SPEC §4.4).
	name := strings.TrimSpace(headers[config.HeaderName])
	if name == "" {
		name = DeriveName(path)
	}

	// Version: SPEC §4.2 default.
	version := strings.TrimSpace(headers[config.HeaderVersion])
	if version == "" {
		version = config.DefaultScriptVersion
	}

	description := strings.TrimSpace(headers[config.HeaderDescription])

	cap := PluginCapability{
		Name:          name,
		Description:   description,
		Groups:        parseGroups(headers[config.HeaderGroups]),
		Deps:          parseGroups(headers[config.HeaderDeps]),
		Timeout:       parseDuration(headers[config.HeaderTimeout]),
		MaxConcurrent: parseInt(headers[config.HeaderMaxConcurrent], 0),
		Invocation:    Invocation{Mode: InvocationScript},
	}

	return &PluginInfo{
		Kind:         KindScript,
		Name:         name,
		Version:      version,
		Description:  description,
		Source:       path,
		Capabilities: []PluginCapability{cap},
	}
}

func parseGroups(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	groups := make([]string, 0, len(parts))
	for _, g := range parts {
		g = strings.TrimSpace(g)
		if g != "" {
			groups = append(groups, g)
		}
	}
	return groups
}

func parseDuration(s string) time.Duration {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		// Try parsing as seconds
		if secs, err := strconv.ParseFloat(s, 64); err == nil && secs >= 0 {
			return time.Duration(secs * float64(time.Second))
		}
		return 0
	}
	if d < 0 {
		// A negative timeout is a malformed value, not a request to run
		// without timeout: fall back to the Pepper default, same as unreadable.
		return 0
	}
	return d
}

func parseInt(s string, defaultVal int) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return defaultVal
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return defaultVal
	}
	return n
}

// Rust capabilities declare identity in the capability! macro, not in headers.
// The Rust worker serves cap_load only for names the macro declares
// (runtime/rust/src/worker.rs), so a header-derived name fails on every call.
// Discovery therefore reads the macro textually.
var (
	rustMacroName    = regexp.MustCompile(`(?m)\bname\s*:\s*"([^"]+)"`)
	rustMacroVersion = regexp.MustCompile(`(?m)\bversion\s*:\s*"([^"]+)"`)
	rustMacroDesc    = regexp.MustCompile(`(?m)\bdescription\s*:\s*"([^"]+)"`)
	rustMacroGroups  = regexp.MustCompile(`(?m)\bgroups\s*:\s*\[([^\]]*)\]`)
	rustMacroMaxConc = regexp.MustCompile(`(?m)\bmax_concurrent\s*:\s*(\d+)`)
)

// ParseRustPluginInfo builds PluginInfo for a .rs file from its capability! macro.
// A pepper:name header is ignored on purpose: the macro is the only identity the
// Rust runtime will serve.
func ParseRustPluginInfo(path string) (*PluginInfo, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("pepper/discovery: read %s: %w", path, err)
	}
	text := string(src)

	if !strings.Contains(text, "capability!") {
		return nil, fmt.Errorf("pepper/discovery: %s: no capability! macro — Rust capabilities "+
			"declare identity in the macro, not in pepper: headers", path)
	}

	name := firstSubmatch(rustMacroName, text)
	if name == "" {
		return nil, fmt.Errorf("pepper/discovery: %s: capability! macro has no name field", path)
	}

	version := firstSubmatch(rustMacroVersion, text)
	if version == "" {
		version = config.DefaultScriptVersion
	}

	cap := PluginCapability{
		Name:          name,
		Version:       version,
		Description:   firstSubmatch(rustMacroDesc, text),
		Groups:        parseRustGroups(firstSubmatch(rustMacroGroups, text)),
		MaxConcurrent: parseInt(firstSubmatch(rustMacroMaxConc, text), 0),
		Invocation:    Invocation{Mode: InvocationScript},
	}

	return &PluginInfo{
		Kind:         KindScript,
		Name:         name,
		Version:      version,
		Description:  cap.Description,
		Source:       path,
		Capabilities: []PluginCapability{cap},
	}, nil
}

func firstSubmatch(re *regexp.Regexp, s string) string {
	m := re.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	return strings.TrimSpace(m[1])
}

func parseRustGroups(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	var groups []string
	for _, g := range strings.Split(s, ",") {
		// Trim the space before the quotes: ` "fast"` must lose both.
		g = strings.Trim(strings.TrimSpace(g), `"'`)
		if g != "" {
			groups = append(groups, g)
		}
	}
	return groups
}
