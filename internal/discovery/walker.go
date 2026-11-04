package discovery

import (
	"errors"
	"fmt"
	"github.com/agberohq/pepper/internal/config"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Walker traverses directories to discover plugins.
type Walker struct {
	// Flat limits traversal to the top-level directory.
	Flat bool

	// MaxDepth limits recursion depth. 0 means unlimited; 1 means the top-level
	// directory only; 2 descends one level, and so on. Negative values behave
	// exactly like 0 (unlimited) — they are accepted so a misconfigured
	// expression cannot change the meaning silently.
	MaxDepth int

	// Glob patterns to match files (e.g., "*.py", "*.sh").
	Globs []string

	// Exclude patterns to skip files (e.g., "test_*.py").
	Excludes []string

	// Filter is a custom predicate for including files.
	Filter func(path string) bool

	// ProbeBinaries enables executable discovery via describe-flag probing.
	ProbeBinaries bool

	// ProbeTimeout is the timeout for probing each executable.
	ProbeTimeout string

	// DescribeArgs are custom flags for executable probing.
	DescribeArgs []string

	// Errors collects non-fatal problems (unreadable subdirectories, broken
	// plugins). Discovery keeps going; the caller decides how loud to be.
	Errors []error
}

// Walk discovers plugins in the given directory and returns PluginInfo for each.
func (w *Walker) Walk(dir string) ([]*PluginInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("pepper/discovery: read %s: %w", dir, err)
	}

	var result []*PluginInfo
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") || name == config.SkipPycache || name == config.SkipNodeModules {
			continue
		}

		fullPath := filepath.Join(dir, name)
		if e.IsDir() {
			if w.Flat {
				continue
			}
			// MaxDepth counts directory levels: 1 = top level only.
			// Reaching 0 must stop recursion — it must not mean "unlimited",
			// which is what an unconditional decrement used to do.
			if w.MaxDepth == 1 {
				continue
			}
			subWalker := *w
			if w.MaxDepth > 1 {
				subWalker.MaxDepth = w.MaxDepth - 1
			}
			sub, err := subWalker.Walk(fullPath)
			if err != nil {
				// One unreadable subdirectory must not abort discovery of the
				// whole tree; record it and keep going.
				w.Errors = append(w.Errors, err)
			}
			// subWalker got a *copy* of w.Errors (Go struct copy), so every
			// error recorded inside the nested walk lives on the copy. Merge
			// it back unconditionally, or nested errors vanish silently.
			w.Errors = append(w.Errors, subWalker.Errors...)
			result = append(result, sub...)
			continue
		}

		if !w.shouldInclude(name, fullPath) {
			continue
		}

		// Check if it's a script file
		ext := strings.ToLower(filepath.Ext(name))
		if IsScriptExt(ext) {
			info := w.discoverScript(fullPath)
			if info != nil {
				result = append(result, info)
			}
			continue
		}

		// Check if it's an executable
		if w.ProbeBinaries && w.isExecutable(fullPath) {
			info := w.discoverExecutable(fullPath)
			if info != nil {
				result = append(result, info)
			}
		}
	}

	return result, nil
}

func (w *Walker) shouldInclude(name, path string) bool {
	// Check exclude patterns
	for _, pattern := range w.Excludes {
		matched, err := filepath.Match(pattern, name)
		if err == nil && matched {
			return false
		}
	}

	// Check glob patterns
	if len(w.Globs) > 0 {
		matched := false
		for _, pattern := range w.Globs {
			m, err := filepath.Match(pattern, name)
			if err == nil && m {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check custom filter
	if w.Filter != nil && !w.Filter(path) {
		return false
	}

	return true
}

func (w *Walker) discoverScript(path string) *PluginInfo {
	name := filepath.Base(path)
	if SkipFiles[name] {
		return nil
	}

	// Rust declares identity in the capability! macro; headers are ignored
	// because the runtime rejects any name the macro does not declare.
	if strings.ToLower(filepath.Ext(path)) == ".rs" {
		info, err := ParseRustPluginInfo(path)
		if err != nil {
			w.Errors = append(w.Errors, err)
			return nil
		}
		return info
	}

	parser := &HeaderParser{}
	headers, err := parser.Parse(path)
	if err != nil {
		w.Errors = append(w.Errors, err)
		return nil
	}

	return ParsePluginInfo(path, headers)
}

func (w *Walker) discoverExecutable(path string) *PluginInfo {
	prober := &Prober{DescribeArgs: w.DescribeArgs}
	if w.ProbeTimeout != "" {
		if d, err := time.ParseDuration(w.ProbeTimeout); err == nil {
			prober.Timeout = d
		}
	}

	info, err := prober.Probe(path)
	if err != nil {
		// "Not a plugin" is the expected outcome for most binaries and stays
		// silent; a broken plugin is recorded so it cannot masquerade as noise.
		var notAPlugin *NotAPluginError
		if !errors.As(err, &notAPlugin) {
			w.Errors = append(w.Errors, err)
		}
		return nil
	}
	return info
}

func (w *Walker) isExecutable(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	if info.IsDir() {
		return false
	}
	if runtime.GOOS == config.GOOSWindows {
		// Windows does not carry POSIX execute bits; executable-ness is an
		// extension convention. Without this, .exe plugins were never probed.
		ext := strings.ToLower(filepath.Ext(path))
		return ext == config.ExtExe || ext == config.ExtCom
	}
	return info.Mode()&0111 != 0
}

// IsScriptExt reports whether a file extension is a recognized script type.
func IsScriptExt(ext string) bool {
	switch ext {
	case ".py", ".jl", ".js", ".mjs", ".rs":
		return true
	default:
		return false
	}
}

// SkipFiles are infrastructure files that should never be registered as capabilities.
var SkipFiles = map[string]bool{
	"runtime.py":   true,
	"runtime.jl":   true,
	"runtime.js":   true,
	"cap.py":       true,
	"cap.jl":       true,
	"cap.js":       true,
	"transport.py": true,
	"transport.jl": true,
	"transport.js": true,
}
