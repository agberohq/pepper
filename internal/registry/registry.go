// Package registry maps capability names to their specifications.
// The registry is built at startup and is read-only at runtime.
// All workers receive cap_load messages derived from the registry.
package registry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/agberohq/pepper/internal/coord"
)

// Registry holds all registered capabilities.
// Thread-safe for concurrent reads after startup.
type Registry struct {
	mu    sync.RWMutex
	caps  map[string]*Spec
	coord coord.Store // nil = single-node, no coord

	// ownership maps plugin name → set of capability names it owns
	ownership map[string]map[string]bool

	// started tracks whether Start() has been called
	started bool
}

// New returns an empty Registry.
func New() *Registry {
	return &Registry{
		caps:      make(map[string]*Spec),
		ownership: make(map[string]map[string]bool),
	}
}

// SetStarted marks the registry as started. After this point,
// Remove() will fail to prevent live unregistration.
func (r *Registry) SetStarted() {
	r.mu.Lock()
	r.started = true
	r.mu.Unlock()
}

// Add registers a capability. Returns error if already registered.
func (r *Registry) Add(spec *Spec) error {
	r.mu.Lock()
	if _, exists := r.caps[spec.Name]; exists {
		r.mu.Unlock()
		return fmt.Errorf("pepper/registry: capability %q already registered", spec.Name)
	}
	r.caps[spec.Name] = spec
	r.mu.Unlock()
	r.publishCap(spec)
	return nil
}

// AddWithOwner registers a capability and tracks which plugin owns it.
// This enables batch removal of all capabilities from a plugin.
func (r *Registry) AddWithOwner(pluginName string, spec *Spec) error {
	r.mu.Lock()
	if _, exists := r.caps[spec.Name]; exists {
		r.mu.Unlock()
		return fmt.Errorf("pepper/registry: capability %q already registered", spec.Name)
	}
	r.caps[spec.Name] = spec
	if r.ownership[pluginName] == nil {
		r.ownership[pluginName] = make(map[string]bool)
	}
	r.ownership[pluginName][spec.Name] = true
	r.mu.Unlock()
	r.publishCap(spec)
	return nil
}

// Remove unregisters a capability. Only allowed before Start().
func (r *Registry) Remove(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.started {
		return fmt.Errorf("pepper/registry: cannot remove capability %q after Start()", name)
	}

	if _, exists := r.caps[name]; !exists {
		return fmt.Errorf("pepper/registry: capability %q not found", name)
	}

	delete(r.caps, name)

	// Remove from ownership tracking
	for plugin, caps := range r.ownership {
		delete(caps, name)
		if len(caps) == 0 {
			delete(r.ownership, plugin)
		}
	}

	r.publishCapUnloaded(name)
	return nil
}

// RemovePlugin removes all capabilities owned by a plugin.
// Only allowed before Start().
func (r *Registry) RemovePlugin(pluginName string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.started {
		return fmt.Errorf("pepper/registry: cannot remove plugin %q after Start()", pluginName)
	}

	caps, exists := r.ownership[pluginName]
	if !exists || len(caps) == 0 {
		return fmt.Errorf("pepper/registry: plugin %q not found", pluginName)
	}

	for name := range caps {
		delete(r.caps, name)
		r.publishCapUnloaded(name)
	}
	delete(r.ownership, pluginName)
	return nil
}

// TransactionalAdd registers multiple capabilities atomically: nothing is
// visible until every spec is validated and inserted under one lock. Duplicates
// within the call are conflicts, not overwrites.
func (r *Registry) TransactionalAdd(pluginName string, specs []*Spec) error {
	r.mu.Lock()

	// Check for conflicts first: against what is registered and against
	// earlier specs in this same call.
	seen := make(map[string]struct{}, len(specs))
	for _, spec := range specs {
		if _, exists := r.caps[spec.Name]; exists {
			r.mu.Unlock()
			return fmt.Errorf("pepper/registry: capability %q already registered", spec.Name)
		}
		if _, dup := seen[spec.Name]; dup {
			r.mu.Unlock()
			return fmt.Errorf("pepper/registry: capability %q declared twice while registering plugin %q", spec.Name, pluginName)
		}
		seen[spec.Name] = struct{}{}
	}

	// All clear — add them
	for _, spec := range specs {
		r.caps[spec.Name] = spec
		if r.ownership[pluginName] == nil {
			r.ownership[pluginName] = make(map[string]bool)
		}
		r.ownership[pluginName][spec.Name] = true
	}

	// Publish outside the lock, synchronously: publication is complete when
	// this returns, matching the ordering Add provides.
	publish := make([]*Spec, len(specs))
	copy(publish, specs)
	r.mu.Unlock()
	for _, spec := range publish {
		r.publishCap(spec)
	}

	return nil
}

// Fingerprint computes a hash of a spec for idempotency checking.
// Fingerprint identifies a capability's source so repeated discovery can be a
// no-op. It covers everything a caller can observe: identity, routing, schema and
// the file's contents, so a rebuilt binary or an edited header is not "unchanged".
func Fingerprint(spec *Spec) string {
	h := sha256.New()
	io.WriteString(h, spec.Name)
	io.WriteString(h, "\x00")
	io.WriteString(h, spec.Source)
	io.WriteString(h, "\x00")
	io.WriteString(h, spec.Version)
	io.WriteString(h, "\x00")
	io.WriteString(h, string(spec.Runtime))
	io.WriteString(h, "\x00")

	// Declared behaviour: groups, timing, concurrency, schema.
	for _, g := range spec.Groups {
		io.WriteString(h, g)
		io.WriteString(h, ",")
	}
	fmt.Fprintf(h, "\x00timeout=%d,max=%d", spec.Timeout, spec.MaxConcurrent)
	fmt.Fprintf(h, "\x00in=%v,out=%v", spec.InputSchema, spec.OutputSchema)

	// Content: stat always, hash the bytes when readable. An executable without
	// read permission still gets size+mtime.
	if fi, err := os.Stat(spec.Source); err == nil {
		fmt.Fprintf(h, "\x00size=%d,mtime=%d", fi.Size(), fi.ModTime().UnixNano())
		if fi.Mode().IsRegular() {
			if f, err := os.Open(spec.Source); err == nil {
				_, _ = io.Copy(h, f)
				_ = f.Close()
			}
		}
	}

	return hex.EncodeToString(h.Sum(nil))[:16]
}

// Get returns the Spec for a capability name, or nil if not found.
func (r *Registry) Get(name string) *Spec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.caps[name]
}

// All returns all registered capabilities.
func (r *Registry) All() []*Spec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Spec, 0, len(r.caps))
	for _, v := range r.caps {
		out = append(out, v)
	}
	return out
}

// ForGroup returns all capabilities assigned to a specific group.
func (r *Registry) ForGroup(group string) []*Spec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*Spec
	for _, spec := range r.caps {
		for _, g := range spec.Groups {
			if g == group {
				out = append(out, spec)
				break
			}
		}
	}
	return out
}

// ForRuntime returns all capabilities using a specific runtime.
func (r *Registry) ForRuntime(rt Runtime) []*Spec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*Spec
	for _, spec := range r.caps {
		if spec.Runtime == rt {
			out = append(out, spec)
		}
	}
	return out
}

// Schema returns the Schema for a registered capability.
func (r *Registry) Schema(name string) (*Schema, error) {
	spec := r.Get(name)
	if spec == nil {
		return nil, fmt.Errorf("pepper/registry: capability %q not found", name)
	}
	return &Schema{
		Name:         spec.Name,
		Version:      spec.Version,
		Groups:       spec.Groups,
		Runtime:      string(spec.Runtime),
		Description:  spec.Description,
		InputSchema:  spec.InputSchema,
		OutputSchema: spec.OutputSchema,
	}, nil
}

// Schemas returns CapabilitySchemas for all capabilities matching all filters.
func (r *Registry) Schemas(filters ...Filter) []Schema {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Schema
outer:
	for _, spec := range r.caps {
		for _, f := range filters {
			if !f(spec) {
				continue outer
			}
		}
		out = append(out, Schema{
			Name:         spec.Name,
			Version:      spec.Version,
			Groups:       spec.Groups,
			Runtime:      string(spec.Runtime),
			Description:  spec.Description,
			InputSchema:  spec.InputSchema,
			OutputSchema: spec.OutputSchema,
		})
	}
	return out
}

// dirNameToCap converts a file path like "./caps/face/recognize.py"
// to a capability name like "face.recognize".
func DirNameToCap(path string) string {
	base := filepath.Base(path)
	ext := filepath.Ext(base)
	name := strings.TrimSuffix(base, ext)
	dir := filepath.Dir(path)
	parts := strings.Split(filepath.ToSlash(dir), "/")
	// drop leading dots and "caps" prefix if present
	var keep []string
	for _, p := range parts {
		if p == "" || p == "." || p == ".." || p == "caps" {
			continue
		}
		keep = append(keep, p)
	}
	keep = append(keep, name)
	return strings.Join(keep, ".")
}

// FilterByGroup returns a filter that matches capabilities in any of the given groups.
func FilterByGroup(groups ...string) Filter {
	set := make(map[string]bool, len(groups))
	for _, g := range groups {
		set[g] = true
	}
	return func(spec *Spec) bool {
		for _, g := range spec.Groups {
			if set[g] {
				return true
			}
		}
		return false
	}
}

// FilterByRuntime returns a filter that matches capabilities using a specific runtime.
func FilterByRuntime(rt Runtime) Filter {
	return func(spec *Spec) bool { return spec.Runtime == rt }
}
