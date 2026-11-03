package inspect

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// The local instance registry is how a CLI with no arguments finds a tap on the
// same machine: one JSON file per running instance, swept on read.
const (
	// InstanceDirEnv overrides where instance records live. Useful for tests,
	// sandboxes, and hosts that keep their cache somewhere else.
	InstanceDirEnv = "PEPPER_INSTANCES_DIR"

	// RegistryStaleAfter is how old updated_at may be before a record is
	// considered abandoned. Heartbeats run at half this interval.
	RegistryStaleAfter = 60 * time.Second

	// RegistryHeartbeat is how often a live instance refreshes its record.
	RegistryHeartbeat = 30 * time.Second
)

// Record is one running instance, as written to the local registry and announced
// to a coordination backend.
type Record struct {
	Name      string    `json:"name"`
	PID       int       `json:"pid"`
	Addr      string    `json:"addr"`
	Coord     string    `json:"coord,omitempty"`
	Version   string    `json:"version,omitempty"`
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Fresh reports whether the record was refreshed recently enough to trust.
func (r Record) Fresh(now time.Time) bool {
	return now.Sub(r.UpdatedAt) <= RegistryStaleAfter
}

// RegistryDir is where instance records live:
// ${PEPPER_INSTANCES_DIR} if set, else <user cache dir>/pepper/instances.
func RegistryDir() (string, error) {
	if dir := strings.TrimSpace(os.Getenv(InstanceDirEnv)); dir != "" {
		return dir, nil
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("inspect: locate cache dir: %w", err)
	}
	return filepath.Join(cache, "pepper", "instances"), nil
}

// ValidateName rejects names that would escape the registry directory or make a
// listing ambiguous.
func ValidateName(name string) error {
	if name == "" {
		return errors.New("inspect: instance name must not be empty")
	}
	if strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
		return fmt.Errorf("inspect: instance name %q must not contain path separators", name)
	}
	return nil
}

// DefaultRecordName is <process name>-<pid>, unique per process by construction.
func DefaultRecordName() string {
	proc := filepath.Base(os.Args[0])
	if proc == "" {
		proc = "pepper"
	}
	return fmt.Sprintf("%s-%d", proc, os.Getpid())
}

// WriteRecord stores rec atomically (temp file + rename), refusing to overwrite
// a record whose process is still alive.
func WriteRecord(rec Record) error {
	if err := ValidateName(rec.Name); err != nil {
		return err
	}
	dir, err := RegistryDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("inspect: create registry dir: %w", err)
	}

	// A live pid holding the name means two instances would fight over the file.
	if existing, err := LookupRecord(rec.Name); err == nil && existing.PID != rec.PID && pidAlive(existing.PID) {
		return fmt.Errorf("inspect: instance name %q already held by pid %d", rec.Name, existing.PID)
	}

	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	if rec.StartedAt.IsZero() {
		rec.StartedAt = rec.UpdatedAt
	}

	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("inspect: encode record: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".tmp-"+rec.Name+"-*")
	if err != nil {
		return fmt.Errorf("inspect: temp record: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op once renamed

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("inspect: write record: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("inspect: close record: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(dir, rec.Name+".json")); err != nil {
		return fmt.Errorf("inspect: publish record: %w", err)
	}
	return nil
}

// RemoveRecord deletes one instance record. Missing is not an error.
func RemoveRecord(name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	dir, err := RegistryDir()
	if err != nil {
		return err
	}
	err = os.Remove(filepath.Join(dir, name+".json"))
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("inspect: remove record %q: %w", name, err)
	}
	return nil
}

// LookupRecord reads one record by name.
func LookupRecord(name string) (Record, error) {
	if err := ValidateName(name); err != nil {
		return Record{}, err
	}
	dir, err := RegistryDir()
	if err != nil {
		return Record{}, err
	}
	data, err := os.ReadFile(filepath.Join(dir, name+".json"))
	if err != nil {
		if os.IsNotExist(err) {
			return Record{}, fmt.Errorf("inspect: no instance named %q", name)
		}
		return Record{}, fmt.Errorf("inspect: read record %q: %w", name, err)
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return Record{}, fmt.Errorf("inspect: decode record %q: %w", name, err)
	}
	return rec, nil
}

// ListRecords returns every live instance on this host, newest first.
//
// Records whose process is gone are deleted, not reported: crash-cleanliness
// comes from the pid check, not from hoping Close() ran.
func ListRecords() ([]Record, error) {
	dir, err := RegistryDir()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("inspect: read registry: %w", err)
	}

	var out []Record
	for _, e := range entries {
		name := strings.TrimSuffix(e.Name(), ".json")
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		rec, err := LookupRecord(name)
		if err != nil {
			continue
		}
		if !pidAlive(rec.PID) {
			_ = RemoveRecord(name)
			continue
		}
		out = append(out, rec)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.After(out[j].StartedAt) })
	return out, nil
}
