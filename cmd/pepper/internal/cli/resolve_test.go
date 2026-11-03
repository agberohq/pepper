package cli

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/agberohq/pepper/inspect"
)

// isolateRegistry points discovery at a temp registry and clears the env vars
// that would otherwise win.
func isolateRegistry(t *testing.T) {
	t.Helper()
	t.Setenv(inspect.InstanceDirEnv, t.TempDir())
	t.Setenv("PEPPER_SOCKET", "")
	t.Setenv("PEPPER_MESH", "")
}

func writeInstance(t *testing.T, rec inspect.Record) {
	t.Helper()
	if rec.PID == 0 {
		rec.PID = os.Getpid()
	}
	if err := inspect.WriteRecord(rec); err != nil {
		t.Fatalf("write instance: %v", err)
	}
}

func TestResolveAutoSingleInstance(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{Name: "solo", Addr: "unix:///tmp/solo.sock"})

	addr, err := resolveInspectorAddr("auto")
	if err != nil {
		t.Fatalf("resolve auto: %v", err)
	}
	if got, want := addr.String(), "unix:///tmp/solo.sock"; got != want {
		t.Errorf("resolved %q, want %q", got, want)
	}
}

func TestResolveAutoMultipleInstances(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{Name: "one", Addr: "unix:///tmp/one.sock"})
	writeInstance(t, inspect.Record{Name: "two", Addr: "unix:///tmp/two.sock"})

	_, err := resolveInspectorAddr("auto")
	if err == nil {
		t.Fatal("resolved with two instances, want a disambiguation error")
	}
	for _, want := range []string{"multiple pepper instances", "one", "two", "name@<name>"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
}

func TestResolveByInstanceName(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{Name: "build-worker", Addr: "tcp://127.0.0.1:9100"})

	addr, err := resolveInspectorAddr("name@build-worker")
	if err != nil {
		t.Fatalf("resolve name@: %v", err)
	}
	if got, want := addr.String(), "tcp://127.0.0.1:9100"; got != want {
		t.Errorf("resolved %q, want %q", got, want)
	}
}

func TestResolveUnknownInstanceName(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{Name: "present", Addr: "unix:///tmp/p.sock"})

	_, err := resolveInspectorAddr("name@missing")
	if err == nil {
		t.Fatal("resolved an unknown name, want an error")
	}
	if !strings.Contains(err.Error(), "no instance named") || !strings.Contains(err.Error(), "present") {
		t.Errorf("error = %q, want 'no instance named' plus the available list", err)
	}
}

func TestResolveStaleInstance(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{
		Name:      "ghost",
		Addr:      "unix:///tmp/ghost.sock",
		UpdatedAt: time.Now().Add(-2 * inspect.RegistryStaleAfter),
	})

	_, err := resolveInspectorAddr("name@ghost")
	if err == nil {
		t.Fatal("resolved a stale instance, want an error")
	}
	if !strings.Contains(err.Error(), "stale") {
		t.Errorf("error = %q, want a staleness explanation", err)
	}
}

func TestResolveAutoNoInstances(t *testing.T) {
	isolateRegistry(t)

	_, err := resolveInspectorAddr("auto")
	if err == nil {
		t.Fatal("resolved with nothing running, want step-4 error")
	}
	if !strings.Contains(err.Error(), "no instances found") {
		t.Errorf("error = %q, want the step-4 hint", err)
	}
}

func TestResolveEnvironmentOverrideWins(t *testing.T) {
	isolateRegistry(t)
	writeInstance(t, inspect.Record{Name: "ignored", Addr: "unix:///tmp/ignored.sock"})
	t.Setenv("PEPPER_SOCKET", "tcp://127.0.0.1:9999")

	addr, err := resolveInspectorAddr("auto")
	if err != nil {
		t.Fatalf("resolve auto: %v", err)
	}
	if got, want := addr.String(), "tcp://127.0.0.1:9999"; got != want {
		t.Errorf("resolved %q, want the PEPPER_SOCKET value %q", got, want)
	}
}

func TestResolveMeshWithoutBackend(t *testing.T) {
	isolateRegistry(t)

	_, err := resolveInspectorAddr("mesh")
	if err == nil {
		t.Fatal("resolved mesh with no backend, want an error")
	}
	if !strings.Contains(err.Error(), "no coordination backend") {
		t.Errorf("error = %q, want a 'no coordination backend' hint", err)
	}
}

func TestResolveMeshDSNFromRegistryStamp(t *testing.T) {
	isolateRegistry(t)
	// A record carrying a coord stamp is enough to know the backend; we stop at
	// "cannot reach" because no Redis is running here.
	writeInstance(t, inspect.Record{
		Name: "stamped", Addr: "unix:///tmp/s.sock", Coord: "redis://127.0.0.1:6399",
	})

	_, err := resolveInspectorAddr("mesh")
	if err == nil {
		t.Fatal("resolved mesh, want a connection error")
	}
	if strings.Contains(err.Error(), "no coordination backend") {
		t.Errorf("error = %q, expected it to use the record's coord stamp", err)
	}
	if !strings.Contains(err.Error(), "redis://127.0.0.1:6399") {
		t.Errorf("error = %q, want it to name the stamped backend", err)
	}
}
