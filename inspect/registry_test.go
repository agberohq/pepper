package inspect

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// withTempRegistry points the registry at a temp dir for one test.
func withTempRegistry(t *testing.T) {
	t.Helper()
	t.Setenv(InstanceDirEnv, t.TempDir())
}

func TestRegistryRoundTrip(t *testing.T) {
	withTempRegistry(t)

	rec := Record{
		Name:    "build-worker",
		PID:     os.Getpid(),
		Addr:    "unix:///tmp/tap.sock",
		Coord:   "redis://127.0.0.1:6379",
		Version: "0.4.1",
	}
	if err := WriteRecord(rec); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}

	got, err := LookupRecord("build-worker")
	if err != nil {
		t.Fatalf("LookupRecord: %v", err)
	}
	if got.PID != rec.PID || got.Addr != rec.Addr || got.Coord != rec.Coord {
		t.Errorf("record = %+v, want %+v", got, rec)
	}
	if got.StartedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Errorf("timestamps not filled in: %+v", got)
	}

	list, err := ListRecords()
	if err != nil {
		t.Fatalf("ListRecords: %v", err)
	}
	if len(list) != 1 || list[0].Name != "build-worker" {
		t.Errorf("list = %+v, want one build-worker", list)
	}

	if err := RemoveRecord("build-worker"); err != nil {
		t.Fatalf("RemoveRecord: %v", err)
	}
	if _, err := LookupRecord("build-worker"); err == nil {
		t.Error("record survived RemoveRecord")
	}
}

// TestRegistrySweepsDeadPids is the crash-cleanliness rule from the design: a
// record whose process is gone is deleted on read, not reported.
func TestRegistrySweepsDeadPids(t *testing.T) {
	withTempRegistry(t)

	// A pid that cannot exist on any sane system.
	dead := Record{Name: "crashed", PID: 1 << 22, Addr: "unix:///tmp/x.sock"}
	if err := WriteRecord(dead); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}

	list, err := ListRecords()
	if err != nil {
		t.Fatalf("ListRecords: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("list = %+v, want empty (dead pid swept)", list)
	}

	dir, _ := RegistryDir()
	if _, err := os.Stat(filepath.Join(dir, "crashed.json")); !os.IsNotExist(err) {
		t.Errorf("dead record file still on disk: %v", err)
	}
}

// TestRegistryRejectsLiveNameCollision pins the uniqueness rule: a second
// instance cannot take a name a live process already holds.
func TestRegistryRejectsLiveNameCollision(t *testing.T) {
	withTempRegistry(t)

	// The parent process is alive and is not us.
	held := Record{Name: "shared", PID: os.Getppid(), Addr: "unix:///tmp/a.sock"}
	if err := WriteRecord(held); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}

	err := WriteRecord(Record{Name: "shared", PID: os.Getpid(), Addr: "unix:///tmp/b.sock"})
	if err == nil {
		t.Fatal("second WriteRecord with a live name succeeded, want collision error")
	}
	if !strings.Contains(err.Error(), "already held by pid") {
		t.Errorf("error = %v, want an 'already held by pid' message", err)
	}
}

func TestRegistryValidateName(t *testing.T) {
	for _, name := range []string{"", "a/b", `a\b`, ".", ".."} {
		if err := ValidateName(name); err == nil {
			t.Errorf("ValidateName(%q) = nil, want error", name)
		}
	}
	for _, name := range []string{"app-42311", "e2e_run", "build.worker"} {
		if err := ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) = %v, want nil", name, err)
		}
	}
}

func TestRecordFreshness(t *testing.T) {
	now := time.Now()
	fresh := Record{UpdatedAt: now.Add(-10 * time.Second)}
	if !fresh.Fresh(now) {
		t.Error("10s old record reported stale")
	}
	stale := Record{UpdatedAt: now.Add(-2 * RegistryStaleAfter)}
	if stale.Fresh(now) {
		t.Error("2x stale window record reported fresh")
	}
}

// TestAnnounceRoundTrip covers the mesh half with an in-memory announcer.
func TestAnnounceRoundTrip(t *testing.T) {
	store := newFakeTapStore()

	rec := Record{Name: "remote-1", PID: 42, Addr: "tcp://10.0.0.5:9100",
		UpdatedAt: time.Now().UTC()}
	if err := Announce(t.Context(), store, rec); err != nil {
		t.Fatalf("Announce: %v", err)
	}

	got, err := ReadAnnouncements(t.Context(), store)
	if err != nil {
		t.Fatalf("ReadAnnouncements: %v", err)
	}
	if len(got) != 1 || got[0].Name != "remote-1" || got[0].Addr != rec.Addr {
		t.Errorf("announcements = %+v, want the record back", got)
	}

	if err := Withdraw(t.Context(), store, "remote-1"); err != nil {
		t.Fatalf("Withdraw: %v", err)
	}
	got, _ = ReadAnnouncements(t.Context(), store)
	if len(got) != 0 {
		t.Errorf("announcement survived Withdraw: %+v", got)
	}
}

// TestReadAnnouncementsDropsStale keeps a dead remote instance from being dialled.
func TestReadAnnouncementsDropsStale(t *testing.T) {
	store := newFakeTapStore()

	stale := Record{Name: "gone", Addr: "tcp://10.0.0.6:9100",
		UpdatedAt: time.Now().Add(-2 * RegistryStaleAfter)}
	if err := Announce(t.Context(), store, stale); err != nil {
		t.Fatalf("Announce: %v", err)
	}

	got, err := ReadAnnouncements(t.Context(), store)
	if err != nil {
		t.Fatalf("ReadAnnouncements: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("stale announcement returned: %+v", got)
	}
}

// fakeTapStore is a minimal in-memory TapReader/Announcer.
type fakeTapStore struct {
	data map[string][]byte
}

func newFakeTapStore() *fakeTapStore { return &fakeTapStore{data: map[string][]byte{}} }

func (f *fakeTapStore) Set(_ context.Context, key string, value []byte, _ int64) error {
	f.data[key] = value
	return nil
}

func (f *fakeTapStore) Delete(_ context.Context, key string) error {
	delete(f.data, key)
	return nil
}

func (f *fakeTapStore) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for k := range f.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (f *fakeTapStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := f.data[key]
	return v, ok, nil
}
