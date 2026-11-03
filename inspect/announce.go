package inspect

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// TapKeyPrefix is the announcement namespace in a coordination backend. Fixed by
// convention: no user-facing configuration.
const TapKeyPrefix = "pepper/tap/"

// TapTTL is how long an announcement survives without a heartbeat. Twice the
// heartbeat interval, so one missed beat does not evict a live instance.
const TapTTL = 60

// Announcer is the slice of a coordination store the tap needs: write a record
// with a TTL, and remove it again. coord.Store satisfies it as-is.
type Announcer interface {
	Set(ctx context.Context, key string, value []byte, ttlSeconds int64) error
	Delete(ctx context.Context, key string) error
}

// TapKey is the announcement key for an instance.
func TapKey(name string) string { return TapKeyPrefix + name }

// Announce publishes rec so CLIs on other machines can find this tap.
func Announce(ctx context.Context, a Announcer, rec Record) error {
	if a == nil {
		return nil
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("inspect: encode announcement: %w", err)
	}
	if err := a.Set(ctx, TapKey(rec.Name), data, TapTTL); err != nil {
		return fmt.Errorf("inspect: announce %q: %w", rec.Name, err)
	}
	return nil
}

// Withdraw removes this instance's announcement. Missing is not an error.
func Withdraw(ctx context.Context, a Announcer, name string) error {
	if a == nil {
		return nil
	}
	if err := a.Delete(ctx, TapKey(name)); err != nil {
		return fmt.Errorf("inspect: withdraw %q: %w", name, err)
	}
	return nil
}

// TapReader is the slice of a coordination store a client needs: list the
// announcement keys and read them. Read-only — discovery never writes.
type TapReader interface {
	List(ctx context.Context, prefix string) ([]string, error)
	Get(ctx context.Context, key string) ([]byte, bool, error)
}

// ReadAnnouncements returns the tap records published to a backend, dropping
// stale ones (no heartbeat within TapTTL) and any key that does not decode.
func ReadAnnouncements(ctx context.Context, r TapReader) ([]Record, error) {
	if r == nil {
		return nil, nil
	}
	keys, err := r.List(ctx, TapKeyPrefix)
	if err != nil {
		return nil, fmt.Errorf("inspect: list announcements: %w", err)
	}

	now := time.Now()
	var out []Record
	for _, key := range keys {
		if !strings.HasPrefix(key, TapKeyPrefix) {
			continue
		}
		data, ok, err := r.Get(ctx, key)
		if err != nil || !ok {
			continue
		}
		var rec Record
		if err := json.Unmarshal(data, &rec); err != nil {
			continue
		}
		if rec.Addr == "" {
			continue
		}
		// Redis TTL should have removed stale keys already; other backends may
		// not honour it, so check the timestamp too.
		if !rec.Fresh(now) {
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}
