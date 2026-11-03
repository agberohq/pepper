package pepper

import (
	"context"
	"testing"
	"time"

	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/metrics"
)

// TestCountingBusCountsBytes checks the transport metrics decorator counts bytes
// on both sides.
func TestCountingBusCountsBytes(t *testing.T) {
	sink := metrics.NewInMemory()
	inner := bus.NewMock()
	b := newCountingBus(inner, sink)
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, err := b.Subscribe(ctx, "topic.a")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	if err := b.Publish("topic.a", []byte("1234567890")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case m := <-ch:
		if string(m.Data) != "1234567890" {
			t.Fatalf("payload changed: %q", m.Data)
		}
	case <-ctx.Done():
		t.Fatal("published message never arrived")
	}

	// The forward goroutine counts on the way through; give it a moment.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hasMetric(sink, metrics.MetricTransportBytesRecv) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if !hasMetric(sink, metrics.MetricTransportBytesSent) {
		t.Error("no bytes_sent sample")
	}
	if !hasMetric(sink, metrics.MetricTransportBytesRecv) {
		t.Error("no bytes_recv sample")
	}
}

// hasMetric reports whether the sink recorded at least one sample of name.
func hasMetric(sink *metrics.InMemorySink, name string) bool {
	for _, s := range sink.Snapshot() {
		if s.Name == name {
			return true
		}
	}
	return false
}
