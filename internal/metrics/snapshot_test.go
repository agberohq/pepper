package metrics

import "testing"

func TestInMemorySnapshot(t *testing.T) {
	s := NewInMemory()

	s.Counter(MetricRequestsTotal, 1, map[string]string{"cap": "a"})
	s.Counter(MetricRequestsTotal, 2, map[string]string{"cap": "a"})
	s.Gauge(MetricRequestsInflight, 3, map[string]string{"cap": "a"})
	for _, v := range []float64{10, 20, 30, 40} {
		s.Histogram(MetricRequestsLatencyMs, v, map[string]string{"cap": "a"})
	}

	snaps := s.Snapshot()
	if len(snaps) != 3 {
		t.Fatalf("snapshot has %d samples, want 3: %+v", len(snaps), snaps)
	}

	byName := map[string]Sample{}
	for _, s := range snaps {
		byName[s.Name] = s
	}

	if got := byName[MetricRequestsTotal]; got.Kind != KindCounter || got.Value != 3 {
		t.Errorf("counter = %+v, want kind=counter value=3", got)
	}
	if got := byName[MetricRequestsInflight]; got.Kind != KindGauge || got.Value != 3 {
		t.Errorf("gauge = %+v, want kind=gauge value=3", got)
	}
	hist := byName[MetricRequestsLatencyMs]
	if hist.Kind != KindHistogram || hist.Count != 4 {
		t.Errorf("histogram = %+v, want kind=histogram count=4", hist)
	}
	if hist.Min != 10 || hist.Max != 40 || hist.Value != 25 {
		t.Errorf("histogram min/max/mean = %v/%v/%v, want 10/40/25", hist.Min, hist.Max, hist.Value)
	}
	if hist.P50 != 20 || hist.P95 != 40 {
		t.Errorf("histogram p50/p95 = %v/%v, want 20/40", hist.P50, hist.P95)
	}
	if hist.Tags["cap"] != "a" {
		t.Errorf("tags lost: %+v", hist.Tags)
	}
}

// TestSnapshotKeyIsDeterministic is the regression test for the encoded key:
// tags used to be appended in map order, so the same metric could land in two
// different counters depending on iteration order.
func TestSnapshotKeyIsDeterministic(t *testing.T) {
	s := NewInMemory()
	tags := map[string]string{"cap": "a", "group": "g"}

	for i := 0; i < 200; i++ {
		s.Counter(MetricRequestsTotal, 1, tags)
	}

	snaps := s.Snapshot()
	if len(snaps) != 1 {
		t.Fatalf("snapshot has %d samples, want 1 (keys split by map order): %+v", len(snaps), snaps)
	}
	if snaps[0].Value != 200 {
		t.Errorf("counter = %v, want 200", snaps[0].Value)
	}
}

func TestHistogramStaysBounded(t *testing.T) {
	s := NewInMemory()
	tags := map[string]string{"cap": "a"}

	for i := 0; i < maxHistogramSamples*3; i++ {
		s.Histogram(MetricRequestsLatencyMs, float64(i), tags)
	}

	s.mu.RLock()
	kept := len(s.histograms[metricKey(MetricRequestsLatencyMs, tags)])
	s.mu.RUnlock()

	if kept > maxHistogramSamples {
		t.Errorf("histogram kept %d samples, want <= %d", kept, maxHistogramSamples)
	}
	if kept < maxHistogramSamples/2 {
		t.Errorf("histogram kept only %d samples — decimation too aggressive", kept)
	}
}

func TestNoopSnapshotIsEmpty(t *testing.T) {
	if snaps := Noop().(Snapshotter).Snapshot(); len(snaps) != 0 {
		t.Errorf("Noop snapshot = %+v, want empty", snaps)
	}
}

func TestMultiSnapshotMerges(t *testing.T) {
	a, b := NewInMemory(), NewInMemory()
	a.Counter("m.a", 1, nil)
	b.Counter("m.b", 2, nil)

	snaps := NewMulti(a, b).(Snapshotter).Snapshot()
	if len(snaps) != 2 {
		t.Fatalf("multi snapshot has %d samples, want 2", len(snaps))
	}
	if snaps[0].Name != "m.a" || snaps[1].Name != "m.b" {
		t.Errorf("multi snapshot not sorted/merged: %+v", snaps)
	}
}
