package metrics

import (
	"sort"
	"strings"
	"sync"
)

// InMemorySink stores metrics in memory. It backs `pepper metrics` when the host
// has no other sink.
type InMemorySink struct {
	mu         sync.RWMutex
	counters   map[string]int64
	gauges     map[string]float64
	histograms map[string][]float64

	// meta remembers the decoded name/kind/tags for each encoded key, so a
	// snapshot never has to reverse-engineer the key string.
	meta map[string]Sample
}

// maxHistogramSamples bounds how many observations one histogram keeps, so a
// long-running host does not grow without limit.
const maxHistogramSamples = 2048

// NewInMemory creates an in-memory metrics sink.
func NewInMemory() *InMemorySink {
	return &InMemorySink{
		counters:   make(map[string]int64),
		gauges:     make(map[string]float64),
		histograms: make(map[string][]float64),
		meta:       make(map[string]Sample),
	}
}

// metricKey encodes name and tags into one map key. Tag keys are sorted so the
// same metric always produces the same key — otherwise two calls with the same
// tags could land in different counters purely because of map iteration order.
//
// Tags are escaped (\ , =) so the key can be decoded again.
func metricKey(name string, tags map[string]string) string {
	if len(tags) == 0 {
		return name
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString(name)
	for _, k := range keys {
		b.WriteString(",")
		b.WriteString(escapeKeyPart(k))
		b.WriteString("=")
		b.WriteString(escapeKeyPart(tags[k]))
	}
	return b.String()
}

func escapeKeyPart(s string) string {
	if !strings.ContainsAny(s, `\,=`) {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if r == '\\' || r == ',' || r == '=' {
			b.WriteRune('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// learnMeta records what a key means the first time it is seen.
func (s *InMemorySink) learnMeta(key, name, kind string, tags map[string]string) {
	if _, ok := s.meta[key]; ok {
		return
	}
	s.meta[key] = Sample{Name: name, Kind: kind, Tags: copyTags(tags)}
}

func copyTags(tags map[string]string) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}

func (s *InMemorySink) Counter(name string, val int64, tags map[string]string) {
	key := metricKey(name, tags)
	s.mu.Lock()
	s.counters[key] += val
	s.learnMeta(key, name, KindCounter, tags)
	s.mu.Unlock()
}

func (s *InMemorySink) Gauge(name string, val float64, tags map[string]string) {
	key := metricKey(name, tags)
	s.mu.Lock()
	s.gauges[key] = val
	s.learnMeta(key, name, KindGauge, tags)
	s.mu.Unlock()
}

func (s *InMemorySink) Histogram(name string, val float64, tags map[string]string) {
	key := metricKey(name, tags)
	s.mu.Lock()
	vals := s.histograms[key]
	if len(vals) >= maxHistogramSamples {
		// Decimate instead of growing: keep every other observation so the
		// window stays representative while memory stays bounded.
		kept := vals[:0]
		for i := 0; i < len(vals); i += 2 {
			kept = append(kept, vals[i])
		}
		vals = kept
	}
	s.histograms[key] = append(vals, val)
	s.learnMeta(key, name, KindHistogram, tags)
	s.mu.Unlock()
}

// Snapshot returns every metric currently held, sorted for stable output.
func (s *InMemorySink) Snapshot() []Sample {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Sample, 0, len(s.meta))
	for key, meta := range s.meta {
		sample := meta
		switch meta.Kind {
		case KindCounter:
			sample.Value = float64(s.counters[key])
		case KindGauge:
			sample.Value = s.gauges[key]
		case KindHistogram:
			stats := histogramStats(s.histograms[key])
			sample.Value = stats.Value
			sample.Count = stats.Count
			sample.Min = stats.Min
			sample.Max = stats.Max
			sample.P50 = stats.P50
			sample.P95 = stats.P95
			sample.P99 = stats.P99
		}
		out = append(out, sample)
	}
	sortSamples(out)
	return out
}

func (s *InMemorySink) GetCounter(name string, tags map[string]string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.counters[metricKey(name, tags)]
}

func (s *InMemorySink) GetGauge(name string, tags map[string]string) float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.gauges[metricKey(name, tags)]
}
