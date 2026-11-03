package metrics

import (
	"math"
	"sort"
	"strings"
)

// Metric kinds reported in a Snapshot.
const (
	KindCounter   = "counter"
	KindGauge     = "gauge"
	KindHistogram = "histogram"
)

// Sample is the current state of one metric, flattened for display.
//
// Counters and gauges report Value; histograms report Count plus distribution
// statistics, with Value as the mean.
type Sample struct {
	Name  string            `json:"name"`
	Kind  string            `json:"kind"`
	Value float64           `json:"value"`
	Count int64             `json:"count,omitempty"`
	Min   float64           `json:"min,omitempty"`
	Max   float64           `json:"max,omitempty"`
	P50   float64           `json:"p50,omitempty"`
	P95   float64           `json:"p95,omitempty"`
	P99   float64           `json:"p99,omitempty"`
	Tags  map[string]string `json:"tags,omitempty"`
}

// Snapshotter is implemented by sinks that can report what they currently hold.
// The inspector uses it to serve `pepper metrics`.
type Snapshotter interface {
	Snapshot() []Sample
}

// histogramStats computes count/min/max/mean/percentiles from raw samples.
// The caller's slice is not modified: percentiles need a sorted copy.
func histogramStats(vals []float64) Sample {
	if len(vals) == 0 {
		return Sample{}
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)

	sum := 0.0
	for _, v := range sorted {
		sum += v
	}
	return Sample{
		Value: sum / float64(len(sorted)),
		Count: int64(len(sorted)),
		Min:   sorted[0],
		Max:   sorted[len(sorted)-1],
		P50:   percentile(sorted, 50),
		P95:   percentile(sorted, 95),
		P99:   percentile(sorted, 99),
	}
}

// percentile picks the nearest-rank value from an already sorted slice.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// sortSamples orders a snapshot by name, then by tags, so repeated calls render
// identically (map iteration is not stable).
func sortSamples(samples []Sample) {
	sort.Slice(samples, func(i, j int) bool {
		if samples[i].Name != samples[j].Name {
			return samples[i].Name < samples[j].Name
		}
		return tagString(samples[i].Tags) < tagString(samples[j].Tags)
	})
}

// tagString renders tags deterministically for sorting and display.
func tagString(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+tags[k])
	}
	return strings.Join(parts, ",")
}
