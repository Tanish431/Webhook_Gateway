// Package metrics is a small Prometheus-text metrics registry built from
// scratch. It supports labelled counters, gauges and histograms and is used
// by the api, worker, dispatcher and notifier processes.
package metrics

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// Registry holds metric families and renders them in Prometheus text format.
type Registry struct {
	mu       sync.Mutex
	families map[string]*family
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{families: map[string]*family{}}
}

type family struct {
	name       string
	help       string
	typ        string
	labelNames []string
	mu         sync.Mutex
	series     map[string]*series
}

type series struct {
	labels []string
	value  float64
	// histogram only
	bounds []float64
	counts []uint64
	count  uint64
	sum    float64
}

func (r *Registry) family(name, help, typ string, labelNames []string) *family {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f, ok := r.families[name]; ok {
		return f
	}
	f := &family{name: name, help: help, typ: typ, labelNames: append([]string(nil), labelNames...), series: map[string]*series{}}
	r.families[name] = f
	return f
}

func labelSig(vals []string) string { return strings.Join(vals, "\x00") }

func (f *family) get(labels []string) *series {
	key := labelSig(labels)
	s, ok := f.series[key]
	if !ok {
		s = &series{labels: append([]string(nil), labels...)}
		f.series[key] = s
	}
	return s
}

// Counter is a monotonically increasing labelled counter.
type Counter struct {
	f          *family
	labelNames []string
}

// Counter registers a counter family.
func (r *Registry) Counter(name, help string, labels ...string) *Counter {
	return &Counter{f: r.family(name, help, "counter", labels), labelNames: labels}
}

// Inc adds 1 to the series for the given label values.
func (c *Counter) Inc(values ...string) { c.Add(1, values...) }

// Add adds v to the series for the given label values.
func (c *Counter) Add(v float64, values ...string) {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	c.f.get(values).value += v
}

// Gauge is a labelled value that can go up and down.
type Gauge struct {
	f          *family
	labelNames []string
}

// Gauge registers a gauge family.
func (r *Registry) Gauge(name, help string, labels ...string) *Gauge {
	return &Gauge{f: r.family(name, help, "gauge", labels), labelNames: labels}
}

// Set sets the series to v.
func (g *Gauge) Set(v float64, values ...string) {
	g.f.mu.Lock()
	defer g.f.mu.Unlock()
	g.f.get(values).value = v
}

// Histogram is a labelled histogram with fixed buckets.
type Histogram struct {
	f          *family
	labelNames []string
	bounds     []float64
}

// DefaultLatencyBuckets are millisecond buckets suitable for HTTP and
// delivery latencies.
var DefaultLatencyBuckets = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000}

// Histogram registers a histogram family.
func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *Histogram {
	b := append([]float64(nil), buckets...)
	sort.Float64s(b)
	return &Histogram{f: r.family(name, help, "histogram", labels), labelNames: labels, bounds: b}
}

// Observe records one value.
func (h *Histogram) Observe(v float64, values ...string) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	s := h.f.get(values)
	if s.bounds == nil {
		s.bounds = h.bounds
		s.counts = make([]uint64, len(h.bounds))
	}
	s.count++
	s.sum += v
	for i, b := range h.bounds {
		if v <= b {
			s.counts[i]++
		}
	}
}

// Write renders every family in Prometheus text exposition format.
func (r *Registry) Write(w http.ResponseWriter) {
	r.mu.Lock()
	names := make([]string, 0, len(r.families))
	for n := range r.families {
		names = append(names, n)
	}
	fams := make([]*family, 0, len(names))
	sort.Strings(names)
	for _, n := range names {
		fams = append(fams, r.families[n])
	}
	r.mu.Unlock()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	for _, f := range fams {
		f.mu.Lock()
		fmt.Fprintf(w, "# HELP %s %s\n", f.name, f.help)
		fmt.Fprintf(w, "# TYPE %s %s\n", f.name, f.typ)
		keys := make([]string, 0, len(f.series))
		for k := range f.series {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			s := f.series[k]
			lbl := renderLabels(f.labelNames, s.labels, nil)
			switch f.typ {
			case "counter", "gauge":
				fmt.Fprintf(w, "%s%s %s\n", f.name, lbl, formatFloat(s.value))
			case "histogram":
				// counts[] is already cumulative (Observe increments every
				// bucket whose upper bound is >= the value).
				for i, b := range s.bounds {
					fmt.Fprintf(w, "%s_bucket%s %d\n", f.name,
						renderLabels(f.labelNames, s.labels, map[string]string{"le": formatFloat(b)}), s.counts[i])
				}
				fmt.Fprintf(w, "%s_bucket%s %d\n", f.name,
					renderLabels(f.labelNames, s.labels, map[string]string{"le": "+Inf"}), s.count)
				fmt.Fprintf(w, "%s_sum%s %s\n", f.name, lbl, formatFloat(s.sum))
				fmt.Fprintf(w, "%s_count%s %d\n", f.name, lbl, s.count)
			}
		}
		f.mu.Unlock()
	}
}

func renderLabels(names, values []string, extra map[string]string) string {
	if len(values) == 0 && len(extra) == 0 {
		return ""
	}
	parts := make([]string, 0, len(values)+len(extra))
	for i, v := range values {
		name := fmt.Sprintf("label%d", i)
		if i < len(names) {
			name = names[i]
		}
		parts = append(parts, fmt.Sprintf("%s=%q", name, v))
	}
	ekeys := make([]string, 0, len(extra))
	for k := range extra {
		ekeys = append(ekeys, k)
	}
	sort.Strings(ekeys)
	for _, k := range ekeys {
		parts = append(parts, fmt.Sprintf("%s=%q", k, extra[k]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func formatFloat(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "0"
	}
	return fmt.Sprintf("%g", v)
}

// WriteStoreGauges appends preformatted gauge lines after a registry's output.
func WriteStoreGauges(w http.ResponseWriter, text string) {
	_, _ = fmt.Fprintln(w, text)
}
