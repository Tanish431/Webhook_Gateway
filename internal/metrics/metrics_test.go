package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRegistryPrometheusText(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("gw_test_total", "Test counter.", "result")
	c.Inc("accepted")
	c.Inc("accepted")
	c.Add(3, "duplicate")

	g := r.Gauge("gw_test_gauge", "Test gauge.")
	g.Set(7)

	h := r.Histogram("gw_test_ms", "Test histogram.", []float64{10, 100})
	h.Observe(5)
	h.Observe(50)
	h.Observe(500)

	rec := httptest.NewRecorder()
	r.Write(rec)
	body := rec.Body.String()

	for _, want := range []string{
		"# TYPE gw_test_total counter",
		`gw_test_total{result="accepted"} 2`,
		`gw_test_total{result="duplicate"} 3`,
		"# TYPE gw_test_gauge gauge",
		"gw_test_gauge 7",
		"# TYPE gw_test_ms histogram",
		`gw_test_ms_bucket{le="10"} 1`,
		`gw_test_ms_bucket{le="100"} 2`,
		`gw_test_ms_bucket{le="+Inf"} 3`,
		"gw_test_ms_count 3",
		"gw_test_ms_sum 555",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\n%s", want, body)
		}
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Errorf("content-type = %q", ct)
	}
}
