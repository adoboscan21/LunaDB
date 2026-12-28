package obs

import (
	"testing"
	"time"
)

func TestLatencyHistogramPercentiles(t *testing.T) {
	var h LatencyHistogram
	p50, p95, p99 := h.Percentiles()
	if p50 != 0 || p95 != 0 || p99 != 0 {
		t.Fatalf("expected zeros for empty histogram, got %.3f %.3f %.3f", p50, p95, p99)
	}

	for i := 0; i < 90; i++ {
		h.Observe(500 * time.Microsecond)
	}
	for i := 0; i < 9; i++ {
		h.Observe(10 * time.Millisecond)
	}
	h.Observe(100 * time.Millisecond)

	p50, p95, p99 = h.Percentiles()
	if p50 <= 0 || p50 > 1.0 {
		t.Fatalf("unexpected p50: %.3f ms", p50)
	}
	if p95 < p50 || p99 < p95 {
		t.Fatalf("percentiles out of order: p50=%.3f p95=%.3f p99=%.3f", p50, p95, p99)
	}
	if p99 < 10.0 {
		t.Fatalf("expected p99 >= 10 ms, got %.3f ms", p99)
	}
}
