package retry

import (
	"net/http"
	"testing"
	"time"
)

func TestDelay(t *testing.T) {
	base := time.Second
	max := 10 * time.Second

	// rnd=0 gives the lower half of the equal-jitter window; rnd~1 gives the cap.
	cases := []struct {
		attempt int
		rnd     float64
		want    time.Duration
	}{
		{1, 0, 500 * time.Millisecond},
		{1, 1, time.Second},
		{2, 1, 2 * time.Second},
		{3, 1, 4 * time.Second},
		{4, 1, 8 * time.Second},
		{5, 0, 5 * time.Second}, // capped at 10s; rnd=0 gives half of the cap
	}
	for _, c := range cases {
		got := Delay(c.attempt, base, max, func() float64 { return c.rnd })
		if got != c.want {
			t.Errorf("attempt %d rnd=%v: got %v, want %v", c.attempt, c.rnd, got, c.want)
		}
	}

	if got := Delay(5, base, max, func() float64 { return 1 }); got != max {
		t.Errorf("cap: got %v, want %v", got, max)
	}
	if got := Delay(1, 0, max, nil); got != 0 {
		t.Errorf("zero base: got %v, want 0", got)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	if got := ParseRetryAfter("7", now); got != 7*time.Second {
		t.Errorf("seconds: got %v", got)
	}
	if got := ParseRetryAfter("", now); got != 0 {
		t.Errorf("empty: got %v", got)
	}
	if got := ParseRetryAfter("-5", now); got != 0 {
		t.Errorf("negative: got %v", got)
	}
	if got := ParseRetryAfter("garbage", now); got != 0 {
		t.Errorf("garbage: got %v", got)
	}
	date := now.Add(30 * time.Second).Format(http.TimeFormat)
	if got := ParseRetryAfter(date, now); got != 30*time.Second {
		t.Errorf("date: got %v, want 30s", got)
	}
	past := now.Add(-30 * time.Second).Format(http.TimeFormat)
	if got := ParseRetryAfter(past, now); got != 0 {
		t.Errorf("past date: got %v, want 0", got)
	}
}
