// Package retry computes retry delays: exponential backoff with equal jitter,
// capped at a maximum delay, plus parsing of HTTP Retry-After headers.
package retry

import (
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Delay returns the backoff delay after a failed attempt. attempt is 1-based
// (the attempt that just failed), so attempt=1 gives the base delay. The
// exponential cap is base*2^(attempt-1), limited to max. Jitter is "equal
// jitter": a uniform value in [d/2, d] for capped delay d, which avoids
// synchronized retry storms. rnd returns a value in [0,1); nil uses math/rand.
func Delay(attempt int, base, max time.Duration, rnd func() float64) time.Duration {
	if base <= 0 {
		return 0
	}
	if attempt < 1 {
		attempt = 1
	}
	if max <= 0 {
		max = base
	}
	d := float64(base) * math.Pow(2, float64(attempt-1))
	if d > float64(max) {
		d = float64(max)
	}
	if rnd == nil {
		rnd = rand.Float64
	}
	r := rnd()
	if r < 0 {
		r = 0
	}
	if r > 1 {
		r = 1
	}
	half := d / 2
	return time.Duration(half + r*half)
}

// Rand returns a random value in [0,1) for callers that do not inject one.
func Rand() float64 {
	return rand.Float64()
}

// ParseRetryAfter parses a Retry-After header value: either delay-seconds or
// an HTTP-date. It returns 0 when the value is missing or invalid.
func ParseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if secs, err := strconv.Atoi(value); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}
