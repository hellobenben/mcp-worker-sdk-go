package mcpworker

import (
	"math"
	"time"
)

// backoff produces exponential backoff delays capped at max, scaled by a
// jitter factor in [0.5, 1.0) driven by an injected random source.
type backoff struct {
	base    time.Duration
	max     time.Duration
	current time.Duration
}

func newBackoff(base, max time.Duration) *backoff {
	if base <= 0 {
		base = time.Millisecond
	}
	if max < base {
		max = base
	}
	return &backoff{base: base, max: max, current: base}
}

// next returns the delay for the current attempt and advances the base by
// doubling up to max.
func (b *backoff) next(randFloat func() float64) time.Duration {
	delay := b.current
	nextBase := delay * 2
	if nextBase <= 0 || nextBase > b.max {
		nextBase = b.max
	}
	b.current = nextBase
	return jitter(delay, randFloat())
}

// reset returns the backoff to its initial base delay.
func (b *backoff) reset() {
	b.current = b.base
}

func jitter(d time.Duration, r float64) time.Duration {
	if r < 0 {
		r = 0
	}
	if r >= 1 {
		r = math.Nextafter(1, 0)
	}
	return time.Duration(float64(d) * (0.5 + 0.5*r))
}
