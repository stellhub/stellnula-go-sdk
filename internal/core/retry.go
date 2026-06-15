package core

import (
	"math"
	"math/rand"
	"time"
)

// RetryBackoffHint mirrors service retry metadata.
type RetryBackoffHint struct {
	InitialDelayMillis int64   `json:"initialDelayMillis,omitempty"`
	MaxDelayMillis     int64   `json:"maxDelayMillis,omitempty"`
	Multiplier         float64 `json:"multiplier,omitempty"`
	JitterRatio        float64 `json:"jitterRatio,omitempty"`
}

func (h RetryBackoffHint) delay(attempt int, fallback time.Duration) time.Duration {
	initial := time.Duration(h.InitialDelayMillis) * time.Millisecond
	if initial <= 0 {
		initial = fallback
	}
	maxDelay := time.Duration(h.MaxDelayMillis) * time.Millisecond
	if maxDelay <= 0 {
		maxDelay = 30 * time.Second
	}
	multiplier := h.Multiplier
	if multiplier <= 0 {
		multiplier = 2
	}
	delay := float64(initial)
	if attempt > 0 {
		delay = delay * math.Pow(multiplier, float64(attempt))
	}
	if delay > float64(maxDelay) {
		delay = float64(maxDelay)
	}
	jitterRatio := h.JitterRatio
	if jitterRatio < 0 {
		jitterRatio = 0
	}
	if jitterRatio > 1 {
		jitterRatio = 1
	}
	if jitterRatio > 0 {
		jitter := delay * jitterRatio
		delay = delay - jitter + rand.Float64()*jitter*2
	}
	if delay < float64(time.Millisecond) {
		delay = float64(time.Millisecond)
	}
	return time.Duration(delay)
}
