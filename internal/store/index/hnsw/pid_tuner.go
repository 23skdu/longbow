package hnsw

import (
	"sync"
	"time"
)

// PIDTuner implements a simple PID controller to tune efSearch.
type PIDTuner struct {
	targetRecall float64
	kp, ki, kd   float64
	maxEf        float64

	mu         sync.Mutex
	lastError  float64
	integral   float64
	lastUpdate time.Time

	currentEf float64
}

// NewPIDTuner initializes a new PID controller for dynamic parameter tuning.
// maxEf caps the maximum efSearch value to prevent runaway search cost.
func NewPIDTuner(targetRecall float64, initialEf int, maxEf int) *PIDTuner {
	return &PIDTuner{
		targetRecall: targetRecall,
		kp:           0.5,
		ki:           0.1,
		kd:           0.05,
		maxEf:        float64(maxEf),
		currentEf:    float64(initialEf),
		lastUpdate:   time.Now(),
	}
}

// Update adjusts the currentEf based on the observed recall proxy.
// Since we don't have true recall, we use 'relative stability' or
// 'candidate set coverage' as a proxy.
//
// The correction is proportional to currentEf (delta = output * currentEf,
// clamped to ±50% per update). The previous form added the raw PID output
// (~0.5 * error, i.e. fractions of one ef unit per update) directly to
// currentEf, with a dt-scaled integral that vanished between back-to-back
// queries and a derivative that exploded as dt→0 — the output was in error
// units, not ef units, so the tuner effectively never moved and the beam
// retry always fell back to ef*1.5. Terms are now per-update (not per-second).
func (t *PIDTuner) Update(observedRecall float64) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	error := t.targetRecall - observedRecall

	// Per-update integral with anti-windup clamp.
	t.integral += error
	if t.integral > 4 {
		t.integral = 4
	} else if t.integral < -4 {
		t.integral = -4
	}
	derivative := error - t.lastError

	delta := (t.kp*error + t.ki*t.integral + t.kd*derivative) * t.currentEf
	// Stability clamp: at most ±50% per update.
	if maxDelta := 0.5 * t.currentEf; delta > maxDelta {
		delta = maxDelta
	} else if delta < -maxDelta {
		delta = -maxDelta
	}
	t.currentEf += delta

	// Constraints
	if t.currentEf < 10 {
		t.currentEf = 10
	}
	if t.maxEf > 0 && t.currentEf > t.maxEf {
		t.currentEf = t.maxEf
	}

	t.lastError = error
	t.lastUpdate = time.Now()

	return int(t.currentEf)
}

// GetCurrentEf returns the current tuned efSearch value.
func (t *PIDTuner) GetCurrentEf() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return int(t.currentEf)
}

// GetMaxEf returns the maximum configured efSearch limit.
func (t *PIDTuner) GetMaxEf() int {
	if t == nil {
		return 2000
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return int(t.maxEf)
}
