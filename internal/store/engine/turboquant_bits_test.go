package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSetTurboQuantBits_ClampsCollapseRange pins roadmap P1 quantization
// behaviour: TurboQuant bits 1-3 collapse (round-trip cosine 0.00-0.82), so
// the setter clamps them to 4 instead of silently destroying recall. 0 stays
// "unset"; 4-8 pass through; >8 clamps to 8.
func TestSetTurboQuantBits_ClampsCollapseRange(t *testing.T) {
	d := &Dataset{}
	for _, tc := range []struct{ in, want int }{
		{0, 0}, {1, 4}, {2, 4}, {3, 4}, {4, 4}, {5, 5}, {8, 8}, {16, 8},
	} {
		d.SetTurboQuantBits(tc.in)
		assert.Equal(t, tc.want, d.TurboQuantBits(), "bits input %d", tc.in)
	}
}
