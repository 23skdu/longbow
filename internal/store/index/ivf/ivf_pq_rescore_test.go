package ivf

import (
	"context"
	"testing"

	types "github.com/23skdu/longbow/internal/store/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIVFPQ_RescoreReturnsExactDistances pins roadmap P1 quantization
// behaviour: SearchInternal must exact-rescore its ADC pool against the
// retained original vectors, so returned distances are true squared L2
// distances (not ADC approximations). Pre-fix code returned ADC distances,
// which differ from exact distances by quantization error.
func TestIVFPQ_RescoreReturnsExactDistances(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}
	const dim = 16
	config := IVFPQConfig{Nlist: 8, M: 4, K: 32, Nprobe: 8}

	vectors := make([][]float32, 0, 100)
	for cluster := 0; cluster < 5; cluster++ {
		for i := 0; i < 20; i++ {
			vec := make([]float32, dim)
			for j := 0; j < dim; j++ {
				vec[j] = float32(cluster) + float32(j)*0.1 + float32(i)*0.001
			}
			vectors = append(vectors, vec)
		}
	}

	idx, err := NewIVFPQIndex(dim, config)
	require.NoError(t, err)
	require.NoError(t, idx.Train(vectors))
	require.NoError(t, idx.Add(context.Background(), vectors))

	query := make([]float32, dim)
	for j := 0; j < dim; j++ {
		query[j] = float32(j) * 0.1
	}

	results, err := idx.SearchInternal(context.Background(), query, 10, nil, types.SearchOptions{})
	require.NoError(t, err)
	require.Len(t, results, 10)

	idx.mu.RLock()
	defer idx.mu.RUnlock()
	for _, r := range results {
		stored, ok := idx.vectorStore[uint32(r.ID)]
		require.True(t, ok, "result id %d must have a stored vector for rescoring", r.ID)
		var exact float32
		for j := 0; j < dim; j++ {
			d := query[j] - stored[j]
			exact += d * d
		}
		assert.InDelta(t, exact, r.Distance, 1e-3,
			"returned distance for id %d must be exact L2^2 (rescore), not ADC approximation", r.ID)
	}
}
