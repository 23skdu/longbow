//go:build gpu && linux && cuda

package cuda

import (
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/23skdu/longbow/internal/gpu/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCUDAIndex_SearchFloat32TopKMatchesBruteForce is the end-to-end float32
// Search check for the device-side top-k path (roadmap P1 GPU): results must
// match CPU brute force exactly (including idList mapping for non-identity
// ids), and the cached top-k id buffer must have been populated — that buffer
// is only built inside gpuTopK, so its presence proves the kernel path was
// taken rather than the full-copy CPU-sort fallback.
func TestCUDAIndex_SearchFloat32TopKMatchesBruteForce(t *testing.T) {
	const (
		dim   = 128
		count = 2000
		k     = 10
	)
	config := types.GPUConfig{
		DeviceID:  0,
		MaxMemory: 1024 * 1024 * 1024,
		Dimension: dim,
	}
	idxFace, err := NewCUDAIndex(config)
	require.NoError(t, err)
	idx := idxFace.(*CUDAIndex)
	defer idx.Close()

	rng := rand.New(rand.NewSource(7)) // #nosec G404 -- deterministic test data
	vectors := make([]float32, count*dim)
	for i := range vectors {
		vectors[i] = rng.Float32()
	}
	ids := make([]int64, count)
	for i := range ids {
		ids[i] = int64(1000 + i) // non-identity ids: positions must map through idList
	}
	require.NoError(t, idx.Add(ids, vectors))
	require.NoError(t, idx.Flush())

	query := vectors[:dim]
	results, distances, err := idx.Search(query, k)
	require.NoError(t, err)
	require.Len(t, results, k)

	require.NotNil(t, idx.topkIDsBuf, "gpuTopK identity buffer must be built (kernel path taken)")
	assert.Equal(t, count, idx.topkIDsN)

	type scored struct {
		id   int64
		dist float32
	}
	want := make([]scored, count)
	for i := 0; i < count; i++ {
		var s float32
		for j := 0; j < dim; j++ {
			d := query[j] - vectors[i*dim+j]
			s += d * d
		}
		// The batched L2 kernel writes sqrtf(sum) (Euclidean), not squared.
		want[i] = scored{id: int64(1000 + i), dist: float32(math.Sqrt(float64(s)))}
	}
	sort.Slice(want, func(i, j int) bool { return want[i].dist < want[j].dist })

	for i := 0; i < k; i++ {
		assert.Equal(t, want[i].id, results[i], "result %d id", i)
		assert.InDelta(t, want[i].dist, distances[i], 0.01, "result %d dist", i)
	}
}
