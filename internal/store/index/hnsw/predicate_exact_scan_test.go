package hnsw

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/RoaringBitmap/roaring/v2"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExactBitmapScan_LowSelectivityRecallIsExact pins roadmap P1 filtered
// search: with a bitmap admitting ~0.5% of ids and a tiny explicit ef,
// SearchVectorsWithBitmap must exact-scan the admitted set (recall@10 == 1.0
// vs brute force over admitted ids, with exact distances), where
// frontier-open graph traversal at this selectivity routinely misses admitted
// neighbours (cf. 0.38 @ sel 1/3 in
// TestPredicateTraversal_MatchesBruteForceGroundTruth). Note: with unset ef
// the beam's selectivity scaling (ef up to 2000) already compensates at test
// scale, so this pins the exactness contract of the new path (independent of
// ef) rather than discriminating against scaled beam search.
func TestExactBitmapScan_LowSelectivityRecallIsExact(t *testing.T) {
	const (
		dims = 32
		k    = 10
		mod  = 200 // admit every 200th id: 100 admitted of 20000 (0.5%)
	)
	// n must exceed the exact path's large-graph gate (16384 nodes) even in
	// -short; the build is bulk and fast (~1s).
	n := 20000
	r := rand.New(rand.NewSource(7)) // #nosec G404 -- deterministic test data
	vecs := make([][]float32, n)
	for i := range vecs {
		v := make([]float32, dims)
		for j := range v {
			v[j] = float32(r.NormFloat64())
		}
		vecs[i] = v
	}
	idx, _ := buildTypedIndex(t, "exact_bitmap_scan", arrow.PrimitiveTypes.Float32, types.VectorTypeFloat32, vecs, 16)
	defer func() { _ = idx.Close() }()

	filter := roaring.New()
	for id := uint32(0); id < uint32(n); id += mod {
		filter.Add(id)
	}
	admitted := int(filter.GetCardinality())

	type scored struct {
		id   uint32
		dist float32
	}
	exact := func(query []float32) map[uint32]struct{} {
		out := make([]scored, 0, admitted)
		for id := uint32(0); id < uint32(n); id += mod {
			var sum float32
			for j := range vecs[id] {
				d := query[j] - vecs[id][j]
				sum += d * d
			}
			out = append(out, scored{id: id, dist: float32(math.Sqrt(float64(sum)))})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].dist < out[j].dist })
		want := make(map[uint32]struct{}, k)
		for i := 0; i < k && i < len(out); i++ {
			want[out[i].id] = struct{}{}
		}
		return want
	}

	for trial := 0; trial < 5; trial++ {
		query := make([]float32, dims)
		for j := range query {
			query[j] = float32(r.NormFloat64())
		}
		// Tiny explicit ef: the exact path must ignore it (ef bounds graph
		// traversal, not an admitted-set scan).
		res, err := idx.SearchVectorsWithBitmap(context.Background(), query, k, filter, types.SearchOptions{Ef: 16})
		require.NoError(t, err)
		require.Len(t, res, k, "trial %d: exact scan must return full k", trial)

		want := exact(query)
		for _, hit := range res {
			id := uint32(hit.ID) // #nosec G115
			assert.Zero(t, id%mod, "id %d not in admitted bitmap", id)
			_, ok := want[id]
			assert.True(t, ok, "trial %d: hit %d not in exact top-%d over admitted ids", trial, id, k)
			var exactDist float32
			for j := range vecs[id] {
				d := query[j] - vecs[id][j]
				exactDist += d * d
			}
			assert.InDelta(t, math.Sqrt(float64(exactDist)), hit.Distance, 1e-3,
				"trial %d: hit %d distance must be exact", trial, id)
		}
	}
}
