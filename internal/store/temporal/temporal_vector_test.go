package temporal

import (
	"context"
	"math"
	"sort"
	"testing"

	"github.com/23skdu/longbow/internal/core"
	lbtypes "github.com/23skdu/longbow/internal/store/types"
	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeVectorIndexer is a minimal VectorIndexer (embedded interface supplies
// the unused methods) ranking canned vectors by L2 to the query, honoring
// bitmap/predicate admission like the real index.
type fakeVectorIndexer struct {
	lbtypes.VectorIndexer
	vecs map[uint32][]float32
	dim  uint32
}

func (f *fakeVectorIndexer) GetDimension() uint32 { return f.dim }

func (f *fakeVectorIndexer) rank(q []float32, admit func(uint32) bool, k int) ([]lbtypes.SearchResult, error) {
	type scored struct {
		id   uint32
		dist float32
	}
	var out []scored
	for id, v := range f.vecs {
		if admit != nil && !admit(id) {
			continue
		}
		var s float32
		for j := range q {
			d := q[j] - v[j]
			s += d * d
		}
		out = append(out, scored{id: id, dist: float32(math.Sqrt(float64(s)))})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].dist < out[j].dist })
	if len(out) > k {
		out = out[:k]
	}
	res := make([]lbtypes.SearchResult, len(out))
	for i, o := range out {
		res[i] = lbtypes.SearchResult{ID: lbtypes.VectorID(o.id), Distance: o.dist, Score: 1.0 / (1.0 + o.dist)}
	}
	return res, nil
}

func (f *fakeVectorIndexer) SearchVectors(_ context.Context, q any, k int, _ []core.Filter, options any) ([]lbtypes.SearchResult, error) {
	var admit func(uint32) bool
	if opts, ok := options.(lbtypes.SearchOptions); ok && opts.Predicate != nil {
		admit = opts.Predicate.IsMatch
	}
	qv, _ := q.([]float32)
	return f.rank(qv, admit, k)
}

func (f *fakeVectorIndexer) SearchVectorsWithBitmap(_ context.Context, q any, k int, filter *roaring.Bitmap, _ any) ([]lbtypes.SearchResult, error) {
	var admit func(uint32) bool
	if filter != nil {
		admit = filter.Contains
	}
	qv, _ := q.([]float32)
	return f.rank(qv, admit, k)
}

// TestSearchAsOfVector_SimilarityWithinTimeWindow pins roadmap P1 temporal
// similarity: with a query vector, as-of search ranks by similarity among
// records visible at the timestamp (id3, added later, must be excluded even
// though it is the closest overall).
func TestSearchAsOfVector_SimilarityWithinTimeWindow(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}
	ti := NewTemporalIndex(2)
	ti.SetAsyncIngestion(false)
	t.Cleanup(func() { _ = ti.Close() })

	fake := &fakeVectorIndexer{
		dim: 2,
		vecs: map[uint32][]float32{
			1: {0.9, 0.1}, // close to query [1,0]
			2: {0.0, 1.0}, // orthogonal
			3: {1.0, 0.0}, // exact match, but added after the as-of timestamp
		},
	}
	ti.SetVectorIndexProvider(func() lbtypes.VectorIndexer { return fake })

	require.NoError(t, ti.Add(1, []float32{0.9, 0.1}, 100, nil))
	require.NoError(t, ti.Add(2, []float32{0.0, 1.0}, 100, nil))
	require.NoError(t, ti.Add(3, []float32{1.0, 0.0}, 9999, nil))

	results, err := ti.SearchAsOfVector(context.Background(), 1000, []float32{1, 0}, 10)
	require.NoError(t, err)
	require.Len(t, results, 2)
	assert.Equal(t, lbtypes.VectorID(1), results[0].ID, "nearest visible record must rank first")
	for _, r := range results {
		assert.NotEqual(t, lbtypes.VectorID(3), r.ID, "record added after as-of must be excluded")
	}

	// Dimension mismatch is an explicit error, not a silent zero-vector search.
	_, err = ti.SearchAsOfVector(context.Background(), 1000, []float32{1, 0, 0}, 10)
	require.Error(t, err)
}
