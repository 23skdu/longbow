package engine

import (
	"testing"

	lbtypes "github.com/23skdu/longbow/internal/store/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFederatedMergeRRF_FormulaAndCollisions pins roadmap P1 fusion fixes:
// score = 1/(k+rank) (was 1/(k*rank) with effective k=0.6), and results are
// keyed by (collection, id) so identical local ids in different collections
// do not merge into one another.
func TestFederatedMergeRRF_FormulaAndCollisions(t *testing.T) {
	router := NewFederatedQueryRouter()
	partials := []partialResult{
		{collection: "a", results: []lbtypes.SearchResult{
			{ID: 1, Distance: 0.1},
			{ID: 2, Distance: 0.2},
		}},
		{collection: "b", results: []lbtypes.SearchResult{
			{ID: 1, Distance: 0.3}, // same local id as a#1: must NOT merge
			{ID: 3, Distance: 0.4},
		}},
	}

	merged := router.mergeResultsRRF(partials, 10, 60)
	require.Len(t, merged, 4, "same id in two collections must stay two results (2 per collection)")

	// Rank-1 in either collection scores 1/(60+1); rank-2 scores 1/(60+2).
	scores := map[lbtypes.VectorID]float32{}
	for _, r := range merged {
		scores[r.ID] = r.Score
	}
	assert.InDelta(t, 1.0/61.0, scores[1], 1e-6)
	assert.InDelta(t, 1.0/62.0, scores[2], 1e-6)
	assert.InDelta(t, 1.0/62.0, scores[3], 1e-6)
}
