package engine

import (
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestApplyScoreThresholdOffset pins roadmap P1 result-API behaviour:
// threshold filters on Score, offset paginates, k caps the page.
func TestApplyScoreThresholdOffset(t *testing.T) {
	results := []types.SearchResult{
		{ID: 1, Score: 0.9},
		{ID: 2, Score: 0.7},
		{ID: 3, Score: 0.5},
		{ID: 4, Score: 0.3},
	}

	// Threshold only.
	got := applyScoreThresholdOffset(results, 0.6, 0, 10)
	assert.Len(t, got, 2)
	assert.Equal(t, types.VectorID(1), got[0].ID)

	// Offset only.
	got = applyScoreThresholdOffset(results, 0, 2, 10)
	require.Len(t, got, 2)
	assert.Equal(t, types.VectorID(3), got[0].ID)

	// Offset beyond the end is an empty page, not a panic.
	got = applyScoreThresholdOffset(results, 0, 99, 10)
	assert.Empty(t, got)

	// Threshold + offset + k cap compose (threshold first, then page).
	got = applyScoreThresholdOffset(results, 0.4, 1, 1)
	require.Len(t, got, 1)
	assert.Equal(t, types.VectorID(2), got[0].ID)
}
