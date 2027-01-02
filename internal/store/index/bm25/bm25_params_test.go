package bm25

import (
	"testing"

	"github.com/23skdu/longbow/internal/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBM25SetParams_ReachesHotEngines pins roadmap P1: TuneBM25 must reach
// the arena and inverted indexes serving hybrid/sparse search, not only the
// advanced-text manager (previously they kept construction-time k1/b forever).
func TestBM25SetParams_ReachesHotEngines(t *testing.T) {
	arena := NewBM25ArenaIndex(memory.NewSlabArena(1<<20), 100)
	require.NotNil(t, arena)
	arena.SetBM25Params(2.5, 0.5)
	arena.mu.RLock()
	assert.Equal(t, 2.5, arena.k1)
	assert.Equal(t, 0.5, arena.b)
	arena.mu.RUnlock()

	// Invalid values are ignored defensively.
	arena.SetBM25Params(-1, 2.0)
	arena.mu.RLock()
	assert.Equal(t, 2.5, arena.k1)
	arena.mu.RUnlock()

	inv := NewBM25InvertedIndex(DefaultBM25Config())
	require.NotNil(t, inv)
	inv.SetBM25Params(2.5, 0.5)
	cfg := inv.scorer.config.Load()
	require.NotNil(t, cfg)
	assert.Equal(t, 2.5, cfg.K1)
	assert.Equal(t, 0.5, cfg.B)
}
