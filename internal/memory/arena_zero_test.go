package memory

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSlabArena_AllocZeroedAfterPoolReuse pins the Alloc zero guarantee
// against pooled-slab recycling: GetSlab returns dirty buffers from sync.Pool,
// and the allocFast bump path previously returned them un-cleared. A recycled
// slab filled with 0xFF must still yield zeroed allocations (stale bytes here
// previously manifested as node-lock version words born locked, hanging
// GraphData.LockNode forever in the hnsw suite).
func TestSlabArena_AllocZeroedAfterPoolReuse(t *testing.T) {
	// Pollute the 4MB slab pool with a dirty buffer.
	dirty := GetSlab(size4MB)
	for i := range dirty {
		dirty[i] = 0xFF
	}
	PutSlab(dirty)

	arena := NewSlabArena(size4MB)
	for i := 0; i < 64; i++ {
		offset, err := arena.Alloc(64)
		require.NoError(t, err)
		got := arena.Get(offset, 64)
		require.Len(t, got, 64)
		for j, b := range got {
			require.Zero(t, b, "Alloc must return zero-initialized memory (alloc %d byte %d)", i, j)
		}
	}
}
