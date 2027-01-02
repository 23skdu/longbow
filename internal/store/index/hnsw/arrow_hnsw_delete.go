package hnsw

import (
	"context"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/RoaringBitmap/roaring/v2"
)

// tombstoneRepairEvery is the tombstone-count interval at which Delete
// schedules a background rewiring pass (RepairTombstones). Traversal through
// tombstones preserves connectivity but tombstoned hubs consume the visited
// budget, so churn-heavy indexes need periodic rewiring; triggering from
// Delete (rather than a perpetual ticker goroutine per index) bounds the
// work to indexes that actually accumulate tombstones.
const tombstoneRepairEvery = 1024

// Delete runs the delete operation.
func (h *ArrowHNSW) Delete(id uint32) error {
	h.deletedMu.Lock()
	if h.deleted == nil {
		h.deleted = roaring.New()
	}
	h.deleted.Add(id)
	card := h.deleted.GetCardinality()
	h.deletedMu.Unlock()
	h.locationStore.Delete(types.VectorID(id))
	if card >= tombstoneRepairEvery && card%tombstoneRepairEvery == 0 &&
		h.repairRunning.CompareAndSwap(false, true) {
		go func() {
			defer h.repairRunning.Store(false)
			h.RepairTombstones(context.Background(), 0)
		}()
	}
	return nil
}

// DeleteBatch runs the delete batch operation.
func (h *ArrowHNSW) DeleteBatch(ctx context.Context, ids []uint32) error {
	for _, id := range ids {
		if err := h.Delete(id); err != nil {
			return err
		}
	}
	return nil
}

// CleanupTombstones runs the cleanup tombstones operation.
func (h *ArrowHNSW) CleanupTombstones(threshold int) int {
	shouldReset := false
	totalPruned := 0
	for _, ts := range h.dataset.GetTombstones() {
		if ts == nil {
			continue
		}
		count := int(ts.Count()) // #nosec G115
		if count > threshold {
			shouldReset = true
			totalPruned = count
			break
		}
	}
	if shouldReset {
		h.dataset.ResetTombstones()
	}
	return totalPruned
}
