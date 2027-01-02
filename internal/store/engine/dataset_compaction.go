package engine

import (
	"context"

	"github.com/23skdu/longbow/internal/store/types"

	"github.com/23skdu/longbow/internal/metrics"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Compact performs fragmentation-aware compaction on the dataset.
// It prioritizes hot batches and squashes fragmented ones.
// This implementation is asynchronous and non-blocking for the majority of its execution.
func (d *Dataset) Compact(fragmentedIdxs, hotIdxs []int) error {
	// 1. Snapshot current state for background processing
	d.dataMu.RLock()
	if len(d.Records.Read()) == 0 {
		d.dataMu.RUnlock()
		return nil
	}
	oldRecords := make([]arrow.RecordBatch, len(d.Records.Read()))
	for i, r := range d.Records.Read() {
		r.Retain()
		oldRecords[i] = r
	}
	oldTombstones := d.GetTombstones()
	// Copy PrimaryIndex for mapping discovery
	primarySnapshot := make(map[string]RowLocation)
	for id, loc := range d.PrimaryIndex {
		primarySnapshot[id] = loc
	}
	numericSnapshot := make(map[int64]RowLocation, len(d.NumericPrimaryIndex))
	for id, loc := range d.NumericPrimaryIndex {
		numericSnapshot[id] = loc
	}
	uint64Snapshot := make(map[uint64]RowLocation, len(d.Uint64PrimaryIndex))
	for id, loc := range d.Uint64PrimaryIndex {
		uint64Snapshot[id] = loc
	}
	d.dataMu.RUnlock()

	defer func() {
		for _, r := range oldRecords {
			r.Release()
		}
	}()

	// 2. Identify strategy (in background)
	type batchInfo struct {
		idx   int
		hits  int64
		ratio float64
	}
	infos := make([]batchInfo, len(oldRecords))
	for i := range oldRecords {
		hits := int64(0)
		ratio := 0.0
		if d.fragmentationTracker != nil {
			f := d.fragmentationTracker.getOrCreateBatch(i)
			hits = f.hits.Load()
			ratio = d.fragmentationTracker.getDensityLocked(i)
		}
		infos[i] = batchInfo{idx: i, hits: hits, ratio: ratio}
	}

	// Batches keep their original positions. A previous version re-sorted
	// batches hot-first here; the swap-phase remap then had to invert the
	// permutation and used new row indexes to look up old locations, which
	// corrupted PrimaryIndex for squashed batches (and never touched the
	// numeric indexes at all). Squashing in place needs no permutation:
	// newBatchIdx == oldBatchIdx for every batch.

	// 3. Build new state (heavy lifting outside lock)
	newRecords := make([]arrow.RecordBatch, 0, len(oldRecords))
	newTombstones := make(map[int]*types.Bitset)
	indexMapping := make(map[uint32]any)

	oldToNewBatchIdx := make(map[int]int)
	for i, info := range infos {
		oldToNewBatchIdx[info.idx] = i
	}

	reversePrimary := make(map[Location]string)
	for id, loc := range primarySnapshot {
		reversePrimary[Location{BatchIdx: loc.BatchIdx, RowIdx: loc.RowIdx}] = id
	}
	reverseNumeric := make(map[Location]int64, len(numericSnapshot))
	for id, loc := range numericSnapshot {
		reverseNumeric[Location{BatchIdx: loc.BatchIdx, RowIdx: loc.RowIdx}] = id
	}
	reverseUint64 := make(map[Location]uint64, len(uint64Snapshot))
	for id, loc := range uint64Snapshot {
		reverseUint64[Location{BatchIdx: loc.BatchIdx, RowIdx: loc.RowIdx}] = id
	}

	// Location updates are recorded against OLD locations during the build
	// phase (when both sides of the mapping are known) and applied verbatim
	// at swap time — for all three primary indexes, not just the string one.
	primaryUpdates := make(map[string]RowLocation)
	numericUpdates := make(map[int64]RowLocation)
	uint64Updates := make(map[uint64]RowLocation)
	recordLocation := func(oldLoc, newLoc Location) {
		if id, ok := reversePrimary[oldLoc]; ok {
			primaryUpdates[id] = RowLocation{BatchIdx: newLoc.BatchIdx, RowIdx: newLoc.RowIdx}
		}
		if id, ok := reverseNumeric[oldLoc]; ok {
			numericUpdates[id] = RowLocation{BatchIdx: newLoc.BatchIdx, RowIdx: newLoc.RowIdx}
		}
		if id, ok := reverseUint64[oldLoc]; ok {
			uint64Updates[id] = RowLocation{BatchIdx: newLoc.BatchIdx, RowIdx: newLoc.RowIdx}
		}
		if d.Index != nil {
			if vid, ok := d.Index.GetVectorID(oldLoc); ok {
				indexMapping[vid] = newLoc
			}
		}
	}

	for newBatchIdx, info := range infos {
		oldBatchIdx := info.idx
		rec := oldRecords[oldBatchIdx]
		tombstones := oldTombstones[oldBatchIdx]

		if info.ratio > 0.1 && tombstones != nil && tombstones.Count() > 0 {
			newRec, rowMapping := d.squashBatch(rec, tombstones)
			newRecords = append(newRecords, newRec)

			for oldRow, newRow := range rowMapping {
				if newRow == -1 {
					continue
				}
				recordLocation(
					Location{BatchIdx: oldBatchIdx, RowIdx: oldRow},
					Location{BatchIdx: newBatchIdx, RowIdx: newRow},
				)
			}
		} else {
			rec.Retain()
			newRecords = append(newRecords, rec)
			if tombstones != nil {
				newTombstones[newBatchIdx] = tombstones
			}
			for row := 0; row < int(rec.NumRows()); row++ {
				recordLocation(
					Location{BatchIdx: oldBatchIdx, RowIdx: row},
					Location{BatchIdx: newBatchIdx, RowIdx: row},
				)
			}
		}
	}

	// 4. Atomic Swap (Short Lock)
	d.dataMu.Lock()
	defer d.dataMu.Unlock()

	// Handle records added during compaction
	currentRecords := d.Records.Read()
	addedDuring := currentRecords[len(oldRecords):]

	// Release old records that were part of compaction
	for _, r := range currentRecords[:len(oldRecords)] {
		r.Release()
	}

	finalRecords := append(newRecords, addedDuring...)
	d.replaceRecords(finalRecords)
	d.replaceTombstones(newTombstones)

	// Apply the location updates recorded during the build phase, to all
	// three primary indexes.
	for id, loc := range primaryUpdates {
		d.PrimaryIndex[id] = loc
	}
	for id, loc := range numericUpdates {
		d.NumericPrimaryIndex[id] = loc
	}
	for id, loc := range uint64Updates {
		d.Uint64PrimaryIndex[id] = loc
	}

	// Remove deleted IDs from all primary indexes (squashed rows are gone).
	for oldBatchIdx, ts := range oldTombstones {
		if ts == nil {
			continue
		}
		newBatchIdx, ok := oldToNewBatchIdx[oldBatchIdx]
		if !ok {
			continue
		}

		if infos[newBatchIdx].ratio > 0.1 {
			for row := 0; row < int(oldRecords[oldBatchIdx].NumRows()); row++ {
				if ts.Contains(row) {
					oldLoc := Location{BatchIdx: oldBatchIdx, RowIdx: row}
					if id, ok := reversePrimary[oldLoc]; ok {
						delete(d.PrimaryIndex, id)
					}
					if id, ok := reverseNumeric[oldLoc]; ok {
						delete(d.NumericPrimaryIndex, id)
					}
					if id, ok := reverseUint64[oldLoc]; ok {
						delete(d.Uint64PrimaryIndex, id)
					}
				}
			}
		}
	}

	if d.fragmentationTracker != nil {
		d.fragmentationTracker.ResetAll()
	}

	if d.Index != nil {
		if err := d.Index.RemapLocations(context.Background(), indexMapping); err != nil {
			return err
		}
	}

	metrics.CompactionRunsTotal.WithLabelValues(d.Name).Inc()
	return nil
}

// squashBatch creates a new RecordBatch by removing rows marked in the bitset.
// It returns the new batch and a mapping of oldRowIdx -> newRowIdx.
func (d *Dataset) squashBatch(rec arrow.RecordBatch, tombstones *types.Bitset) (arrow.RecordBatch, map[int]int) {
	numRows := int(rec.NumRows())
	keepRows := []int{}
	mapping := make(map[int]int)

	for i := 0; i < numRows; i++ {
		if tombstones == nil || !tombstones.Contains(i) {
			mapping[i] = len(keepRows)
			keepRows = append(keepRows, i)
		} else {
			mapping[i] = -1 // Deleted
		}
	}

	if len(keepRows) == numRows {
		rec.Retain()
		return rec, mapping
	}

	// Build new columns
	newCols := make([]arrow.Array, rec.NumCols())
	pool := memory.NewGoAllocator()

	for i := 0; i < int(rec.NumCols()); i++ {
		col := rec.Column(i)
		newCols[i] = d.filterArray(col, keepRows, pool)
	}

	newRec := array.NewRecordBatch(rec.Schema(), newCols, int64(len(keepRows)))
	for _, col := range newCols {
		col.Release()
	}

	return newRec, mapping
}

func (d *Dataset) filterArray(arr arrow.Array, indices []int, pool memory.Allocator) arrow.Array {
	switch a := arr.(type) {
	case *array.Float32:
		b := array.NewFloat32Builder(pool)
		defer b.Release()
		for _, idx := range indices {
			if a.IsNull(idx) {
				b.AppendNull()
			} else {
				b.Append(a.Value(idx))
			}
		}
		return b.NewArray()
	case *array.Uint32:
		b := array.NewUint32Builder(pool)
		defer b.Release()
		for _, idx := range indices {
			if a.IsNull(idx) {
				b.AppendNull()
			} else {
				b.Append(a.Value(idx))
			}
		}
		return b.NewArray()
	case *array.Int64:
		b := array.NewInt64Builder(pool)
		defer b.Release()
		for _, idx := range indices {
			if a.IsNull(idx) {
				b.AppendNull()
			} else {
				b.Append(a.Value(idx))
			}
		}
		return b.NewArray()
	case *array.String:
		b := array.NewStringBuilder(pool)
		defer b.Release()
		for _, idx := range indices {
			if a.IsNull(idx) {
				b.AppendNull()
			} else {
				b.Append(a.Value(idx))
			}
		}
		return b.NewArray()
	}

	// Generic fallback for every other type (Float64 vector columns, nested
	// types, ...): slice each kept row and concatenate. The previous
	// fallback returned one contiguous slice from the first to the last kept
	// index, silently including deleted rows between them.
	if len(indices) == 0 {
		return array.NewSlice(arr, 0, 0)
	}
	slices := make([]arrow.Array, len(indices))
	for i, idx := range indices {
		slices[i] = array.NewSlice(arr, int64(idx), int64(idx)+1)
	}
	defer func() {
		for _, s := range slices {
			s.Release()
		}
	}()
	out, err := array.Concatenate(slices, pool)
	if err != nil {
		// Concatenate only fails on type mismatch, which cannot happen for
		// slices of one array; fall back to an empty slice rather than
		// corrupt rows if it ever does.
		return array.NewSlice(arr, 0, 0)
	}
	return out
}
