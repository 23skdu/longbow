package engine

// Roadmap P0-2 (compaction correctness): Compact previously re-sorted batches
// hot-first and rebuilt PrimaryIndex locations from new row indexes (wrong
// for squashed batches), never updated Numeric/Uint64PrimaryIndex, and its
// filterArray fallback returned one contiguous slice — silently keeping
// deleted rows for every column type without a fast case (float64, int32).

import (
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompact_SquashRemapsAllPrimaryIndexes(t *testing.T) {
	pool := memory.NewGoAllocator()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "val", Type: arrow.PrimitiveTypes.Float64},
		{Name: "code", Type: arrow.PrimitiveTypes.Int32},
	}, nil)

	idB := array.NewInt64Builder(pool)
	defer idB.Release()
	valB := array.NewFloat64Builder(pool)
	defer valB.Release()
	codeB := array.NewInt32Builder(pool)
	defer codeB.Release()
	for i := 0; i < 5; i++ {
		idB.Append(int64(10 + i))
		valB.Append(float64(i) + 0.5)
		codeB.Append(int32(100 + i))
	}
	rec := array.NewRecordBatch(schema, []arrow.Array{
		idB.NewArray(), valB.NewArray(), codeB.NewArray(),
	}, 5)
	defer rec.Release()
	rec.Retain() // Compact releases its reference during the swap

	tomb := types.NewBitset()
	tomb.Set(1)
	tomb.Set(3)

	tracker := NewFragmentationTracker()
	tracker.SetBatchSize(0, 5)
	tracker.RecordDeletion(0)
	tracker.RecordDeletion(0)

	d := &Dataset{
		Name:                 "compact-test",
		Records:              NewLockFreeSliceFrom([]arrow.RecordBatch{rec}),
		Tombstones:           map[int]*types.Bitset{0: tomb},
		PrimaryIndex:         map[string]RowLocation{},
		NumericPrimaryIndex:  map[int64]RowLocation{},
		Uint64PrimaryIndex:   map[uint64]RowLocation{},
		fragmentationTracker: tracker,
	}
	for i := 0; i < 5; i++ {
		d.PrimaryIndex[string(rune('a'+i))] = RowLocation{BatchIdx: 0, RowIdx: i}
		d.NumericPrimaryIndex[int64(10+i)] = RowLocation{BatchIdx: 0, RowIdx: i}
		d.Uint64PrimaryIndex[uint64(10+i)] = RowLocation{BatchIdx: 0, RowIdx: i}
	}

	require.NoError(t, d.Compact(nil, nil))

	records := d.Records.Read()
	require.Len(t, records, 1)
	out := records[0]
	defer out.Release()
	require.EqualValues(t, 3, out.NumRows(), "squashed batch must drop tombstoned rows")

	vals := out.Column(1).(*array.Float64)
	assert.Equal(t, []float64{0.5, 2.5, 4.5}, vals.Float64Values(),
		"float64 column must keep exactly the untombstoned rows (old fallback kept deleted rows)")

	codes := out.Column(2).(*array.Int32)
	assert.Equal(t, []int32{100, 102, 104}, codes.Int32Values(),
		"int32 column (generic fallback) must keep exactly the untombstoned rows")

	// Survivors remapped in every primary index; deleted ids removed everywhere.
	assert.Equal(t, RowLocation{BatchIdx: 0, RowIdx: 1}, d.NumericPrimaryIndex[12])
	assert.Equal(t, RowLocation{BatchIdx: 0, RowIdx: 2}, d.NumericPrimaryIndex[14])
	assert.Equal(t, RowLocation{BatchIdx: 0, RowIdx: 2}, d.Uint64PrimaryIndex[14])
	assert.Equal(t, RowLocation{BatchIdx: 0, RowIdx: 2}, d.PrimaryIndex["e"])
	_, ok := d.NumericPrimaryIndex[11]
	assert.False(t, ok, "deleted numeric id must be removed")
	_, ok = d.Uint64PrimaryIndex[13]
	assert.False(t, ok, "deleted uint64 id must be removed")
}
