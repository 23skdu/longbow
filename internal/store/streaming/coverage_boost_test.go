package streaming

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestCoverageBoost_WirePayload(t *testing.T) {
	payload := []byte(`{"id":"1"}`)
	encoded := EncodeWirePayload(42, payload)
	schemaID, hasHeader, got, err := DecodeWirePayload(encoded)
	require.NoError(t, err)
	require.True(t, hasHeader)
	require.Equal(t, uint32(42), schemaID)
	require.Equal(t, payload, got)

	schemaID, hasHeader, got, err = DecodeWirePayload(payload)
	require.NoError(t, err)
	require.False(t, hasHeader)
	require.Equal(t, uint32(0), schemaID)
	require.Equal(t, payload, got)

	_, _, _, err = DecodeWirePayload(nil)
	require.Error(t, err)
}

func TestCoverageBoost_SchemaRegistry(t *testing.T) {
	reg := NewSchemaRegistryClient("")
	id := reg.RegisterLocal("subject", RegisteredStreamSchema{ExpectedDim: 4})
	require.NotZero(t, id)
	schema, ok, err := reg.ResolveSchema(context.Background(), id, "")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 4, schema.ExpectedDim)

	err = ValidateStreamEvent(schema, &StreamVectorEvent{ID: "v1", Vector: []float32{1, 2, 3, 4}})
	require.NoError(t, err)
	err = ValidateStreamEvent(schema, &StreamVectorEvent{ID: "v2", Vector: []float32{1, 2, 3}})
	require.Error(t, err)
}

func TestCoverageBoost_BuildStreamArrowBatch(t *testing.T) {
	alloc := memory.NewGoAllocator()
	events := []StreamVectorEvent{
		{ID: "a", Vector: []float32{1, 2}, TimestampUnix: 10},
		{ID: "b", Vector: []float32{3, 4}, TimestampUnix: 20},
	}
	batch, err := BuildStreamArrowBatch(alloc, events)
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Equal(t, int64(2), batch.NumRows())
	batch.Release()
}

func TestCoverageBoost_FlightDataQueue(t *testing.T) {
	cfg := DefaultFlightDataQueueConfig()
	require.NoError(t, cfg.Validate())
	q := NewFlightDataQueue(cfg)
	chunk := &FlightDataChunk{DatasetName: "ds"}
	require.True(t, q.TryEnqueue(chunk))
	got, ok := q.Dequeue(context.Background())
	require.True(t, ok)
	require.Equal(t, "ds", got.DatasetName)
	q.Close()
}

func TestCoverageBoost_RecordBuilderPool(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	pool := NewRecordBuilderPool(schema)
	b := pool.Get()
	require.NotNil(t, b)
	pool.Put(b)
}

func TestCoverageBoost_SequenceDeduplicator(t *testing.T) {
	d := NewSequenceDeduplicator(2)
	require.True(t, d.CheckAndMark(1, 10, "k1"))
	require.False(t, d.CheckAndMark(1, 9, "k2"))
	require.True(t, d.CheckAndMark(1, 11, "k2"))
	require.False(t, d.CheckAndMark(1, 11, "k2"))
}

func TestCoverageBoost_StreamingParquetWriter(t *testing.T) {
	var buf bytes.Buffer
	w := NewStreamingParquetWriter(&buf)
	require.NoError(t, w.Close())
	require.NoError(t, w.WriteRaw([]byte("raw")))
}
