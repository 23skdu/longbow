package storage

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// TestSnapshotTicker_PeriodicSnapshotsRun pins roadmap P0-2 behaviour:
// SnapshotInterval was plumbed into StorageConfig and never read, so
// snapshots only happened on graceful shutdown. With a snapshot func
// registered, ticks must fire periodically and stop on Close.
func TestSnapshotTicker_PeriodicSnapshotsRun(t *testing.T) {
	engine, err := NewStorageEngine(StorageConfig{
		DataPath:         t.TempDir(),
		SnapshotInterval: 20 * time.Millisecond,
	}, memory.NewGoAllocator())
	require.NoError(t, err)

	var calls atomic.Int64
	engine.SetSnapshotFunc(func() error {
		calls.Add(1)
		return nil
	})

	require.Eventually(t, func() bool {
		return calls.Load() >= 2
	}, 2*time.Second, 5*time.Millisecond, "expected periodic snapshot ticks")

	require.NoError(t, engine.Close())
	stopped := calls.Load()
	time.Sleep(80 * time.Millisecond)
	require.Equal(t, stopped, calls.Load(), "snapshot ticker must stop on Close")
}

// TestSnapshotTicker_ErrorSurfacedNotFatal: a failing snapshot callback must
// be logged and the ticker must keep running (and Close must still work).
func TestSnapshotTicker_ErrorSurfacedNotFatal(t *testing.T) {
	engine, err := NewStorageEngine(StorageConfig{
		DataPath:         t.TempDir(),
		SnapshotInterval: 15 * time.Millisecond,
	}, memory.NewGoAllocator())
	require.NoError(t, err)

	var calls atomic.Int64
	engine.SetSnapshotFunc(func() error {
		calls.Add(1)
		return errors.New("boom")
	})

	require.Eventually(t, func() bool {
		return calls.Load() >= 2
	}, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, engine.Close())
}

// TestSnapshotTicker_DisabledWithoutInterval: no interval means no ticker
// goroutine and no calls, even with a func registered.
func TestSnapshotTicker_DisabledWithoutInterval(t *testing.T) {
	engine, err := NewStorageEngine(StorageConfig{
		DataPath: t.TempDir(),
	}, memory.NewGoAllocator())
	require.NoError(t, err)

	var calls atomic.Int64
	engine.SetSnapshotFunc(func() error {
		calls.Add(1)
		return nil
	})

	time.Sleep(60 * time.Millisecond)
	require.Equal(t, int64(0), calls.Load())
	require.NoError(t, engine.Close())
}
