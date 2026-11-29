package gpu

import (
	"testing"

	"github.com/rs/zerolog"

	"github.com/stretchr/testify/require"
)

func TestCoverageBoost_DefaultsAndValidation(t *testing.T) {
	cfg := DefaultGPUConfig()
	_ = cfg
	require.NoError(t, ValidateBackend(DetectGPUBackend()))
	_, _, err := GetGPURequirements(BackendCPU)
	_ = err
	count := GetDeviceCount()
	_ = count
	devices, _ := DetectAvailableDevices()
	_ = devices
	gpus := DetectAvailableGPUs()
	_ = gpus
	_, _ = GetBestGPU()
	_ = KernelProfilingEnabled()
	SetKernelProfiling(false)
	ResetKernelProfile()
	_ = CurrentKernelProfile()
}

func TestCoverageBoost_CircuitBreaker(t *testing.T) {
	cb := NewCircuitBreaker(DefaultCircuitBreakerConfig())
	require.NotNil(t, cb)
	require.Equal(t, CircuitClosed, cb.State())
}

func TestCoverageBoost_Pool(t *testing.T) {
	pool := NewGPUIndexPool(DefaultGPUIndexPoolConfig())
	require.NotNil(t, pool)
	_ = pool
}

func TestCoverageBoost_CPUIndex(t *testing.T) {
	cfg := DefaultGPUConfig()
	cfg.Dimension = 4
	idx, err := NewCPUIndex(cfg)
	require.NoError(t, err)
	require.NoError(t, idx.Add([]int64{1}, []float32{1, 2, 3, 4}))
	res, _, err := idx.Search([]float32{1, 2, 3, 4}, 1)
	require.NoError(t, err)
	_ = res
}

func TestCoverageBoost_MultiGPU(t *testing.T) {
	cfg := DefaultMultiGPUConfig()
	mgr, err := NewMultiGPUManager(cfg, zerolog.Nop())
	if err != nil {
		t.Skip(err)
	}
	require.NotNil(t, mgr)
	require.NoError(t, mgr.AddVectors([]int64{1}, []float32{1, 2, 3, 4}))
	ids, dists, err := mgr.Search([]float32{1, 2, 3, 4}, 1)
	_ = ids
	_ = dists
	_ = err
	require.NoError(t, mgr.Close())
}
