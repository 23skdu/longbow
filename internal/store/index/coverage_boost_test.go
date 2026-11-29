package index

import (
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
	"github.com/stretchr/testify/require"
)

func TestCoverageBoost_IndexFactory(t *testing.T) {
	f := NewIndexFactory()
	typesList := f.ListTypes()
	require.NotEmpty(t, typesList)

	cfg := types.IndexConfig{Type: IndexTypeHNSW, Dimension: 4}
	idx, err := f.Create(cfg)
	require.NoError(t, err)
	require.NotNil(t, idx)

	_, err = f.Create(types.IndexConfig{Type: "unknown", Dimension: 4})
	require.Error(t, err)

	f.Register(IndexTypeHNSW, func(cfg types.IndexConfig) (types.PluggableVectorIndex, error) {
		return nil, nil
	})
}
