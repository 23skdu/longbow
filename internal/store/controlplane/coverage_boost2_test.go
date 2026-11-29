package controlplane

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type mockHost struct{}

func (mockHost) GetCloudControlPlane() *CloudControlPlane                       { return nil }
func (mockHost) DeleteVectorByID(ctx context.Context, dataset, id string) error { return nil }
func (mockHost) UpsertStreamEvents(ctx context.Context, dataset string, events []StreamVectorEvent) (int, error) {
	return len(events), nil
}

func TestCoverageBoost_CloudControlPlane(t *testing.T) {
	cp := NewCloudControlPlane(mockHost{})
	cluster, err := cp.CreateCluster(CreateCloudClusterRequest{
		Name:          "c1",
		Tier:          CloudTierServerless,
		PrimaryRegion: "us-east-1",
		Nodes:         1,
	})
	require.NoError(t, err)
	require.NotNil(t, cluster)

	got, ok := cp.GetCluster(cluster.ID)
	require.True(t, ok)
	require.Equal(t, cluster.ID, got.ID)

	list := cp.ListClusters("")
	require.Len(t, list, 1)

	scaled, err := cp.ScaleCluster(cluster.ID, 2, CloudTierDedicated)
	require.NoError(t, err)
	require.Equal(t, 2, scaled.Nodes)

	rep, err := cp.EvaluateSLA(cluster.ID, 5.0)
	require.NoError(t, err)
	require.NotNil(t, rep)

	err = cp.DeleteCluster(cluster.ID)
	require.NoError(t, err)
	_, ok = cp.GetCluster(cluster.ID)
	require.False(t, ok)
}
