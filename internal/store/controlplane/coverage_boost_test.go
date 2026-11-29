package controlplane

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCoverageBoost_ChecksumHelpers(t *testing.T) {
	ev := ReplicationEvent{Dataset: "ds", ID: "k", Op: "upsert", Vector: []float32{1, 2}}
	ev.Checksum = ComputeReplicationChecksum(ev)
	require.NotEmpty(t, ev.Checksum)
	require.True(t, VerifyReplicationChecksum(ev))
	ev.ID = "x"
	require.False(t, VerifyReplicationChecksum(ev))
}

func TestCoverageBoost_DefaultSLAPolicy(t *testing.T) {
	for _, tier := range []CloudTier{CloudTierServerless, CloudTierDedicated, CloudTierEnterprise} {
		p := DefaultSLAPolicy(tier)
		require.NotZero(t, p)
	}
}
