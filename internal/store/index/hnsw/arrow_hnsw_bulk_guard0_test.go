package hnsw

// Roadmap P0 (bulk-graph quality): the bulk P3 inbound-edge rescue and the
// chain link must not depend on InboundEdgeGuardEnabled. Helm ships the guard
// off (LONGBOW_HNSW_INBOUND_GUARD=0 in helm/longbow/values.yaml), which
// previously disabled the P3 rescue in exactly the deployments that needed it.
// This test pins reachability with the guard off — the Helm configuration —
// which no earlier test exercised (they all ran with the code default, on).

import (
	"testing"

	"github.com/23skdu/longbow/internal/store/types"
)

func TestBulkInsert_UnorderedReachableWithInboundGuardOff(t *testing.T) {
	prev := InboundEdgeGuardEnabled
	InboundEdgeGuardEnabled = false
	t.Cleanup(func() { InboundEdgeGuardEnabled = prev })

	n, dims, batch := 20_000, 128, 10_000
	if raceEnabled {
		n, batch = 1_000, 500
	} else if testing.Short() {
		n, batch = 2_000, 1_000
	}

	rec, _ := shuffledCorpus(t, n, dims, seedFromEnv(99))
	defer rec.Release()

	idx := buildThroughBulk(t, rec, n, batch, chainLinkTestConfig(types.VectorTypeFloat32, dims))
	reach := layer0Reachable(t, idx)
	t.Logf("GUARD_OFF n=%d reachable=%d/%d (%.1f%%)", n, reach, n, 100*float64(reach)/float64(n))
	if reach < n*99/100 {
		t.Errorf("only %d of %d nodes reachable at layer 0 with LONGBOW_HNSW_INBOUND_GUARD=0; "+
			"bulk P3 rescue and chain links must be independent of the pruning guard", reach, n)
	}
}
