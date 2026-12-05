// alias-only: not re-exported
package controlplane

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

func legacyComputeReplicationSHA256(ev ReplicationEvent) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%d|%s|%s|%s|%d",
		ev.ClusterID, ev.SourceRegion, ev.LSN, ev.Dataset, ev.Op, ev.ID, len(ev.Vector))
	for _, v := range ev.Vector {
		_, _ = fmt.Fprintf(h, "|%.6g", v)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeReplicationChecksum exposes the replication checksum helper to host
// packages that need to validate event payloads in white-box tests.
func ComputeReplicationChecksum(ev ReplicationEvent) string {
	return computeReplicationChecksum(ev)
}

// VerifyReplicationChecksum exposes replication checksum verification to host
// packages that need to validate event payloads in white-box tests.
func VerifyReplicationChecksum(ev ReplicationEvent) bool {
	return verifyReplicationChecksum(ev)
}
