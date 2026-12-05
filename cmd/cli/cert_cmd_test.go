package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCLICertGen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pki")
	runCertGen(context.Background(), []string{
		"-out-dir", dir,
		"-cn", "longbow.eks.local",
		"-dns", "localhost,longbow.eks.local",
		"-ip", "127.0.0.1",
		"-uri", "spiffe://eks.local/ns/default/sa/longbow",
		"-days", "7",
		"-key-type", "mldsa65",
	})
	require.FileExists(t, filepath.Join(dir, "ca.crt"))
	require.FileExists(t, filepath.Join(dir, "server.crt"))
	require.FileExists(t, filepath.Join(dir, "client.crt"))
}
