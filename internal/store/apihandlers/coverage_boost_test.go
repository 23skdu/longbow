package apihandlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestCoverageBoost_WebSocketOriginAndCredentials(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	require.True(t, websocketOriginAllowed(req))

	req.Header.Set("Origin", "http://evil.com")
	require.False(t, websocketOriginAllowed(req))

	req2 := httptest.NewRequest(http.MethodGet, "http://example.com/ws?access_token=tok&namespace=ns&dataset=ds", nil)
	token, namespace, dataset := websocketCredentials(req2)
	require.Equal(t, "tok", token)
	require.Equal(t, "ns", namespace)
	require.Equal(t, "ds", dataset)
}

func TestCoverageBoost_WSConnectionPool(t *testing.T) {
	pool := NewWSConnectionPool(2, time.Second)
	conn := NewTestWSConnection("c1")
	require.NoError(t, pool.Add(conn))
	got, ok := pool.Get("c1")
	require.True(t, ok)
	require.Equal(t, conn, got)
	require.Equal(t, 1, pool.Len())
	pool.Remove("c1")
	require.Equal(t, 0, pool.Len())
	pool.Close()
}

func TestCoverageBoost_WebSocketServer(t *testing.T) {
	server := NewWebSocketServer(zerolog.Nop(), nil)
	require.NotNil(t, server)
	state := InspectWebSocketServer(server)
	_ = state
}

func TestCoverageBoost_GRPCConfig(t *testing.T) {
	cfg := DefaultGRPCConfig()
	require.NoError(t, cfg.Validate())
	opts := cfg.BuildServerOptions()
	require.NotEmpty(t, opts)
	clientOpts := cfg.BuildClientOptions()
	require.NotEmpty(t, clientOpts)
	cfg2 := cfg
	cfg2.MaxConcurrentStreams = 0
	require.Error(t, cfg2.Validate())
	_ = cfg.ServerKeepaliveParams()
	_ = cfg.ServerEnforcementPolicy()
	_ = cfg.ClientKeepaliveParams()
	cfg.ApplyPolicy()
	_ = cfg.String()
}

func TestCoverageBoost_ParseNamespacedPath(t *testing.T) {
	ns, ds := parseNamespacedPath("team/demo")
	require.Equal(t, "team", ns)
	require.Equal(t, "demo", ds)
}
