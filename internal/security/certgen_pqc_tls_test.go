package security

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCertGen_ECDSAAndMLDSA65(t *testing.T) {
	for _, kt := range []CertKeyType{CertKeyECDSAP384, CertKeyECDSAP256, CertKeyEd25519, CertKeyMLDSA65} {
		t.Run(string(kt), func(t *testing.T) {
			outDir := t.TempDir()
			bundle, err := GenerateCertBundle(outDir, CertSpec{
				CommonName: "longbow.test.local",
				DNSNames:   []string{"localhost", "longbow.test.local"},
				IPAddresses: []net.IP{
					net.ParseIP("127.0.0.1"),
				},
				URIStrings: []string{"spiffe://longbow.local/ns/prod/sa/writer"},
				ValidFor:   24 * time.Hour,
				KeyType:    kt,
			})
			require.NoError(t, err)
			require.FileExists(t, bundle.CACertFile)
			require.FileExists(t, bundle.ServerCertFile)
			require.FileExists(t, bundle.ClientCertFile)

			st, err := os.Stat(bundle.ServerKeyFile)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), st.Mode().Perm())

			// Verify reloader + mTLS handshake + PQ TLS 1.3 negotiation using generated bundle!
			srvCfg := TLSConfig{
				Enabled:           true,
				CertFile:          bundle.ServerCertFile,
				KeyFile:           bundle.ServerKeyFile,
				CAFile:            bundle.CACertFile,
				RequireClientCert: true,
				MinVersion:        "1.3",
				PQCStrict:         true,
			}
			require.NoError(t, srvCfg.Validate())

			reloader, err := NewCertReloader(srvCfg)
			require.NoError(t, err)
			defer reloader.Stop()

			serverTLS, err := reloader.BuildServerTLSConfig()
			require.NoError(t, err)

			ln, err := tls.Listen("tcp", "127.0.0.1:0", serverTLS)
			require.NoError(t, err)
			defer func() { _ = ln.Close() }()

			srv := &http.Server{
				ReadHeaderTimeout: 5 * time.Second,
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("pqc-mtls-ok"))
				}),
			}
			go func() { _ = srv.Serve(ln) }()
			defer func() { _ = srv.Close() }()

			cliCfg := TLSConfig{
				Enabled:    true,
				CertFile:   bundle.ClientCertFile,
				KeyFile:    bundle.ClientKeyFile,
				CAFile:     bundle.CACertFile,
				ServerName: "localhost",
				MinVersion: "1.3",
				PQCStrict:  true,
			}
			clientTLS, err := BuildClientTLSConfig(cliCfg)
			require.NoError(t, err)

			hc := &http.Client{
				Transport: &http.Transport{TLSClientConfig: clientTLS},
				Timeout:   5 * time.Second,
			}
			resp, err := hc.Get("https://" + ln.Addr().String())
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, "pqc-mtls-ok", string(body))
		})
	}
}

func TestTLSPQCStrictRejectsClassicalFallbackAndDowngrade(t *testing.T) {
	// Validation must reject pqc_strict paired with TLS 1.2.
	require.Error(t, TLSConfig{
		Enabled:    true,
		CertFile:   "/tmp/a.crt",
		KeyFile:    "/tmp/a.key",
		MinVersion: "1.2",
		PQCStrict:  true,
	}.Validate())

	outDir := t.TempDir()
	bundle, err := GenerateCertBundle(outDir, CertSpec{KeyType: CertKeyECDSAP384, ValidFor: time.Hour})
	require.NoError(t, err)

	srvCfg := TLSConfig{
		Enabled:    true,
		CertFile:   bundle.ServerCertFile,
		KeyFile:    bundle.ServerKeyFile,
		CAFile:     bundle.CACertFile,
		MinVersion: "1.3",
		PQCStrict:  true,
	}
	reloader, err := NewCertReloader(srvCfg)
	require.NoError(t, err)
	defer reloader.Stop()

	serverTLS, err := reloader.BuildServerTLSConfig()
	require.NoError(t, err)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverTLS)
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	srv := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		Handler:           http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	caPEM, err := os.ReadFile(bundle.CACertFile)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))

	// A classical-only client offering only X25519 / P-256 must fail against PQCStrict server.
	classicalClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:          pool,
				ServerName:       "localhost",
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256},
			},
		},
		Timeout: 5 * time.Second,
	}
	_, err = classicalClient.Get("https://" + ln.Addr().String())
	require.Error(t, err)

	// Confirm gRPC server + client option wiring works with PQCStrict.
	srvOpt, err := reloader.GRPCServerOption()
	require.NoError(t, err)
	grpcSrv := grpc.NewServer(srvOpt)
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = grpcSrv.Serve(grpcLn) }()
	defer grpcSrv.Stop()

	dialOpt, err := GRPCDialOption(TLSConfig{
		Enabled:    true,
		CAFile:     bundle.CACertFile,
		ServerName: "localhost",
		PQCStrict:  true,
	})
	require.NoError(t, err)
	conn, err := grpc.NewClient(grpcLn.Addr().String(), dialOpt)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	err = conn.Invoke(context.Background(), "/test.Svc/Ping", nil, nil)
	require.Error(t, err)
	// Connection succeeded over PQ TLS and reached gRPC unimplemented handler (not TLS transport error!).
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

func TestCertGenZeroize(t *testing.T) {
	ca, err := GenerateCA(CertSpec{CommonName: "zero-test"})
	require.NoError(t, err)
	require.NotEmpty(t, ca.KeyPEM)
	ca.Zeroize()
	require.Nil(t, ca.KeyPEM)
}

func FuzzNormalizeCertKeyType(f *testing.F) {
	f.Add("ecdsa-p384")
	f.Add("mldsa65")
	f.Add("unknown")
	f.Fuzz(func(t *testing.T, s string) {
		_, _ = NormalizeCertKeyType(s)
	})
}

var _ = httptest.NewServer
var _ = rand.Reader
