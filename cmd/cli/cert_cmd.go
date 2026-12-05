package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/23skdu/longbow/internal/security"
)

func runCertGen(_ context.Context, args []string) {
	fs := flag.NewFlagSet("cert-gen", flag.ExitOnError)
	outDir := fs.String("out-dir", "./certs", "Output directory for CA, server, and client PEM files")
	cn := fs.String("cn", "localhost", "CommonName for generated server certificate")
	org := fs.String("org", "Longbow", "Organization subject attribute")
	dnsCSV := fs.String("dns", "localhost,*.longbow.svc.cluster.local", "Comma-separated DNS SAN entries")
	ipCSV := fs.String("ip", "127.0.0.1,::1", "Comma-separated IP SAN entries")
	uriCSV := fs.String("uri", "", "Comma-separated URI SAN entries (e.g. SPIFFE IDs)")
	days := fs.Int("days", 90, "Certificate validity period in days")
	keyTypeStr := fs.String("key-type", string(security.CertKeyECDSAP384), "Key algorithm: ecdsa-p384, ecdsa-p256, ed25519, mldsa65, mldsa87")
	_ = fs.Parse(args)

	kt, err := security.NormalizeCertKeyType(*keyTypeStr)
	if err != nil {
		log.Fatalf("cert-gen: %v", err)
	}

	var dnsNames []string
	for _, s := range strings.Split(*dnsCSV, ",") {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			dnsNames = append(dnsNames, trimmed)
		}
	}
	var ips []net.IP
	for _, s := range strings.Split(*ipCSV, ",") {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			ip := net.ParseIP(trimmed)
			if ip == nil {
				log.Fatalf("cert-gen: invalid IP SAN %q", trimmed)
			}
			ips = append(ips, ip)
		}
	}
	var uris []string
	for _, s := range strings.Split(*uriCSV, ",") {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			uris = append(uris, trimmed)
		}
	}

	paths, err := security.GenerateCertBundle(*outDir, security.CertSpec{
		CommonName:   *cn,
		Organization: []string{*org},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
		URIStrings:   uris,
		ValidFor:     time.Duration(*days) * 24 * time.Hour,
		KeyType:      kt,
	})
	if err != nil {
		log.Fatalf("cert-gen failed: %v", err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(paths); err != nil { // #nosec G117 -- CertBundlePaths contains only PEM file paths, never key material
		fmt.Printf("Generated %s certificates in %s\n", kt, paths.Dir)
	}
}
