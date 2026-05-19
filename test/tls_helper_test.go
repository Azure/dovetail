// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testTLSMaterial holds paths to PEM files written under t.TempDir() and a
// ready-to-use *tls.Config for an etcd client.
type testTLSMaterial struct {
	caCertPath string
	caKeyPath  string
	srvCert    string
	srvKey     string
	clientTLS  *tls.Config
}

// testMTLSEnabled reports whether the multi-instance harness should bring up
// Dovetail with full mTLS (intra-cluster + etcd-facing). Gated by an opt-in
// environment variable so that the default make test-multi run stays
// plaintext and matches existing behavior.
func testMTLSEnabled() bool {
	return os.Getenv("DOVETAIL_TEST_MTLS") == "1"
}

// generateTestTLSMaterial creates a fresh in-memory CA plus a single server
// certificate and a single client certificate, writes them under t.TempDir(),
// and returns the file paths along with a tls.Config suitable for an etcd
// client. Both leaf certs cover localhost / 127.0.0.1 / ::1 so they can be
// reused across every in-process instance.
func generateTestTLSMaterial(t *testing.T) *testTLSMaterial {
	t.Helper()

	dir := t.TempDir()

	// CA
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	caTpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "dovetail-test-ca", Organization: []string{"Dovetail Test"}},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	caCertPath := filepath.Join(dir, "ca.crt")
	caKeyPath := filepath.Join(dir, "ca.key")
	writePEM(t, caCertPath, "CERTIFICATE", caDER, 0o644)
	caKeyDER, err := x509.MarshalPKCS8PrivateKey(caKey)
	require.NoError(t, err)
	writePEM(t, caKeyPath, "PRIVATE KEY", caKeyDER, 0o600)

	// Server cert (shared across all instances; SANs cover loopback).
	srvCertPath, srvKeyPath := issueLeaf(t, dir, "server", caCert, caKey, x509.ExtKeyUsageServerAuth, []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")})

	// Client cert.
	cliCertPath, cliKeyPath := issueLeaf(t, dir, "client", caCert, caKey, x509.ExtKeyUsageClientAuth, nil, nil)

	clientCert, err := tls.LoadX509KeyPair(cliCertPath, cliKeyPath)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	return &testTLSMaterial{
		caCertPath: caCertPath,
		caKeyPath:  caKeyPath,
		srvCert:    srvCertPath,
		srvKey:     srvKeyPath,
		clientTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			RootCAs:      pool,
			Certificates: []tls.Certificate{clientCert},
			ServerName:   "localhost",
		},
	}
}

func issueLeaf(t *testing.T, dir, name string, caCert *x509.Certificate, caKey *rsa.PrivateKey, eku x509.ExtKeyUsage, dnsNames []string, ips []net.IP) (string, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name, Organization: []string{"Dovetail Test"}},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, caCert, &key.PublicKey, caKey)
	require.NoError(t, err)

	certPath := filepath.Join(dir, name+".crt")
	keyPath := filepath.Join(dir, name+".key")
	writePEM(t, certPath, "CERTIFICATE", der, 0o644)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	writePEM(t, keyPath, "PRIVATE KEY", keyDER, 0o600)
	return certPath, keyPath
}

func writePEM(t *testing.T, path, blockType string, der []byte, mode os.FileMode) {
	t.Helper()
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	require.NoError(t, os.WriteFile(path, pemBytes, mode))
}
