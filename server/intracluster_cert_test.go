// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeTestCA generates an in-memory RSA-2048 CA, writes the certificate and
// PKCS8 private key to files in dir, and returns their paths. It is local to
// this test file to avoid coupling server tests to cmd/dovetail-ctl.
func writeTestCA(t *testing.T, dir string) (caFile, caKeyFile string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	caFile = filepath.Join(dir, "ca.crt")
	caKeyFile = filepath.Join(dir, "ca.key")

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	require.NoError(t, os.WriteFile(caFile, certPEM, 0o600))

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	require.NoError(t, os.WriteFile(caKeyFile, keyPEM, 0o600))

	return caFile, caKeyFile
}

func TestIntraClusterCertIssuer_InitialIssuance(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, caKeyFile := writeTestCA(t, dir)

	sans := intraClusterSANs{
		CommonName: "dovetail-node-1",
		DNSNames:   []string{"dovetail-node-1", "localhost"},
		IPs:        []net.IP{net.ParseIP("127.0.0.1")},
	}
	issuer, err := newIntraClusterCertIssuer(caFile, caKeyFile, sans)
	require.NoError(t, err)
	require.NotNil(t, issuer)

	cert := issuer.Certificate()
	require.NotNil(t, cert)
	require.NotNil(t, cert.Leaf)
	require.NotNil(t, cert.PrivateKey)

	leaf := cert.Leaf
	assert.Equal(t, "dovetail-node-1", leaf.Subject.CommonName)
	assert.ElementsMatch(t, []string{"dovetail-node-1", "localhost"}, leaf.DNSNames)
	require.Len(t, leaf.IPAddresses, 1)
	assert.True(t, leaf.IPAddresses[0].Equal(net.ParseIP("127.0.0.1")))

	// Lifetime is approximately the configured value (allow generous slack
	// for slow CI runs).
	gotLifetime := leaf.NotAfter.Sub(leaf.NotBefore)
	assert.InDelta(t, float64(intraClusterLeafLifetime+time.Minute), float64(gotLifetime), float64(2*time.Minute))

	// Leaf chains up to the CA we wrote.
	caPEM, err := os.ReadFile(caFile)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))
	_, err = leaf.Verify(x509.VerifyOptions{
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	})
	assert.NoError(t, err)
}

func TestIntraClusterCertIssuer_Reissue_RotatesLeaf(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, caKeyFile := writeTestCA(t, dir)

	issuer, err := newIntraClusterCertIssuer(caFile, caKeyFile, intraClusterSANs{CommonName: "node-a"})
	require.NoError(t, err)

	first := issuer.Certificate()
	require.NotNil(t, first)
	require.NoError(t, issuer.issue())
	second := issuer.Certificate()
	require.NotNil(t, second)

	assert.NotEqual(t, first.Leaf.SerialNumber.String(), second.Leaf.SerialNumber.String(),
		"reissue should produce a fresh serial number")
}

func TestIntraClusterCertIssuer_NextRenewIn(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, caKeyFile := writeTestCA(t, dir)

	issuer, err := newIntraClusterCertIssuer(caFile, caKeyFile, intraClusterSANs{CommonName: "node-a"})
	require.NoError(t, err)

	// Fresh leaf: next renewal should be roughly (lifetime - renewBefore).
	wait := issuer.nextRenewIn()
	expected := intraClusterLeafLifetime - intraClusterRenewBefore
	assert.InDelta(t, float64(expected), float64(wait), float64(2*time.Minute))

	// Simulate "now" past the renew deadline: nextRenewIn should clamp to
	// the minimum wait.
	cert := issuer.Certificate()
	issuer.now = func() time.Time { return cert.Leaf.NotAfter }
	assert.Equal(t, intraClusterRenewMinWait, issuer.nextRenewIn())
}

func TestIntraClusterCertIssuer_RenewLoopShutsDownOnContextCancel(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, caKeyFile := writeTestCA(t, dir)

	issuer, err := newIntraClusterCertIssuer(caFile, caKeyFile, intraClusterSANs{CommonName: "node-a"})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	issuer.Start(ctx, &wg)

	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("renewal goroutine did not exit within 5s of context cancel")
	}
}

func TestIntraClusterCertIssuer_MissingInputs(t *testing.T) {
	t.Parallel()

	_, err := newIntraClusterCertIssuer("", "anything", intraClusterSANs{CommonName: "x"})
	require.Error(t, err)

	_, err = newIntraClusterCertIssuer("anything", "", intraClusterSANs{CommonName: "x"})
	require.Error(t, err)
}

func TestIntraClusterCertIssuer_BadCAKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, _ := writeTestCA(t, dir)

	// Point at a key file that does not exist.
	_, err := newIntraClusterCertIssuer(caFile, filepath.Join(dir, "nope.key"), intraClusterSANs{CommonName: "x"})
	require.Error(t, err)

	// Point at a non-PEM file.
	bogus := filepath.Join(dir, "bogus.key")
	require.NoError(t, os.WriteFile(bogus, []byte("not a pem file"), 0o600))
	_, err = newIntraClusterCertIssuer(caFile, bogus, intraClusterSANs{CommonName: "x"})
	require.Error(t, err)
}
