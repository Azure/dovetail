// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/pkg/logger"
)

// Intra-cluster peer certificates are short-lived leaves signed in-process by
// the trusted CA. They are used by intra-cluster gRPC components (for example
// RevisionService and its remote client) so that operators do not have to
// pre-provision per-node certificates.
//
// Leaves are renewed by a background goroutine well before expiry; both server
// and client sides read the current leaf through atomic-pointer callbacks so
// rotation is transparent to in-flight connections.
const (
	intraClusterLeafLifetime = 24 * time.Hour
	intraClusterRenewBefore  = 12 * time.Hour
	intraClusterRenewMinWait = time.Minute
)

// intraClusterSANs describes the subject alternative names that should appear
// on the issued leaf. CommonName is informational only; verifiers MUST rely on
// the SAN extension.
type intraClusterSANs struct {
	CommonName string
	DNSNames   []string
	IPs        []net.IP
}

// intraClusterCertIssuer loads a CA key pair once at startup and issues
// short-lived leaves signed by it. The current leaf is held in an atomic
// pointer so concurrent TLS handshakes (server and client) see a consistent
// snapshot without taking a lock on every connection.
type intraClusterCertIssuer struct {
	caCert *x509.Certificate
	caKey  any // *rsa.PrivateKey in practice; kept as any to match crypto/x509 signing API

	sans intraClusterSANs

	// current holds the most recently issued *tls.Certificate. It is replaced
	// atomically by the renewal goroutine; readers (TLS callbacks) never block.
	current atomic.Pointer[tls.Certificate]

	// issueMu serializes calls to issue() so renewal and initial issuance do
	// not race when triggered from multiple goroutines.
	issueMu sync.Mutex

	// now is injected for testability. Production code uses time.Now.
	now func() time.Time
}

// newIntraClusterCertIssuer loads the CA from caFile/caKeyFile (PEM-encoded
// certificate and PKCS8 private key) and issues an initial leaf with the
// supplied SANs. The returned issuer is ready for use as a TLS callback
// source; call Start to enable background renewal.
func newIntraClusterCertIssuer(caFile, caKeyFile string, sans intraClusterSANs) (*intraClusterCertIssuer, error) {
	if caFile == "" {
		return nil, errors.New("trusted CA certificate file is required")
	}
	if caKeyFile == "" {
		return nil, errors.New("trusted CA private key file is required")
	}
	caCert, caKey, err := loadIntraClusterCA(caFile, caKeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load trusted CA: %w", err)
	}

	issuer := &intraClusterCertIssuer{
		caCert: caCert,
		caKey:  caKey,
		sans:   sans,
		now:    time.Now,
	}
	if err := issuer.issue(); err != nil {
		return nil, fmt.Errorf("failed to issue initial peer certificate: %w", err)
	}
	return issuer, nil
}

// Certificate returns the current leaf. It is safe to call concurrently from
// any goroutine, including TLS handshake callbacks.
func (i *intraClusterCertIssuer) Certificate() *tls.Certificate {
	return i.current.Load()
}

// GetCertificate is suitable for use as tls.Config.GetCertificate on the
// server side of an intra-cluster gRPC listener.
func (i *intraClusterCertIssuer) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if c := i.current.Load(); c != nil {
		return c, nil
	}
	return nil, errors.New("intra-cluster certificate not yet issued")
}

// GetClientCertificate is suitable for use as tls.Config.GetClientCertificate
// on the client side of an intra-cluster gRPC dial.
func (i *intraClusterCertIssuer) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	if c := i.current.Load(); c != nil {
		return c, nil
	}
	return nil, errors.New("intra-cluster certificate not yet issued")
}

// Start launches the background renewal goroutine. The goroutine exits when
// ctx is cancelled and signals completion via wg.
func (i *intraClusterCertIssuer) Start(ctx context.Context, wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		i.renewLoop(ctx)
	}()
}

func (i *intraClusterCertIssuer) renewLoop(ctx context.Context) {
	logger.InfoContext(ctx, "Intra-cluster certificate renewal worker started",
		"common_name", i.sans.CommonName,
		"lifetime", intraClusterLeafLifetime,
		"renew_before", intraClusterRenewBefore,
	)
	for {
		wait := i.nextRenewIn()
		select {
		case <-ctx.Done():
			logger.InfoContext(ctx, "Intra-cluster certificate renewal worker stopping",
				"common_name", i.sans.CommonName,
			)
			return
		case <-time.After(wait):
		}
		if err := i.issue(); err != nil {
			logger.WarnContext(ctx, "Failed to renew intra-cluster peer certificate",
				"common_name", i.sans.CommonName,
				"error", err,
			)
			// On failure, retry after a bounded backoff rather than busy-looping.
			select {
			case <-ctx.Done():
				return
			case <-time.After(intraClusterRenewMinWait):
			}
		}
	}
}

// nextRenewIn returns the duration until the next renewal attempt, based on
// the current leaf's NotAfter and the configured renew-before window. It is
// always at least intraClusterRenewMinWait to avoid tight loops.
func (i *intraClusterCertIssuer) nextRenewIn() time.Duration {
	cert := i.current.Load()
	if cert == nil || cert.Leaf == nil {
		return intraClusterRenewMinWait
	}
	deadline := cert.Leaf.NotAfter.Add(-intraClusterRenewBefore)
	wait := deadline.Sub(i.now())
	if wait < intraClusterRenewMinWait {
		return intraClusterRenewMinWait
	}
	return wait
}

// issue generates a fresh leaf signed by the CA and atomically swaps it into
// place. It is safe to call concurrently; issueMu serializes issuance so we
// never burn two leaves for the same renewal tick.
func (i *intraClusterCertIssuer) issue() error {
	i.issueMu.Lock()
	defer i.issueMu.Unlock()

	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate leaf key: %w", err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return fmt.Errorf("generate serial number: %w", err)
	}

	now := i.now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{"Dovetail Intra-Cluster"},
			CommonName:   i.sans.CommonName,
		},
		NotBefore:   now.Add(-time.Minute), // small clock-skew tolerance
		NotAfter:    now.Add(intraClusterLeafLifetime),
		KeyUsage:    x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:    append([]string(nil), i.sans.DNSNames...),
		IPAddresses: append([]net.IP(nil), i.sans.IPs...),
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, i.caCert, &leafKey.PublicKey, i.caKey)
	if err != nil {
		return fmt.Errorf("create leaf certificate: %w", err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return fmt.Errorf("parse issued leaf: %w", err)
	}

	tlsCert := &tls.Certificate{
		Certificate: [][]byte{der, i.caCert.Raw},
		PrivateKey:  leafKey,
		Leaf:        parsed,
	}
	i.current.Store(tlsCert)
	return nil
}

// loadIntraClusterCA reads the CA certificate and PKCS8 private key from the
// given paths. It is intentionally separate from cmd/dovetail-ctl's loadCA so
// that the server package does not depend on the ctl binary.
func loadIntraClusterCA(caFile, caKeyFile string) (*x509.Certificate, any, error) {
	caCertPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read CA certificate: %w", err)
	}
	caCertBlock, _ := pem.Decode(caCertPEM)
	if caCertBlock == nil {
		return nil, nil, errors.New("decode CA certificate PEM")
	}
	caCert, err := x509.ParseCertificate(caCertBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA certificate: %w", err)
	}
	if !caCert.IsCA {
		return nil, nil, errors.New("trusted CA certificate is not marked as a CA")
	}

	caKeyPEM, err := os.ReadFile(caKeyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read CA private key: %w", err)
	}
	caKeyBlock, _ := pem.Decode(caKeyPEM)
	if caKeyBlock == nil {
		return nil, nil, errors.New("decode CA private key PEM")
	}
	caKey, err := x509.ParsePKCS8PrivateKey(caKeyBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA private key (expected PKCS8 PEM): %w", err)
	}
	return caCert, caKey, nil
}
