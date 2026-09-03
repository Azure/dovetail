// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateExpectedClientCertURISAN(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   string
		wantErr string
	}{
		{name: "SPIFFE ID", value: "spiffe://example.org/ns/default/sa/dovetail"},
		{name: "URN", value: "urn:dovetail:client:api"},
		{name: "HTTPS URI", value: "https://clients.example.org/dovetail"},
		{name: "empty", wantErr: "must not be empty"},
		{name: "relative URI", value: "clients.example.org/dovetail", wantErr: "absolute URI"},
		{name: "malformed URI", value: "spiffe://example.org/%zz", wantErr: "invalid URI"},
		{name: "non-ASCII URI", value: "spiffe://example.org/client/é", wantErr: "ASCII"},
		{name: "authority with terminal dot", value: "spiffe://example.org./client", wantErr: "terminal dot"},
		{name: "authority with empty label", value: "spiffe://example..org/client", wantErr: "invalid authority"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateExpectedClientCertURISAN(tt.value)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestRequireExpectedClientCertURISAN(t *testing.T) {
	t.Parallel()

	expected := "spiffe://example.org/ns/default/sa/dovetail"
	expectedURI, err := url.Parse(expected)
	require.NoError(t, err)
	otherURI, err := url.Parse("spiffe://example.org/ns/default/sa/other")
	require.NoError(t, err)

	tests := []struct {
		name    string
		state   tls.ConnectionState
		wantErr bool
	}{
		{
			name: "matching URI SAN",
			state: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{
				{URIs: []*url.URL{otherURI, expectedURI}},
			}}},
		},
		{
			name: "mismatched URI SAN",
			state: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{
				{URIs: []*url.URL{otherURI}},
			}}},
			wantErr: true,
		},
		{
			name: "same text in DNS SAN",
			state: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{
				{DNSNames: []string{expected}},
			}}},
			wantErr: true,
		},
		{
			name: "matching URI only on intermediate",
			state: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{
				{},
				{URIs: []*url.URL{expectedURI}},
			}}},
			wantErr: true,
		},
		{
			name:    "missing verified chain",
			state:   tls.ConnectionState{},
			wantErr: true,
		},
		{
			name: "empty verified chain",
			state: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{
				{},
			}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := requireExpectedClientCertURISAN(tt.state, expected)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.NotContains(t, err.Error(), expected)
		})
	}
}

func TestConfigureTLSExpectedClientCertURISANPrerequisites(t *testing.T) {
	t.Parallel()

	const expected = "spiffe://example.org/ns/default/sa/dovetail"
	tests := []struct {
		name   string
		mutate func(*Options)
		want   string
	}{
		{
			name: "client cert auth disabled",
			mutate: func(opts *Options) {
				opts.ClientCertAuth = false
			},
			want: "client cert auth",
		},
		{
			name: "missing certificate file",
			mutate: func(opts *Options) {
				opts.CertFile = ""
			},
			want: "server certificate",
		},
		{
			name: "missing key file",
			mutate: func(opts *Options) {
				opts.KeyFile = ""
			},
			want: "server key",
		},
		{
			name: "missing trusted CA file",
			mutate: func(opts *Options) {
				opts.TrustedCAFile = ""
			},
			want: "trusted CA",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts := &Options{
				CertFile:                 "server.crt",
				KeyFile:                  "server.key",
				ClientCertAuth:           true,
				TrustedCAFile:            "ca.crt",
				ClientCertExpectedURISAN: expected,
			}
			tt.mutate(opts)
			server := &Server{opts: opts}
			_, err := server.configureTLS()
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestConfigureTLSWithoutExpectedClientCertURISANPreservesPlaintext(t *testing.T) {
	t.Parallel()

	server := &Server{opts: &Options{}}
	tlsConfig, err := server.configureTLS()
	require.NoError(t, err)
	assert.Nil(t, tlsConfig)
}

type clientCertURISANTestPKI struct {
	rootCert   *x509.Certificate
	rootKey    *rsa.PrivateKey
	rootPool   *x509.CertPool
	certFile   string
	keyFile    string
	caFile     string
	nextSerial int64
}

func newClientCertURISANTestPKI(t *testing.T) *clientCertURISANTestPKI {
	t.Helper()

	dir := t.TempDir()
	rootKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	rootTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "URI SAN test root"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, &rootKey.PublicKey, rootKey)
	require.NoError(t, err)
	rootCert, err := x509.ParseCertificate(rootDER)
	require.NoError(t, err)

	rootPool := x509.NewCertPool()
	rootPool.AddCert(rootCert)
	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), 0o600))

	pki := &clientCertURISANTestPKI{
		rootCert:   rootCert,
		rootKey:    rootKey,
		rootPool:   rootPool,
		certFile:   filepath.Join(dir, "server.crt"),
		keyFile:    filepath.Join(dir, "server.key"),
		caFile:     caFile,
		nextSerial: 2,
	}
	serverCert, serverKey := pki.issueCertificate(t, rootCert, rootKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "localhost"},
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    []string{"localhost"},
	})
	require.NoError(t, os.WriteFile(pki.certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverCert.Certificate[0]}), 0o600))
	keyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(pki.keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))

	return pki
}

func (pki *clientCertURISANTestPKI) issueCertificate(
	t *testing.T,
	issuer *x509.Certificate,
	issuerKey *rsa.PrivateKey,
	template *x509.Certificate,
) (tls.Certificate, *rsa.PrivateKey) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	template.SerialNumber = big.NewInt(pki.nextSerial)
	pki.nextSerial++
	template.NotBefore = time.Now().Add(-time.Hour)
	template.NotAfter = time.Now().Add(24 * time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, &key.PublicKey, issuerKey)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, key
}

func (pki *clientCertURISANTestPKI) issueClientCertificate(t *testing.T, uris []*url.URL, dnsNames []string) tls.Certificate {
	t.Helper()
	cert, _ := pki.issueCertificate(t, pki.rootCert, pki.rootKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "test client"},
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:        uris,
		DNSNames:    dnsNames,
	})
	return cert
}

func (pki *clientCertURISANTestPKI) issueClientCertificateWithIntermediateSAN(t *testing.T, uri *url.URL) tls.Certificate {
	t.Helper()

	intermediate, intermediateKey := pki.issueCertificate(t, pki.rootCert, pki.rootKey, &x509.Certificate{
		Subject:               pkix.Name{CommonName: "URI SAN test intermediate"},
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		URIs:                  []*url.URL{uri},
	})
	client, _ := pki.issueCertificate(t, intermediate.Leaf, intermediateKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "test client"},
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	client.Certificate = append(client.Certificate, intermediate.Certificate[0])
	return client
}

func (pki *clientCertURISANTestPKI) serverTLSConfig(t *testing.T, expected string) *tls.Config {
	t.Helper()
	server := &Server{opts: &Options{
		CertFile:                 pki.certFile,
		KeyFile:                  pki.keyFile,
		ClientCertAuth:           true,
		ClientCertExpectedURISAN: expected,
		TrustedCAFile:            pki.caFile,
	}}
	config, err := server.configureTLS()
	require.NoError(t, err)
	config.MaxVersion = tls.VersionTLS12
	return config
}

func (pki *clientCertURISANTestPKI) clientTLSConfig(cert tls.Certificate) *tls.Config {
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
		ServerName:   "localhost",
		RootCAs:      pki.rootPool,
		Certificates: []tls.Certificate{cert},
	}
}

func runClientCertURISANTestHandshake(t *testing.T, serverConfig, clientConfig *tls.Config) (tls.ConnectionState, error, error) {
	t.Helper()

	serverRaw, clientRaw := net.Pipe()
	deadline := time.Now().Add(5 * time.Second)
	require.NoError(t, serverRaw.SetDeadline(deadline))
	require.NoError(t, clientRaw.SetDeadline(deadline))
	serverConn := tls.Server(serverRaw, serverConfig)
	clientConn := tls.Client(clientRaw, clientConfig)

	serverResult := make(chan error, 1)
	// The buffered result channel and connection deadline guarantee this
	// handshake worker exits even when the client rejects the server response.
	go func() {
		serverResult <- serverConn.Handshake()
	}()
	clientErr := clientConn.Handshake()
	serverErr := <-serverResult
	state := clientConn.ConnectionState()
	require.NoError(t, serverRaw.Close())
	require.NoError(t, clientRaw.Close())
	return state, serverErr, clientErr
}

func TestExpectedClientCertURISANTLSHandshake(t *testing.T) {
	t.Parallel()

	const expected = "spiffe://example.org/ns/default/sa/dovetail"
	expectedURI, err := url.Parse(expected)
	require.NoError(t, err)
	otherURI, err := url.Parse("spiffe://example.org/ns/default/sa/other")
	require.NoError(t, err)

	pki := newClientCertURISANTestPKI(t)
	untrustedPKI := newClientCertURISANTestPKI(t)
	tests := []struct {
		name       string
		expected   string
		clientCert tls.Certificate
		wantOK     bool
	}{
		{
			name:       "matching URI SAN",
			expected:   expected,
			clientCert: pki.issueClientCertificate(t, []*url.URL{expectedURI}, nil),
			wantOK:     true,
		},
		{
			name:       "mismatched URI SAN",
			expected:   expected,
			clientCert: pki.issueClientCertificate(t, []*url.URL{otherURI}, nil),
		},
		{
			name:       "missing URI SAN",
			expected:   expected,
			clientCert: pki.issueClientCertificate(t, nil, nil),
		},
		{
			name:       "same text in DNS SAN",
			expected:   expected,
			clientCert: pki.issueClientCertificate(t, nil, []string{expected}),
		},
		{
			name:       "matching URI only on intermediate",
			expected:   expected,
			clientCert: pki.issueClientCertificateWithIntermediateSAN(t, expectedURI),
		},
		{
			name:       "matching but untrusted certificate",
			expected:   expected,
			clientCert: untrustedPKI.issueClientCertificate(t, []*url.URL{expectedURI}, nil),
		},
		{
			name:       "restriction disabled",
			clientCert: pki.issueClientCertificate(t, nil, nil),
			wantOK:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, serverErr, clientErr := runClientCertURISANTestHandshake(
				t,
				pki.serverTLSConfig(t, tt.expected),
				pki.clientTLSConfig(tt.clientCert),
			)
			if tt.wantOK {
				require.NoError(t, serverErr)
				require.NoError(t, clientErr)
				return
			}
			require.Error(t, serverErr)
		})
	}
}

func TestExpectedClientCertURISANCheckedOnSessionResumption(t *testing.T) {
	t.Parallel()

	const expected = "spiffe://example.org/ns/default/sa/dovetail"
	expectedURI, err := url.Parse(expected)
	require.NoError(t, err)
	pki := newClientCertURISANTestPKI(t)
	serverConfig := pki.serverTLSConfig(t, expected)
	originalVerify := serverConfig.VerifyConnection
	var verifyCalls atomic.Int32
	serverConfig.VerifyConnection = func(state tls.ConnectionState) error {
		verifyCalls.Add(1)
		return originalVerify(state)
	}
	clientConfig := pki.clientTLSConfig(pki.issueClientCertificate(t, []*url.URL{expectedURI}, nil))
	clientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(1)

	first, serverErr, clientErr := runClientCertURISANTestHandshake(t, serverConfig, clientConfig)
	require.NoError(t, serverErr)
	require.NoError(t, clientErr)
	assert.False(t, first.DidResume)
	assert.Equal(t, int32(1), verifyCalls.Load())

	second, serverErr, clientErr := runClientCertURISANTestHandshake(t, serverConfig, clientConfig)
	require.NoError(t, serverErr)
	require.NoError(t, clientErr)
	assert.True(t, second.DidResume)
	assert.Equal(t, int32(2), verifyCalls.Load())
}
