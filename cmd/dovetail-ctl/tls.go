// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
)

// TLS certificate management commands

// certConfig holds common configuration for certificate creation commands.
// Grouping these shared parameters avoids passing 6-7 individual arguments
// through the call stack.
type certConfig struct {
	outputDir string
	caFile    string
	caKeyFile string
	validDays int
}

func NewTLSCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tls",
		Short: "TLS certificate management commands",
		Long:  "Commands for creating and managing TLS certificates, CAs, and keys for dovetail",
	}

	cmd.AddCommand(NewCreateCACommand())
	cmd.AddCommand(NewCreateServerCertCommand())
	cmd.AddCommand(NewCreateClientCertCommand())

	return cmd
}

func NewCreateCACommand() *cobra.Command {
	var (
		outputDir    string
		caName       string
		organization string
		country      string
		validDays    int
	)

	cmd := &cobra.Command{
		Use:   "create-ca",
		Short: "Create a new Certificate Authority (CA)",
		Long:  "Generate a new CA certificate and private key for signing server and client certificates",
		RunE: func(cmd *cobra.Command, args []string) error {
			return createCA(outputDir, caName, organization, country, validDays)
		},
	}

	cmd.Flags().StringVar(&outputDir, "output-dir", ".", "Directory to write CA files")
	cmd.Flags().StringVar(&caName, "ca-name", "dovetail-ca", "Name for the CA certificate")
	cmd.Flags().StringVar(&organization, "organization", "Dovetail", "Organization name")
	cmd.Flags().StringVar(&country, "country", "US", "Country code")
	cmd.Flags().IntVar(&validDays, "valid-days", 3650, "Certificate validity in days (default: 10 years)")

	return cmd
}

func NewCreateServerCertCommand() *cobra.Command {
	var (
		cfg        certConfig
		serverName string
		hostnames  []string
		ips        []string
	)

	cmd := &cobra.Command{
		Use:   "create-server-cert",
		Short: "Create a server certificate signed by CA",
		Long:  "Generate a server certificate and private key signed by the specified CA",
		RunE: func(cmd *cobra.Command, args []string) error {
			return createServerCert(cfg, serverName, hostnames, ips)
		},
	}

	cmd.Flags().StringVar(&cfg.outputDir, "output-dir", ".", "Directory to write server certificate files")
	cmd.Flags().StringVar(&cfg.caFile, "ca-file", "ca.crt", "CA certificate file")
	cmd.Flags().StringVar(&cfg.caKeyFile, "ca-key-file", "ca.key", "CA private key file")
	cmd.Flags().StringVar(&serverName, "server-name", "dovetail-server", "Name for the server certificate")
	cmd.Flags().StringSliceVar(&hostnames, "hostnames", []string{"localhost", "dovetail"}, "Hostnames for the certificate")
	cmd.Flags().StringSliceVar(&ips, "ips", []string{"127.0.0.1", "::1"}, "IP addresses for the certificate")
	cmd.Flags().IntVar(&cfg.validDays, "valid-days", 365, "Certificate validity in days (default: 1 year)")

	cmd.MarkFlagRequired("ca-file")
	cmd.MarkFlagRequired("ca-key-file")

	return cmd
}

func NewCreateClientCertCommand() *cobra.Command {
	var (
		cfg          certConfig
		clientName   string
		organization string
	)

	cmd := &cobra.Command{
		Use:   "create-client-cert",
		Short: "Create a client certificate signed by CA",
		Long:  "Generate a client certificate and private key signed by the specified CA for client authentication",
		RunE: func(cmd *cobra.Command, args []string) error {
			return createClientCert(cfg, clientName, organization)
		},
	}

	cmd.Flags().StringVar(&cfg.outputDir, "output-dir", ".", "Directory to write client certificate files")
	cmd.Flags().StringVar(&cfg.caFile, "ca-file", "ca.crt", "CA certificate file")
	cmd.Flags().StringVar(&cfg.caKeyFile, "ca-key-file", "ca.key", "CA private key file")
	cmd.Flags().StringVar(&clientName, "client-name", "dovetail-client", "Name for the client certificate")
	cmd.Flags().StringVar(&organization, "organization", "Dovetail Client", "Client organization name")
	cmd.Flags().IntVar(&cfg.validDays, "valid-days", 365, "Certificate validity in days (default: 1 year)")

	cmd.MarkFlagRequired("ca-file")
	cmd.MarkFlagRequired("ca-key-file")

	return cmd
}

// Implementation functions

func createCA(outputDir, caName, organization, country string, validDays int) error {
	fmt.Printf("Creating CA certificate '%s'...\n", caName)

	// Generate CA private key
	caKey, err := rsa.GenerateKey(rand.Reader, 4096)
	if err != nil {
		return fmt.Errorf("failed to generate CA private key: %w", err)
	}

	// Create CA certificate template
	caTemplate := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{organization},
			Country:      []string{country},
			CommonName:   caName,
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(time.Duration(validDays) * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}

	// Create the CA certificate
	caCertDER, err := x509.CreateCertificate(rand.Reader, &caTemplate, &caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("failed to create CA certificate: %w", err)
	}

	// Write CA certificate
	caCertPath := filepath.Join(outputDir, "ca.crt")
	caCertFile, err := os.Create(caCertPath)
	if err != nil {
		return fmt.Errorf("failed to create CA certificate file: %w", err)
	}
	defer caCertFile.Close()

	if err := pem.Encode(caCertFile, &pem.Block{Type: "CERTIFICATE", Bytes: caCertDER}); err != nil {
		return fmt.Errorf("failed to write CA certificate: %w", err)
	}

	// Write CA private key
	caKeyPath := filepath.Join(outputDir, "ca.key")
	caKeyFile, err := os.Create(caKeyPath)
	if err != nil {
		return fmt.Errorf("failed to create CA key file: %w", err)
	}
	defer caKeyFile.Close()

	caKeyDER, err := x509.MarshalPKCS8PrivateKey(caKey)
	if err != nil {
		return fmt.Errorf("failed to marshal CA private key: %w", err)
	}

	if err := pem.Encode(caKeyFile, &pem.Block{Type: "PRIVATE KEY", Bytes: caKeyDER}); err != nil {
		return fmt.Errorf("failed to write CA private key: %w", err)
	}

	// Set restrictive permissions on the private key
	if err := os.Chmod(caKeyPath, 0600); err != nil {
		return fmt.Errorf("failed to set permissions on CA private key: %w", err)
	}

	fmt.Printf("✓ CA certificate created: %s\n", caCertPath)
	fmt.Printf("✓ CA private key created: %s\n", caKeyPath)
	fmt.Printf("  Certificate valid for %d days\n", validDays)

	return nil
}

func createServerCert(cfg certConfig, serverName string, hostnames, ips []string) error {
	fmt.Printf("Creating server certificate '%s'...\n", serverName)

	// Load CA certificate and key
	caCert, caKey, err := loadCA(cfg.caFile, cfg.caKeyFile)
	if err != nil {
		return fmt.Errorf("failed to load CA: %w", err)
	}

	// Generate server private key
	serverKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("failed to generate server private key: %w", err)
	}

	// Parse IP addresses
	var ipAddresses []net.IP
	for _, ip := range ips {
		if parsedIP := net.ParseIP(ip); parsedIP != nil {
			ipAddresses = append(ipAddresses, parsedIP)
		}
	}

	// Create server certificate template
	serverTemplate := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().Unix()),
		Subject: pkix.Name{
			Organization: []string{"Dovetail Server"},
			CommonName:   serverName,
		},
		NotBefore:   time.Now(),
		NotAfter:    time.Now().Add(time.Duration(cfg.validDays) * 24 * time.Hour),
		KeyUsage:    x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    hostnames,
		IPAddresses: ipAddresses,
	}

	// Create the server certificate
	serverCertDER, err := x509.CreateCertificate(rand.Reader, &serverTemplate, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("failed to create server certificate: %w", err)
	}

	// Write server certificate
	serverCertPath := filepath.Join(cfg.outputDir, "server.crt")
	serverCertFile, err := os.Create(serverCertPath)
	if err != nil {
		return fmt.Errorf("failed to create server certificate file: %w", err)
	}
	defer serverCertFile.Close()

	if err := pem.Encode(serverCertFile, &pem.Block{Type: "CERTIFICATE", Bytes: serverCertDER}); err != nil {
		return fmt.Errorf("failed to write server certificate: %w", err)
	}

	// Write server private key
	serverKeyPath := filepath.Join(cfg.outputDir, "server.key")
	serverKeyFile, err := os.Create(serverKeyPath)
	if err != nil {
		return fmt.Errorf("failed to create server key file: %w", err)
	}
	defer serverKeyFile.Close()

	serverKeyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		return fmt.Errorf("failed to marshal server private key: %w", err)
	}

	if err := pem.Encode(serverKeyFile, &pem.Block{Type: "PRIVATE KEY", Bytes: serverKeyDER}); err != nil {
		return fmt.Errorf("failed to write server private key: %w", err)
	}

	// Set restrictive permissions on the private key
	if err := os.Chmod(serverKeyPath, 0600); err != nil {
		return fmt.Errorf("failed to set permissions on server private key: %w", err)
	}

	fmt.Printf("✓ Server certificate created: %s\n", serverCertPath)
	fmt.Printf("✓ Server private key created: %s\n", serverKeyPath)
	fmt.Printf("  Certificate valid for %d days\n", cfg.validDays)
	fmt.Printf("  DNS names: %v\n", hostnames)
	fmt.Printf("  IP addresses: %v\n", ips)

	return nil
}

func createClientCert(cfg certConfig, clientName, organization string) error {
	fmt.Printf("Creating client certificate '%s'...\n", clientName)

	// Load CA certificate and key
	caCert, caKey, err := loadCA(cfg.caFile, cfg.caKeyFile)
	if err != nil {
		return fmt.Errorf("failed to load CA: %w", err)
	}

	// Generate client private key
	clientKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("failed to generate client private key: %w", err)
	}

	// Create client certificate template
	clientTemplate := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().Unix()),
		Subject: pkix.Name{
			Organization: []string{organization},
			CommonName:   clientName,
		},
		NotBefore:   time.Now(),
		NotAfter:    time.Now().Add(time.Duration(cfg.validDays) * 24 * time.Hour),
		KeyUsage:    x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}

	// Create the client certificate
	clientCertDER, err := x509.CreateCertificate(rand.Reader, &clientTemplate, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("failed to create client certificate: %w", err)
	}

	// Write client certificate
	clientCertPath := filepath.Join(cfg.outputDir, clientName+".crt")
	clientCertFile, err := os.Create(clientCertPath)
	if err != nil {
		return fmt.Errorf("failed to create client certificate file: %w", err)
	}
	defer clientCertFile.Close()

	if err := pem.Encode(clientCertFile, &pem.Block{Type: "CERTIFICATE", Bytes: clientCertDER}); err != nil {
		return fmt.Errorf("failed to write client certificate: %w", err)
	}

	// Write client private key
	clientKeyPath := filepath.Join(cfg.outputDir, clientName+".key")
	clientKeyFile, err := os.Create(clientKeyPath)
	if err != nil {
		return fmt.Errorf("failed to create client key file: %w", err)
	}
	defer clientKeyFile.Close()

	clientKeyDER, err := x509.MarshalPKCS8PrivateKey(clientKey)
	if err != nil {
		return fmt.Errorf("failed to marshal client private key: %w", err)
	}

	if err := pem.Encode(clientKeyFile, &pem.Block{Type: "PRIVATE KEY", Bytes: clientKeyDER}); err != nil {
		return fmt.Errorf("failed to write client private key: %w", err)
	}

	// Set restrictive permissions on the private key
	if err := os.Chmod(clientKeyPath, 0600); err != nil {
		return fmt.Errorf("failed to set permissions on client private key: %w", err)
	}

	fmt.Printf("✓ Client certificate created: %s\n", clientCertPath)
	fmt.Printf("✓ Client private key created: %s\n", clientKeyPath)
	fmt.Printf("  Certificate valid for %d days\n", cfg.validDays)
	fmt.Printf("  Organization: %s\n", organization)

	return nil
}

// Helper function to load CA certificate and key
func loadCA(caFile, caKeyFile string) (*x509.Certificate, interface{}, error) {
	// Load CA certificate
	caCertPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read CA certificate: %w", err)
	}

	caCertBlock, _ := pem.Decode(caCertPEM)
	if caCertBlock == nil {
		return nil, nil, errors.New("failed to decode CA certificate PEM")
	}

	caCert, err := x509.ParseCertificate(caCertBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse CA certificate: %w", err)
	}

	// Load CA private key
	caKeyPEM, err := os.ReadFile(caKeyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read CA private key: %w", err)
	}

	caKeyBlock, _ := pem.Decode(caKeyPEM)
	if caKeyBlock == nil {
		return nil, nil, errors.New("failed to decode CA private key PEM")
	}

	caKey, err := x509.ParsePKCS8PrivateKey(caKeyBlock.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse CA private key: %w", err)
	}

	return caCert, caKey, nil
}
