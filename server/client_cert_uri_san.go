// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
)

func validateExpectedClientCertURISAN(value string) error {
	if value == "" {
		return errors.New("expected client certificate URI SAN must not be empty")
	}
	for _, r := range value {
		if r > unicode.MaxASCII {
			return errors.New("expected client certificate URI SAN must contain only ASCII characters")
		}
	}

	parsed, err := url.Parse(value)
	if err != nil {
		return fmt.Errorf("expected client certificate URI SAN is an invalid URI: %w", err)
	}
	if !parsed.IsAbs() {
		return errors.New("expected client certificate URI SAN must be an absolute URI")
	}
	if parsed.String() != value {
		return errors.New("expected client certificate URI SAN must use canonical URI encoding")
	}
	if parsed.Host != "" && strings.HasSuffix(parsed.Hostname(), ".") {
		return errors.New("expected client certificate URI SAN authority must not have a terminal dot")
	}
	if err := validateX509URIHost(parsed.Host); err != nil {
		return err
	}

	return nil
}

// validateX509URIHost mirrors the host constraints applied by Go's X.509 SAN
// parser so an accepted startup value can occur in a parsed certificate.
func validateX509URIHost(host string) error {
	if host == "" {
		return nil
	}
	lastDot := -1
	for i := 0; i <= len(host); i++ {
		if i < len(host) && (host[i] < 33 || host[i] > 126) {
			return errors.New("expected client certificate URI SAN has an invalid authority")
		}
		if i == len(host) || host[i] == '.' {
			labelLen := i
			if lastDot >= 0 {
				labelLen -= lastDot + 1
			}
			if labelLen == 0 {
				return errors.New("expected client certificate URI SAN has an invalid authority")
			}
			lastDot = i
		}
	}
	return nil
}

func requireExpectedClientCertURISAN(state tls.ConnectionState, expected string) error {
	if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return errors.New("client certificate URI SAN validation requires a verified certificate chain")
	}

	for _, uri := range state.VerifiedChains[0][0].URIs {
		if uri != nil && uri.String() == expected {
			return nil
		}
	}

	return errors.New("verified client certificate does not contain the required URI SAN")
}

func validateExpectedClientCertURISANOptions(opts *Options) error {
	if opts.ClientCertExpectedURISAN == "" {
		return nil
	}
	if !opts.ClientCertAuth {
		return errors.New("expected client certificate URI SAN requires client cert auth")
	}
	if opts.CertFile == "" {
		return errors.New("expected client certificate URI SAN requires a server certificate file")
	}
	if opts.KeyFile == "" {
		return errors.New("expected client certificate URI SAN requires a server key file")
	}
	if opts.TrustedCAFile == "" {
		return errors.New("expected client certificate URI SAN requires a trusted CA file")
	}
	return validateExpectedClientCertURISAN(opts.ClientCertExpectedURISAN)
}
