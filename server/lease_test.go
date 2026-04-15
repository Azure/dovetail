// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"encoding/binary"
	"testing"
)

func TestExtractLeaseIDFromKey_Valid(t *testing.T) {
	s := &Server{}

	tests := []struct {
		name       string
		namespace  string
		leaseID    int64
		expectedID int64
	}{
		{
			name:       "empty namespace",
			namespace:  "",
			leaseID:    12345,
			expectedID: 12345,
		},
		{
			name:       "short namespace",
			namespace:  "test",
			leaseID:    67890,
			expectedID: 67890,
		},
		{
			name:       "longer namespace",
			namespace:  "my-namespace",
			leaseID:    999999999,
			expectedID: 999999999,
		},
		{
			name:       "max int64 lease ID",
			namespace:  "",
			leaseID:    9223372036854775807,
			expectedID: 9223372036854775807,
		},
		{
			name:       "zero lease ID",
			namespace:  "ns",
			leaseID:    0,
			expectedID: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := buildLeaseKey(tt.namespace, tt.leaseID)
			gotID, err := s.extractLeaseIDFromKey(key)
			if err != nil {
				t.Fatalf("extractLeaseIDFromKey() unexpected error: %v", err)
			}
			if gotID != tt.expectedID {
				t.Errorf("extractLeaseIDFromKey() = %d, want %d", gotID, tt.expectedID)
			}
		})
	}
}

func TestExtractLeaseIDFromKey_TooShort(t *testing.T) {
	s := &Server{}

	tests := []struct {
		name string
		key  []byte
	}{
		{
			name: "empty key",
			key:  []byte{},
		},
		{
			name: "single byte",
			key:  []byte{0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := s.extractLeaseIDFromKey(tt.key)
			if err == nil {
				t.Fatal("extractLeaseIDFromKey() expected error for short key, got nil")
			}
			if err.Error() != "invalid lease key: too short" {
				t.Errorf("extractLeaseIDFromKey() error = %v, want 'invalid lease key: too short'", err)
			}
		})
	}
}

func TestExtractLeaseIDFromKey_InsufficientLength(t *testing.T) {
	s := &Server{}

	tests := []struct {
		name string
		key  []byte
	}{
		{
			name: "namespace length says 0 but missing lease path and ID",
			key:  []byte{0, 0, '/', 'l', 'e', 'a', 's', 'e'}, // missing lease ID
		},
		{
			name: "namespace length says 4 but not enough bytes",
			key:  []byte{0, 4, 't', 'e', 's', 't'}, // missing /lease/ and ID
		},
		{
			name: "partial lease ID",
			key:  append([]byte{0, 0}, append([]byte("/lease/"), []byte{1, 2, 3, 4}...)...), // only 4 bytes of ID
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := s.extractLeaseIDFromKey(tt.key)
			if err == nil {
				t.Fatal("extractLeaseIDFromKey() expected error for insufficient length, got nil")
			}
			if err.Error() != "invalid lease key: insufficient length" {
				t.Errorf("extractLeaseIDFromKey() error = %v, want 'invalid lease key: insufficient length'", err)
			}
		})
	}
}

func TestExtractLeaseIDFromKey_MinimumValidLength(t *testing.T) {
	s := &Server{}

	// Minimum valid key: 2 bytes namespace len (0) + 7 bytes "/lease/" + 8 bytes lease ID = 17 bytes
	leaseID := int64(42)
	key := buildLeaseKey("", leaseID)

	// Verify minimum length
	expectedMinLen := 2 + 0 + 7 + 8 // namespace_len + namespace + "/lease/" + lease_id
	if len(key) != expectedMinLen {
		t.Fatalf("buildLeaseKey() produced key of length %d, expected %d", len(key), expectedMinLen)
	}

	gotID, err := s.extractLeaseIDFromKey(key)
	if err != nil {
		t.Fatalf("extractLeaseIDFromKey() unexpected error: %v", err)
	}
	if gotID != leaseID {
		t.Errorf("extractLeaseIDFromKey() = %d, want %d", gotID, leaseID)
	}
}

func TestMaxLeaseTTL_Constant(t *testing.T) {
	// Verify MaxLeaseTTL matches etcd's value (~285 years in seconds)
	expectedMaxTTL := int64(9000000000)
	if MaxLeaseTTL != expectedMaxTTL {
		t.Errorf("MaxLeaseTTL = %d, want %d", MaxLeaseTTL, expectedMaxTTL)
	}

	// Verify it's approximately 285 years
	years := float64(MaxLeaseTTL) / (365.25 * 24 * 60 * 60)
	if years < 285 || years > 286 {
		t.Errorf("MaxLeaseTTL represents %.2f years, expected ~285 years", years)
	}
}

// buildLeaseKey constructs a lease key in the expected format:
// namespace_len(2) + namespace + "/lease/" + lease_id(8)
func buildLeaseKey(namespace string, leaseID int64) []byte {
	namespaceLen := len(namespace)
	totalLen := 2 + namespaceLen + 7 + 8 // namespace_len + namespace + "/lease/" + lease_id

	key := make([]byte, totalLen)
	binary.BigEndian.PutUint16(key[:2], uint16(namespaceLen))

	offset := 2
	if namespaceLen > 0 {
		copy(key[offset:], namespace)
		offset += namespaceLen
	}

	copy(key[offset:], "/lease/")
	offset += 7

	binary.BigEndian.PutUint64(key[offset:], uint64(leaseID))

	return key
}
