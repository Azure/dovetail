// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"os"
	"testing"
)

func TestParseLevelFromEnvWithFlag(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	tests := []struct {
		name     string
		envValue string
		expected Level
		isSet    bool
	}{
		{"DEBUG level", "DEBUG", LevelDebug, true},
		{"INFO level", "INFO", LevelInfo, true},
		{"WARN level", "WARN", LevelWarn, true},
		{"WARNING level", "WARNING", LevelWarn, true},
		{"ERROR level", "ERROR", LevelError, true},
		{"lowercase debug", "debug", LevelDebug, true},
		{"mixed case debug", "Debug", LevelDebug, true},
		{"with spaces", " INFO ", LevelInfo, true},
		{"unknown level", "UNKNOWN", LevelInfo, true},
		{"empty string", "", LevelInfo, false},
	}

	// Save original environment variable
	originalLevel := os.Getenv("LOG_LEVEL")
	defer func() {
		if originalLevel != "" {
			os.Setenv("LOG_LEVEL", originalLevel)
		} else {
			os.Unsetenv("LOG_LEVEL")
		}
	}()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.envValue == "" {
				os.Unsetenv("LOG_LEVEL")
			} else {
				os.Setenv("LOG_LEVEL", tt.envValue)
			}

			result, isSet := parseLevelFromEnvWithFlag()
			if result != tt.expected {
				t.Errorf("parseLevelFromEnvWithFlag() level = %v, want %v", result, tt.expected)
			}
			if isSet != tt.isSet {
				t.Errorf("parseLevelFromEnvWithFlag() isSet = %v, want %v", isSet, tt.isSet)
			}
		})
	}
}

func TestDefaultConfigUsesEnvLevel(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Save original environment variable
	originalLevel := os.Getenv("LOG_LEVEL")
	defer func() {
		if originalLevel != "" {
			os.Setenv("LOG_LEVEL", originalLevel)
		} else {
			os.Unsetenv("LOG_LEVEL")
		}
	}()

	// Test with DEBUG level
	os.Setenv("LOG_LEVEL", "DEBUG")
	config := DefaultConfig()
	if config.Level != LevelDebug {
		t.Errorf("DefaultConfig().Level = %v, want %v", config.Level, LevelDebug)
	}

	// Test with no environment variable (should default to INFO)
	os.Unsetenv("LOG_LEVEL")
	config = DefaultConfig()
	if config.Level != LevelInfo {
		t.Errorf("DefaultConfig().Level = %v, want %v", config.Level, LevelInfo)
	}
}

func TestEnvVarOverridesCustomConfig(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Save original environment variable
	originalLevel := os.Getenv("LOG_LEVEL")
	defer func() {
		if originalLevel != "" {
			os.Setenv("LOG_LEVEL", originalLevel)
		} else {
			os.Unsetenv("LOG_LEVEL")
		}
	}()

	// Test that environment variable overrides custom config
	os.Setenv("LOG_LEVEL", "DEBUG")

	// Create a custom config with ERROR level
	config := &Config{
		Level:     LevelError,
		Output:    os.Stdout,
		AddSource: false,
		NoColor:   true,
	}

	// Create logger with custom config
	logger := New(config)

	// The logger should use DEBUG level from env var, not ERROR from config
	if !logger.IsDebug() {
		t.Error("Expected logger to have DEBUG level from environment variable, but it doesn't")
	}

	// Verify it's actually at DEBUG level by checking it can log debug messages
	// and cannot log at levels below ERROR when env var is not set
	os.Setenv("LOG_LEVEL", "ERROR")
	logger2 := New(config)

	if logger2.IsDebug() || logger2.IsInfo() || logger2.IsWarn() {
		t.Error("Expected logger to only allow ERROR level when LOG_LEVEL=ERROR")
	}

	if !logger2.IsError() {
		t.Error("Expected logger to allow ERROR level when LOG_LEVEL=ERROR")
	}
}

func TestEnvVarNotSetUsesConfigLevel(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Save original environment variable
	originalLevel := os.Getenv("LOG_LEVEL")
	defer func() {
		if originalLevel != "" {
			os.Setenv("LOG_LEVEL", originalLevel)
		} else {
			os.Unsetenv("LOG_LEVEL")
		}
	}()

	// Unset environment variable
	os.Unsetenv("LOG_LEVEL")

	// Create a custom config with DEBUG level
	config := &Config{
		Level:     LevelDebug,
		Output:    os.Stdout,
		AddSource: false,
		NoColor:   true,
	}

	// Create logger with custom config
	logger := New(config)

	// The logger should use DEBUG level from config since no env var is set
	if !logger.IsDebug() {
		t.Error("Expected logger to have DEBUG level from config when no environment variable is set")
	}
}

func TestDovetailLogLevelEnvVar(t *testing.T) {
	// Skip if either env var is set externally
	if os.Getenv("LOG_LEVEL") != "" || os.Getenv("DOVETAIL_LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL or DOVETAIL_LOG_LEVEL environment variable is set, skipping.")
	}

	// Save and restore both env vars
	origLogLevel := os.Getenv("LOG_LEVEL")
	origDovetailLevel := os.Getenv("DOVETAIL_LOG_LEVEL")
	defer func() {
		if origLogLevel != "" {
			os.Setenv("LOG_LEVEL", origLogLevel)
		} else {
			os.Unsetenv("LOG_LEVEL")
		}
		if origDovetailLevel != "" {
			os.Setenv("DOVETAIL_LOG_LEVEL", origDovetailLevel)
		} else {
			os.Unsetenv("DOVETAIL_LOG_LEVEL")
		}
	}()

	t.Run("DOVETAIL_LOG_LEVEL used when LOG_LEVEL not set", func(t *testing.T) {
		os.Unsetenv("LOG_LEVEL")
		os.Setenv("DOVETAIL_LOG_LEVEL", "DEBUG")

		level, isSet := parseLevelFromEnvWithFlag()
		if level != LevelDebug {
			t.Errorf("parseLevelFromEnvWithFlag() level = %v, want %v", level, LevelDebug)
		}
		if !isSet {
			t.Error("parseLevelFromEnvWithFlag() isSet = false, want true")
		}
	})

	t.Run("DOVETAIL_LOG_LEVEL takes precedence over LOG_LEVEL", func(t *testing.T) {
		os.Setenv("LOG_LEVEL", "ERROR")
		os.Setenv("DOVETAIL_LOG_LEVEL", "DEBUG")

		level, isSet := parseLevelFromEnvWithFlag()
		if level != LevelDebug {
			t.Errorf("parseLevelFromEnvWithFlag() level = %v, want %v (DOVETAIL_LOG_LEVEL should take precedence)", level, LevelDebug)
		}
		if !isSet {
			t.Error("parseLevelFromEnvWithFlag() isSet = false, want true")
		}
	})

	t.Run("LOG_LEVEL used as fallback when DOVETAIL_LOG_LEVEL not set", func(t *testing.T) {
		os.Unsetenv("DOVETAIL_LOG_LEVEL")
		os.Setenv("LOG_LEVEL", "WARN")

		level, isSet := parseLevelFromEnvWithFlag()
		if level != LevelWarn {
			t.Errorf("parseLevelFromEnvWithFlag() level = %v, want %v", level, LevelWarn)
		}
		if !isSet {
			t.Error("parseLevelFromEnvWithFlag() isSet = false, want true")
		}
	})

	t.Run("neither env var set returns default", func(t *testing.T) {
		os.Unsetenv("LOG_LEVEL")
		os.Unsetenv("DOVETAIL_LOG_LEVEL")

		level, isSet := parseLevelFromEnvWithFlag()
		if level != LevelInfo {
			t.Errorf("parseLevelFromEnvWithFlag() level = %v, want %v", level, LevelInfo)
		}
		if isSet {
			t.Error("parseLevelFromEnvWithFlag() isSet = true, want false")
		}
	})
}
