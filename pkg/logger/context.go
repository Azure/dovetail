// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import "context"

const RequestIDKeyName = "requestId"

// contextKey is used for storing logger context values
type contextKey string

const loggerContextKey contextKey = "__logger_context"

func WithRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	// Get existing logger context or create new one
	var ctxValues map[string]any
	if existing, ok := ctx.Value(loggerContextKey).(map[string]any); ok {
		// Copy existing values
		ctxValues = make(map[string]any, len(existing)+1)
		for k, v := range existing {
			ctxValues[k] = v
		}
	} else {
		ctxValues = make(map[string]any, 1)
	}

	// Add request ID
	ctxValues[RequestIDKeyName] = requestID

	return context.WithValue(ctx, loggerContextKey, ctxValues)
}

// WithLoggerValue adds a key-value pair to the logger context
func WithLoggerValue(ctx context.Context, key string, value any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	// Get existing logger context or create new one
	var ctxValues map[string]any
	if existing, ok := ctx.Value(loggerContextKey).(map[string]any); ok {
		// Copy existing values
		ctxValues = make(map[string]any, len(existing)+1)
		for k, v := range existing {
			ctxValues[k] = v
		}
	} else {
		ctxValues = make(map[string]any, 1)
	}

	// Add new value
	ctxValues[key] = value

	return context.WithValue(ctx, loggerContextKey, ctxValues)
}
