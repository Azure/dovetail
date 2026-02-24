# Logger Package

A structured logging package for Go built on top of `log/slog` with support for colored terminal output, context-aware
logging, and **runtime log level changes**.

## Features

- 🎨 **Colored terminal output** with customizable priority key ordering
- 📝 **Structured logging** using key-value pairs
- 🔄 **Runtime log level changes** without restarting the process
- 🌍 **Context-aware logging** with automatic context value extraction
- ⚡ **Performance optimized** with level checking to avoid expensive operations
- 🔧 **Environment variable configuration** (`LOG_LEVEL`)
- 🎯 **Four log levels**: DEBUG, INFO, WARN, ERROR

## Quick Start

```go
package main

import (
	"context"
	"dovetail/logger"
)

func main() {
	// Use default logger
	logger.Info("Application started", "version", "1.0.0", "port", 8080)

	// Create custom logger
	log := logger.New(&logger.Config{
		Level:     logger.LevelDebug,
		AddSource: true,
		NoColor:   false,
	})

	log.Debug("Debug information", "user_id", 123, "action", "login")
	log.Warn("Warning message", "memory_usage", "85%")
	log.Error("Error occurred", "error", "connection failed", "retry_count", 3)
}
```

## Runtime Log Level Changes

One of the key features is the ability to change log levels at runtime without restarting your application:

```go
package main

import (
	"dovetail/logger"
	"fmt"
	"time"
)

func main() {
	// Create logger with INFO level
	log := logger.New(&logger.Config{
		Level: logger.LevelInfo,
	})

	// These won't be logged initially (level is INFO)
	log.Debug("This won't appear")

	// This will be logged
	log.Info("Application started")

	// Change log level at runtime to DEBUG
	log.SetLevel(logger.LevelDebug)
	fmt.Printf("Current log level: %s\n", log.GetLevelString())

	// Now debug messages will appear
	log.Debug("Debug mode enabled")
	log.Info("Still logging info messages")

	// Level checking methods for performance
	if log.IsDebug() {
		expensiveData := computeExpensiveData()
		log.Debug("Expensive debug info", "data", expensiveData)
	}
}

func computeExpensiveData() string {
	time.Sleep(100 * time.Millisecond)
	return "expensive computation result"
}
```

## HTTP Endpoint for Log Level Management

Here's how to implement an HTTP endpoint to change log levels remotely:

```go
package main

import (
	"dovetail/logger"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

var appLogger *logger.Logger

func init() {
	appLogger = logger.New(&logger.Config{
		Level: logger.LevelInfo,
	})
}

func logLevelHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// Get current log level
		response := map[string]string{
			"level": appLogger.GetLevelString(),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)

	case http.MethodPost:
		// Set new log level
		var request struct {
			Level string `json:"level"`
		}

		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}

		if level, ok := logger.ParseLevel(request.Level); ok {
			appLogger.SetLevel(level)
			appLogger.Info("Log level changed", "new_level", strings.ToUpper(request.Level))

			response := map[string]string{
				"message": "Log level updated successfully",
				"level":   appLogger.GetLevelString(),
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(response)
		} else {
			http.Error(w, "Invalid log level", http.StatusBadRequest)
		}
	}
}

func main() {
	http.HandleFunc("/loglevel", logLevelHandler)

	appLogger.Info("Server starting", "port", 8080)

	// Example usage:
	// GET  http://localhost:8080/loglevel        - Get current level
	// POST http://localhost:8080/loglevel {"level": "debug"} - Set to debug

	if err := http.ListenAndServe(":8080", nil); err != nil {
		appLogger.Error("Server failed", "error", err)
	}
}
```

## Configuration

### Environment Variables

Set the `LOG_LEVEL` environment variable to control the default log level:

```bash
export LOG_LEVEL=DEBUG
go run main.go

# Or inline
LOG_LEVEL=DEBUG go run main.go
```

### Configuration Options

```go
config := &logger.Config{
Level:        logger.LevelDebug, // Log level
Output:       os.Stdout, // Output destination
AddSource:    true,      // Include source location
TimeFormat:   "15:04:05.000",         // Custom time format
NoColor:      false,                  // Disable colored output
PriorityKeys: []string{"user_id", "request_id"}, // Keys to show first
}

log := logger.New(config)
```

## Log Levels

| Level | Value | Description         |
|-------|-------|---------------------|
| DEBUG | -4    | Debug information   |
| INFO  | 0     | General information |
| WARN  | 4     | Warning messages    |
| ERROR | 8     | Error messages      |

## Context-Aware Logging

Add context values that will be automatically included in log messages:

```go
func handleRequest(ctx context.Context) {
// Add values to context
ctx = logger.AddToContext(ctx, "request_id", "req-123")
ctx = logger.AddToContext(ctx, "user_id", 456)

// Or add multiple at once
ctx = logger.AddMultipleToContext(ctx,
"trace_id", "trace-789",
"session_id", "sess-abc",
)

log := logger.Default()

// Context values will be automatically included
log.InfoContext(ctx, "Processing request")
log.DebugContext(ctx, "Request details", "method", "POST", "path", "/api/users")
}
```

## Performance Optimization

Use level checking methods to avoid expensive operations:

```go
log := logger.Default()

// Bad: Always processes expensive operation
log.Debug("User data", "data", fetchExpensiveUserData())

// Good: Only processes when debug is enabled
if log.IsDebug() {
userData := fetchExpensiveUserData()
log.Debug("User data", "data", userData)
}

// Available level checks
if log.IsDebug() { /* ... */ }
if log.IsInfo()  { /* ... */ }
if log.IsWarn()  { /* ... */ }
if log.IsError() { /* ... */ }
```

## Colored Output

The logger automatically detects terminal capabilities and enables colored output. You can customize the priority of
certain keys:

```go
config := &logger.Config{
Level: logger.LevelInfo,
PriorityKeys: []string{"request_id", "user_id", "error"}, // These appear first
}

log := logger.New(config)
log.Info("Request processed",
"status", "success",
"user_id", 123, // Will appear early due to priority
"duration", "45ms",
"request_id", "req-456", // Will appear first due to priority
)
```

## Package-Level Functions

For convenience, the package provides global functions using a default logger:

```go
import "dovetail/logger"

// Direct usage without creating logger instance
logger.Info("Application started")
logger.Debug("Debug message", "key", "value")
logger.Error("Error occurred", "error", err)

// Context versions
ctx := context.Background()
logger.InfoContext(ctx, "Request processed")

// Level checking
if logger.IsDebug() {
logger.Debug("Expensive debug operation")
}

// Change global logger level
logger.GetDefault().SetLevel(logger.LevelDebug)
```

## Best Practices

1. **Use structured logging**: Always use key-value pairs instead of formatted strings
   ```go
   // Good
   log.Info("User login", "user_id", 123, "ip", "192.168.1.1")
   
   // Avoid
   log.Info(fmt.Sprintf("User %d logged in from %s", 123, "192.168.1.1"))
   ```

2. **Check levels for expensive operations**: Use `IsDebug()`, etc.
   ```go
   if log.IsDebug() {
       complexData := generateComplexDebugData()
       log.Debug("Complex debug info", "data", complexData)
   }
   ```

3. **Use context for request correlation**: Add request IDs, user IDs, etc. to context
   ```go
   ctx = logger.AddToContext(ctx, "request_id", requestID)
   log.InfoContext(ctx, "Processing request")
   ```

4. **Implement runtime level changes**: Add HTTP endpoints or signal handlers for production debugging
   ```go
   // HTTP endpoint example (see above)
   // Signal handler example
   go func() {
       c := make(chan os.Signal, 1)
       signal.Notify(c, syscall.SIGUSR1)
       for range c {
           currentLevel := log.GetLevel()
           if currentLevel == logger.LevelInfo {
               log.SetLevel(logger.LevelDebug)
               log.Info("Debug mode enabled via signal")
           } else {
               log.SetLevel(logger.LevelInfo)
               log.Info("Debug mode disabled via signal")
           }
       }
   }()
   ```

## Thread Safety

All logger operations are thread-safe. The runtime level changes use atomic operations for optimal performance:

```go
// Safe to call from multiple goroutines
log.SetLevel(logger.LevelDebug)
level := log.GetLevel()
levelStr := log.GetLevelString()
```
