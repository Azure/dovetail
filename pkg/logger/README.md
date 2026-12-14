# Logger package

`pkg/logger` wraps `zerolog` with structured key/value fields, context helpers,
console or JSON output, and runtime level changes.

```go
package main

import (
	"context"
	"os"

	"github.com/Azure/dovetail/pkg/logger"
)

func main() {
	logger.Info("Application started", "port", 8080)

	cfg := logger.DefaultConfig()
	cfg.Output = os.Stderr
	cfg.JSONFormat = true
	log := logger.New(cfg).With("component", "worker")
	ctx := logger.AddToContext(context.Background(), "requestID", "example")
	log.InfoContext(ctx, "Processing request", "items", 3)

	log.SetLevel(logger.LevelDebug)
	if log.IsDebug() {
		log.DebugContext(ctx, "Current level", "threshold", log.GetLevel().String())
	}
}
```

## Configuration

`DefaultConfig()` selects stdout, console output, and `INFO` unless overridden.
`New` checks `DOVETAIL_LOG_LEVEL` first, then `LOG_LEVEL`; a nonempty value
overrides `Config.Level`. `ParseLevel` accepts `DEBUG`, `INFO`, `WARN`,
`WARNING` and `ERROR` case-insensitively. Unknown values resolve to `INFO`.
`SetLevel` changes the threshold shared by a logger and its derived loggers.
Use `IsDebug` before computing expensive arguments, since Go evaluates arguments
before calling the logging method.

For console output, `NoColor` disables color and `PriorityKeys` specifies field
ordering. Non-terminal output also disables color. Set `JSONFormat` for raw JSON.
`AddSource` includes the caller. `DefaultConfig()` disables asynchronous output.

## Fields and context

Use string keys followed by values. `With` binds fields to a derived logger;
`WithGroup` prefixes field names. `AddToContext` and `AddMultipleToContext`
return a context carrying logger fields. Pass that context to `DebugContext`,
`InfoContext`, `WarnContext` or `ErrorContext`. These helpers read the package's
context fields, not arbitrary values stored with `context.WithValue`.
