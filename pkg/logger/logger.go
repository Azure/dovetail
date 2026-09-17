// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/diode"
)

// timeFormatOnce guards the write to zerolog.TimeFieldFormat so that
// concurrent calls to New() don't race on the package-level global.
var timeFormatOnce sync.Once

// Level represents log levels (compatible values with slog)
type Level int

const (
	LevelDebug Level = -4
	LevelInfo  Level = 0
	LevelWarn  Level = 4
	LevelError Level = 8
)

// String returns the string representation of the level
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	default:
		return "INFO"
	}
}

// Logger wraps zerolog.Logger with additional functionality
type Logger struct {
	zl     zerolog.Logger
	level  *atomic.Int64  // shared current log level
	group  string         // group prefix for WithGroup support
	fields map[string]any // fields added via With()
}

// Config holds logger configuration
type Config struct {
	Level        Level
	Output       io.Writer
	AddSource    bool
	TimeFormat   string
	NoColor      bool
	PriorityKeys []string // Keys that should be logged first, in the specified order
	JSONFormat   bool     // Use raw JSON output instead of ConsoleWriter (for production)
	DisableAsync bool     // Disable async logging (for testing)
}

// parseLevelFromEnv parses the log level from environment variables and returns the corresponding level.
// Precedence: DOVETAIL_LOG_LEVEL > LOG_LEVEL.
// Returns the level and a boolean indicating if any env var was set.
//
// Deprecated: This function reads env vars directly. New code should use ParseLevel
// with a value resolved through the CLI flag / env var binding system.
func parseLevelFromEnvWithFlag() (Level, bool) {
	levelStr := os.Getenv("DOVETAIL_LOG_LEVEL")
	if levelStr == "" {
		levelStr = os.Getenv("LOG_LEVEL")
	}
	if levelStr == "" {
		return LevelInfo, false // not set
	}

	return ParseLevel(levelStr), true
}

// ParseLevel converts a string log level name to a Level constant.
// Recognized values (case-insensitive): DEBUG, INFO, WARN, WARNING, ERROR.
// Unknown values default to LevelInfo.
func ParseLevel(s string) Level {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "DEBUG":
		return LevelDebug
	case "INFO":
		return LevelInfo
	case "WARN", "WARNING":
		return LevelWarn
	case "ERROR":
		return LevelError
	default:
		return LevelInfo
	}
}

// DefaultConfig returns a default configuration
func DefaultConfig() *Config {
	level := LevelInfo // default level
	if envLevel, isSet := parseLevelFromEnvWithFlag(); isSet {
		level = envLevel
	}

	return &Config{
		Level:        level,
		Output:       os.Stdout,
		AddSource:    false,
		TimeFormat:   "2006-01-02T15:04:05.000000Z",
		NoColor:      !isTerminal(os.Stdout),
		DisableAsync: true, // Prevent goroutine leak from package init
	}
}

// formatLevelLabel converts a zerolog level string to a short 3-character label.
// It is used as zerolog.ConsoleWriter.FormatLevel to match the tint output style.
func formatLevelLabel(i any) string {
	if ll, ok := i.(string); ok {
		switch ll {
		case zerolog.LevelDebugValue:
			return "DBG"
		case zerolog.LevelInfoValue:
			return "INF"
		case zerolog.LevelWarnValue:
			return "WRN"
		case zerolog.LevelErrorValue:
			return "ERR"
		default:
			return strings.ToUpper(ll)[:3]
		}
	}
	return "???"
}

// New creates a new logger with the given configuration
func New(config *Config) *Logger {
	if config == nil {
		config = DefaultConfig()
	}

	if config.Output == nil {
		config.Output = os.Stdout
	}

	// Override log level from environment variable if set
	if envLevel, isSet := parseLevelFromEnvWithFlag(); isSet {
		config.Level = envLevel
	}

	// Create atomic level storage
	levelPtr := new(atomic.Int64)
	levelPtr.Store(int64(config.Level))

	// Configure zerolog time format (once — it's a package-level global)
	if config.TimeFormat != "" {
		timeFormatOnce.Do(func() {
			zerolog.TimeFieldFormat = config.TimeFormat
		})
	}

	// Determine the base writer based on format preference
	var baseWriter io.Writer
	if config.JSONFormat {
		// Raw JSON output for production deployments
		baseWriter = config.Output
	} else {
		// Human-readable console output
		cw := zerolog.ConsoleWriter{
			Out:        config.Output,
			TimeFormat: config.TimeFormat,
			NoColor:    config.NoColor || !isTerminal(config.Output),
			PartsOrder: []string{
				zerolog.TimestampFieldName,
				zerolog.LevelFieldName,
				zerolog.CallerFieldName,
				zerolog.MessageFieldName,
			},
			FieldsOrder: config.PriorityKeys,
		}

		// Configure level format to match tint output (DBG, INF, WRN, ERR)
		cw.FormatLevel = formatLevelLabel
		baseWriter = cw
	}

	// Optionally wrap in diode writer for non-blocking async logging
	var finalWriter = baseWriter
	if !config.DisableAsync {
		// Buffer: 1000 messages, poll interval: 10ms
		finalWriter = diode.NewWriter(baseWriter, 1000, 10*time.Millisecond, func(missed int) {
			fmt.Fprintf(os.Stderr, "logger dropped %d messages\n", missed)
		})
	}

	// Create zerolog logger at debug level (we handle level filtering ourselves)
	zl := zerolog.New(finalWriter).Level(zerolog.DebugLevel).With().Timestamp().Logger()

	if config.AddSource {
		zl = zl.With().Caller().Logger()
	}

	return &Logger{
		zl:     zl,
		level:  levelPtr,
		group:  "",
		fields: nil,
	}
}

// GetLevel returns the current log level (thread-safe)
func (l *Logger) GetLevel() Level {
	return Level(l.level.Load())
}

// SetLevel sets the log level (thread-safe)
func (l *Logger) SetLevel(level Level) {
	l.level.Store(int64(level))
}

// isLevelEnabled checks if a level is enabled using atomic operations
func (l *Logger) isLevelEnabled(level Level) bool {
	currentLevel := l.GetLevel()
	return level >= currentLevel
}

// Default creates a logger with default configuration
func Default() *Logger {
	return New(DefaultConfig())
}

// WithContext returns a new logger with context values
func (l *Logger) WithContext(ctx context.Context) *Logger {
	if ctx == nil {
		return l
	}

	// Extract context values if they exist
	if ctxValues, ok := ctx.Value(loggerContextKey).(map[string]any); ok {
		fields := make(map[string]any, len(l.fields)+len(ctxValues))
		maps.Copy(fields, l.fields)
		maps.Copy(fields, ctxValues)
		return &Logger{zl: l.zl, level: l.level, group: l.group, fields: fields}
	}

	return l
}

// With returns a new logger with the given key-value pairs
func (l *Logger) With(args ...any) *Logger {
	newFields := make(map[string]any)
	if l.fields != nil {
		maps.Copy(newFields, l.fields)
	}

	// Parse new args
	for i := 0; i < len(args)-1; i += 2 {
		if key, ok := args[i].(string); ok {
			newFields[key] = args[i+1]
		}
	}

	return &Logger{
		zl:     l.zl,
		level:  l.level,
		group:  l.group,
		fields: newFields,
	}
}

// WithGroup returns a new logger with the given group name
func (l *Logger) WithGroup(name string) *Logger {
	prefix := name
	if l.group != "" {
		prefix = l.group + "." + name
	}
	return &Logger{
		zl:     l.zl,
		level:  l.level,
		group:  prefix,
		fields: l.fields,
	}
}

// Level checking methods to avoid expensive log operations
func (l *Logger) IsDebug() bool {
	return l.isLevelEnabled(LevelDebug)
}

func (l *Logger) IsInfo() bool {
	return l.isLevelEnabled(LevelInfo)
}

func (l *Logger) IsWarn() bool {
	return l.isLevelEnabled(LevelWarn)
}

func (l *Logger) IsError() bool {
	return l.isLevelEnabled(LevelError)
}

// addArgsToEvent adds slog-style args to a zerolog event
func (l *Logger) addArgsToEvent(event *zerolog.Event, ctx context.Context, args ...any) *zerolog.Event {
	var ctxValues map[string]any
	if ctx != nil {
		ctxValues, _ = ctx.Value(loggerContextKey).(map[string]any)
	}
	// First add any fields from With()
	if l.fields != nil {
		for k, v := range l.fields {
			if _, overridden := ctxValues[k]; overridden {
				continue
			}
			key := k
			if l.group != "" {
				key = l.group + "." + k
			}
			event = addValueToEvent(event, key, v)
		}
	}

	for name, value := range ctxValues {
		key := name
		if l.group != "" {
			key = l.group + "." + name
		}
		event = addValueToEvent(event, key, value)
	}

	// Then add args from this call
	for i := 0; i < len(args)-1; i += 2 {
		key, ok := args[i].(string)
		if !ok {
			continue
		}
		if l.group != "" {
			key = l.group + "." + key
		}
		value := args[i+1]
		event = addValueToEvent(event, key, value)
	}
	return event
}

// addValueToEvent adds a single value to a zerolog event based on its type
func addValueToEvent(event *zerolog.Event, key string, value any) *zerolog.Event {
	switch v := value.(type) {
	case string:
		return event.Str(key, v)
	case int:
		return event.Int(key, v)
	case int8:
		return event.Int8(key, v)
	case int16:
		return event.Int16(key, v)
	case int32:
		return event.Int32(key, v)
	case int64:
		return event.Int64(key, v)
	case uint:
		return event.Uint(key, v)
	case uint8:
		return event.Uint8(key, v)
	case uint16:
		return event.Uint16(key, v)
	case uint32:
		return event.Uint32(key, v)
	case uint64:
		return event.Uint64(key, v)
	case float32:
		return event.Float32(key, v)
	case float64:
		return event.Float64(key, v)
	case bool:
		return event.Bool(key, v)
	case time.Duration:
		return event.Str(key, v.String())
	case time.Time:
		return event.Time(key, v)
	case error:
		return event.AnErr(key, v)
	case []byte:
		return event.Bytes(key, v)
	case fmt.Stringer:
		return event.Stringer(key, v)
	default:
		return event.Interface(key, v)
	}
}

// Debug logs at debug level
func (l *Logger) Debug(msg string, args ...any) {
	if !l.isLevelEnabled(LevelDebug) {
		return
	}
	event := l.zl.Debug()
	l.addArgsToEvent(event, nil, args...).Msg(msg)
}

// DebugContext logs at debug level with context
func (l *Logger) DebugContext(ctx context.Context, msg string, args ...any) {
	if !l.isLevelEnabled(LevelDebug) {
		return
	}
	event := l.zl.Debug()
	l.addArgsToEvent(event, ctx, args...).Msg(msg)
}

// Info logs at info level
func (l *Logger) Info(msg string, args ...any) {
	if !l.isLevelEnabled(LevelInfo) {
		return
	}
	event := l.zl.Info()
	l.addArgsToEvent(event, nil, args...).Msg(msg)
}

// InfoContext logs at info level with context
func (l *Logger) InfoContext(ctx context.Context, msg string, args ...any) {
	if !l.isLevelEnabled(LevelInfo) {
		return
	}
	event := l.zl.Info()
	l.addArgsToEvent(event, ctx, args...).Msg(msg)
}

// Warn logs at warn level
func (l *Logger) Warn(msg string, args ...any) {
	if !l.isLevelEnabled(LevelWarn) {
		return
	}
	event := l.zl.Warn()
	l.addArgsToEvent(event, nil, args...).Msg(msg)
}

// WarnContext logs at warn level with context
func (l *Logger) WarnContext(ctx context.Context, msg string, args ...any) {
	if !l.isLevelEnabled(LevelWarn) {
		return
	}
	event := l.zl.Warn()
	l.addArgsToEvent(event, ctx, args...).Msg(msg)
}

// Error logs at error level
func (l *Logger) Error(msg string, args ...any) {
	if !l.isLevelEnabled(LevelError) {
		return
	}
	event := l.zl.Error()
	l.addArgsToEvent(event, nil, args...).Msg(msg)
}

// ErrorContext logs at error level with context
func (l *Logger) ErrorContext(ctx context.Context, msg string, args ...any) {
	if !l.isLevelEnabled(LevelError) {
		return
	}
	event := l.zl.Error()
	l.addArgsToEvent(event, ctx, args...).Msg(msg)
}

// cloneContextValues returns a mutable copy of the logger values stored in ctx,
// pre-sized to hold extraCap additional entries. If ctx is nil it is replaced
// with context.Background().
func cloneContextValues(ctx context.Context, extraCap int) (context.Context, map[string]any) {
	if ctx == nil {
		ctx = context.Background()
	}

	existing, _ := ctx.Value(loggerContextKey).(map[string]any)
	ctxValues := make(map[string]any, len(existing)+extraCap)
	maps.Copy(ctxValues, existing)
	return ctx, ctxValues
}

// AddToContext adds key-value pairs to the context for logging
func AddToContext(ctx context.Context, key string, value any) context.Context {
	ctx, ctxValues := cloneContextValues(ctx, 1)
	ctxValues[key] = value
	return context.WithValue(ctx, loggerContextKey, ctxValues)
}

// AddMultipleToContext adds multiple key-value pairs to the context for logging
func AddMultipleToContext(ctx context.Context, keyValues ...any) context.Context {
	if len(keyValues)%2 != 0 {
		panic("keyValues must be pairs of key-value")
	}

	ctx, ctxValues := cloneContextValues(ctx, len(keyValues)/2)

	for i := 0; i < len(keyValues); i += 2 {
		key, ok := keyValues[i].(string)
		if !ok {
			panic("keys must be strings")
		}
		ctxValues[key] = keyValues[i+1]
	}

	return context.WithValue(ctx, loggerContextKey, ctxValues)
}

// Global logger instance
var defaultLogger = Default()

// SetDefault sets the default logger
func SetDefault(l *Logger) {
	defaultLogger = l
}

// GetDefault returns the default logger
func GetDefault() *Logger {
	return defaultLogger
}

// Package-level convenience functions using the default logger
func Debug(msg string, args ...any) {
	defaultLogger.Debug(msg, args...)
}

func DebugContext(ctx context.Context, msg string, args ...any) {
	defaultLogger.DebugContext(ctx, msg, args...)
}

func Info(msg string, args ...any) {
	defaultLogger.Info(msg, args...)
}

func InfoContext(ctx context.Context, msg string, args ...any) {
	defaultLogger.InfoContext(ctx, msg, args...)
}

func Warn(msg string, args ...any) {
	defaultLogger.Warn(msg, args...)
}

func WarnContext(ctx context.Context, msg string, args ...any) {
	defaultLogger.WarnContext(ctx, msg, args...)
}

func Error(msg string, args ...any) {
	defaultLogger.Error(msg, args...)
}

func ErrorContext(ctx context.Context, msg string, args ...any) {
	defaultLogger.ErrorContext(ctx, msg, args...)
}

// Package-level level checking functions using the default logger
func IsDebug() bool {
	return defaultLogger.IsDebug()
}

func IsInfo() bool {
	return defaultLogger.IsInfo()
}

func IsWarn() bool {
	return defaultLogger.IsWarn()
}

func IsError() bool {
	return defaultLogger.IsError()
}

// Package-level GetLevel returns the current log level of the default logger
func GetLevel() Level {
	return defaultLogger.GetLevel()
}

// Package-level SetLevel sets the log level of the default logger
func SetLevel(level Level) {
	defaultLogger.SetLevel(level)
}

// SetupSignalHandler sets up a signal handler for runtime log level changes.
// This allows toggling between INFO and DEBUG levels using SIGUSR1.
// The returned cancel function stops the handler goroutine and releases resources.
func SetupSignalHandler() (cancel func()) {
	c := make(chan os.Signal, 1)
	done := make(chan struct{})
	signal.Notify(c, syscall.SIGUSR1)
	go func() {
		defer close(done)
		for sig := range c {
			if sig == nil {
				return
			}
			currentLevel := GetLevel()
			if currentLevel == LevelInfo {
				SetLevel(LevelDebug)
				Info("Debug mode enabled via signal")
			} else {
				SetLevel(LevelInfo)
				Info("Debug mode disabled via signal")
			}
		}
	}()
	return func() {
		signal.Stop(c)
		close(c)
		<-done
	}
}
