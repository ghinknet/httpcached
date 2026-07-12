package logger

import (
	"httpcached/internal/infra/config"
	"os"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

var L *zap.Logger

func Init() {
	// Set log level
	var level zapcore.Level
	if config.Debug {
		level = zap.DebugLevel
	} else {
		level = zap.InfoLevel
	}

	// Create config
	encoderConfig := zapcore.EncoderConfig{
		TimeKey:        "time",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      "caller",
		FunctionKey:    zapcore.OmitKey,
		MessageKey:     "msg",
		StacktraceKey:  "stacktrace",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    zapcore.CapitalLevelEncoder,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.SecondsDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}

	cores := make([]zapcore.Core, 0)

	stdoutCore := zapcore.NewCore(
		zapcore.NewConsoleEncoder(encoderConfig),
		zapcore.Lock(os.Stdout),
		level,
	)
	cores = append(cores, stdoutCore)

	// Output to log file
	if config.Get().Log.File.All != "" {
		// Normal log output
		fileWriter := &lumberjack.Logger{
			Filename:   config.Get().Log.File.All,
			MaxSize:    config.Get().Log.MaxSize,
			MaxBackups: config.Get().Log.MaxBackups,
			MaxAge:     config.Get().Log.MaxAge,
			Compress:   config.Get().Log.Compress,
			LocalTime:  true,
		}

		fileCore := zapcore.NewCore(
			zapcore.NewJSONEncoder(encoderConfig),
			zapcore.AddSync(fileWriter),
			level,
		)
		cores = append(cores, fileCore)
	}

	if config.Get().Log.File.Err != "" {
		// Error log output
		errWriter := &lumberjack.Logger{
			Filename:   config.Get().Log.File.Err,
			MaxSize:    config.Get().Log.MaxSize,
			MaxBackups: config.Get().Log.MaxBackups,
			MaxAge:     config.Get().Log.MaxAge,
			Compress:   config.Get().Log.Compress,
			LocalTime:  true,
		}
		errCore := zapcore.NewCore(
			zapcore.NewJSONEncoder(encoderConfig),
			zapcore.AddSync(errWriter),
			zapcore.ErrorLevel, // Only record Error、Fatal、Panic
		)
		cores = append(cores, errCore)
	}

	// Create zap core
	core := zapcore.NewTee(cores...)

	// Create zap logger
	L = zap.New(core, zap.AddCaller(), zap.AddStacktrace(zap.ErrorLevel))

	L.Debug("logger initialized")
}

func Cleanup() {
	if L == nil {
		return
	}
	_ = L.Sync()
}

// The helpers below are nil-safe wrappers around the global logger L. They are
// safe to call before Init() (e.g. from unit tests, or very early startup)
// where L is still nil: in that case the call is a no-op instead of panicking
// with a nil-pointer dereference. Prefer these over touching L directly from
// packages that may run in tests.

// Debug logs at DebugLevel if the logger is initialised.
func Debug(msg string, fields ...zap.Field) {
	if L == nil {
		return
	}
	L.Debug(msg, fields...)
}

// Info logs at InfoLevel if the logger is initialised.
func Info(msg string, fields ...zap.Field) {
	if L == nil {
		return
	}
	L.Info(msg, fields...)
}

// Warn logs at WarnLevel if the logger is initialised.
func Warn(msg string, fields ...zap.Field) {
	if L == nil {
		return
	}
	L.Warn(msg, fields...)
}

// Error logs at ErrorLevel if the logger is initialised.
func Error(msg string, fields ...zap.Field) {
	if L == nil {
		return
	}
	L.Error(msg, fields...)
}
