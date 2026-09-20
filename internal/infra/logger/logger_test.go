package logger

import (
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// TestHelpers_NilSafe verifies the package-level helpers never panic when the
// global logger L has not been initialised (e.g. before Init() or in tests).
func TestHelpers_NilSafe(t *testing.T) {
	orig := L
	L = nil
	t.Cleanup(func() { L = orig })

	// None of these must panic with a nil logger.
	Debug("debug", zap.String("k", "v"))
	Info("info")
	Warn("warn")
	Error("error", zap.Int("n", 1))
	Cleanup() // also nil-safe
}

// TestHelpers_ForwardWhenInitialized verifies that, once L is set, the helpers
// forward to it at the correct levels.
func TestHelpers_ForwardWhenInitialized(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	orig := L
	L = zap.New(core)
	t.Cleanup(func() { L = orig })

	Debug("d-msg", zap.String("field", "x"))
	Info("i-msg")
	Warn("w-msg")
	Error("e-msg")

	entries := logs.All()
	if len(entries) != 4 {
		t.Fatalf("expected 4 log entries, got %d", len(entries))
	}

	want := []struct {
		level zapcore.Level
		msg   string
	}{
		{zapcore.DebugLevel, "d-msg"},
		{zapcore.InfoLevel, "i-msg"},
		{zapcore.WarnLevel, "w-msg"},
		{zapcore.ErrorLevel, "e-msg"},
	}
	for i, w := range want {
		if entries[i].Level != w.level {
			t.Errorf("entry %d level = %v, want %v", i, entries[i].Level, w.level)
		}
		if entries[i].Message != w.msg {
			t.Errorf("entry %d msg = %q, want %q", i, entries[i].Message, w.msg)
		}
	}

	// Field forwarding sanity check on the Debug entry.
	if got := entries[0].ContextMap()["field"]; got != "x" {
		t.Errorf("debug field = %v, want x", got)
	}
}

// TestDebug_RespectsLevel verifies that a logger built at Info level drops the
// Debug call, mirroring production behaviour when config_debug.yaml is absent.
func TestDebug_RespectsLevel(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	orig := L
	L = zap.New(core)
	t.Cleanup(func() { L = orig })

	Debug("should-be-dropped")
	Info("should-appear")

	if n := logs.FilterMessage("should-be-dropped").Len(); n != 0 {
		t.Fatalf("debug entry should be filtered at Info level, found %d", n)
	}
	if n := logs.FilterMessage("should-appear").Len(); n != 1 {
		t.Fatalf("info entry should appear, found %d", n)
	}
}
