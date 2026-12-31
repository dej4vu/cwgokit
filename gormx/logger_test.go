package gormx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/dej4vu/cwgokit/gormx"
	kitexzap "github.com/kitex-contrib/obs-opentelemetry/logging/zap"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type user struct {
	ID   uint
	Name string
}

type logEntry struct {
	Level   string `json:"level"`
	Msg     string `json:"msg"`
	Caller  string `json:"caller"`
	TraceID string `json:"trace_id"`
	SpanID  string `json:"span_id"`
}

// setupKlog 将全局 klog 替换为写入 buffer 的 kitexzap，并模拟线上
// zap.AddCaller() + zap.AddCallerSkip(3) 配置。
func setupKlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	previous := klog.DefaultLogger()
	t.Cleanup(func() {
		klog.SetLogger(previous)
	})

	buf := &bytes.Buffer{}
	logger := kitexzap.NewLogger(
		kitexzap.WithCoreEnc(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())),
		kitexzap.WithZapOptions(zap.AddCaller(), zap.AddCallerSkip(3)),
	)
	logger.SetOutput(buf)
	klog.SetLogger(logger)
	klog.SetLevel(klog.LevelDebug)
	return buf
}

func newTestDB(t *testing.T, sqlLogger gormlogger.Interface) *gorm.DB {
	t.Helper()
	dsn := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatalf("gorm.Open: %v", err)
	}
	t.Cleanup(func() {
		sqlDB, err := db.DB()
		if err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := db.AutoMigrate(&user{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	db.Logger = sqlLogger
	return db
}

func parseLogs(t *testing.T, buf *bytes.Buffer) []logEntry {
	t.Helper()
	var entries []logEntry
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry logEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal log %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func trimmedCallerPath(file string) string {
	idx := strings.LastIndexByte(file, '/')
	if idx < 0 {
		return file
	}
	idx = strings.LastIndexByte(file[:idx], '/')
	if idx < 0 {
		return file
	}
	return file[idx+1:]
}

func TestKlogLoggerCallerIsDAOCallSite(t *testing.T) {
	t.Run("First", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
		ctx := context.Background()
		if err := db.WithContext(ctx).Create(&user{Name: "alice"}).Error; err != nil {
			t.Fatalf("seed user: %v", err)
		}
		buf.Reset()

		var got user
		_, file, line, _ := runtime.Caller(0)
		err := db.WithContext(ctx).Where("id = ?", 1).First(&got).Error
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		if err != nil {
			t.Fatalf("query user: %v", err)
		}
		assertCaller(t, buf, expectedCaller, "SELECT")
	})

	t.Run("Find", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
		ctx := context.Background()
		if err := db.WithContext(ctx).Create(&user{Name: "alice"}).Error; err != nil {
			t.Fatalf("seed user: %v", err)
		}
		buf.Reset()

		var got []user
		_, file, line, _ := runtime.Caller(0)
		err := db.WithContext(ctx).Where("name = ?", "alice").Find(&got).Error
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		if err != nil {
			t.Fatalf("find users: %v", err)
		}
		assertCaller(t, buf, expectedCaller, "SELECT")
	})

	t.Run("Create", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
		ctx := context.Background()

		_, file, line, _ := runtime.Caller(0)
		err := db.WithContext(ctx).Create(&user{Name: "bob"}).Error
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		if err != nil {
			t.Fatalf("create user: %v", err)
		}
		assertCaller(t, buf, expectedCaller, "INSERT")
	})

	t.Run("gorm internal error", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
		ctx := context.Background()

		_, file, line, _ := runtime.Caller(0)
		row := db.Session(&gorm.Session{DryRun: true}).WithContext(ctx).Where("id = ?", 1).Row()
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		_ = row
		entries := parseLogs(t, buf)
		if len(entries) == 0 {
			t.Fatal("no log entries captured")
		}
		foundDryRun := false
		for _, entry := range entries {
			if entry.Caller != expectedCaller {
				t.Fatalf("caller = %q, want %q (msg=%q)", entry.Caller, expectedCaller, entry.Msg)
			}
			if entry.Level == "error" && strings.Contains(entry.Msg, "dry run mode unsupported") {
				foundDryRun = true
			}
		}
		if !foundDryRun {
			t.Fatalf("logs missing dry run error: %s", buf.String())
		}
	})
}

func assertCaller(t *testing.T, buf *bytes.Buffer, expectedCaller, wantMsg string) {
	t.Helper()
	entries := parseLogs(t, buf)
	if len(entries) != 1 {
		t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
	}
	if entries[0].Caller != expectedCaller {
		t.Fatalf("caller = %q, want %q (msg=%q)", entries[0].Caller, expectedCaller, entries[0].Msg)
	}
	if !strings.Contains(entries[0].Msg, wantMsg) {
		t.Fatalf("msg = %q, want it to contain %q", entries[0].Msg, wantMsg)
	}
}

func TestKlogLoggerTraceLevels(t *testing.T) {
	t.Run("silent", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Silent)))
		var got user
		if err := db.First(&got).Error; err != nil && err != gorm.ErrRecordNotFound {
			t.Fatalf("query: %v", err)
		}
		if buf.Len() != 0 {
			t.Fatalf("silent logger output = %q, want empty", buf.String())
		}
	})

	t.Run("info", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
		if err := db.Create(&user{Name: "alice"}).Error; err != nil {
			t.Fatalf("seed user: %v", err)
		}
		buf.Reset()

		var got user
		_, file, line, _ := runtime.Caller(0)
		if err := db.First(&got).Error; err != nil {
			t.Fatalf("query: %v", err)
		}
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		entries := parseLogs(t, buf)
		if len(entries) != 1 {
			t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
		}
		entry := entries[0]
		if entry.Level != "info" {
			t.Fatalf("level = %q, want info", entry.Level)
		}
		if !strings.Contains(entry.Msg, "[rows:1]") {
			t.Fatalf("msg missing rows: %q", entry.Msg)
		}
		if !strings.Contains(entry.Msg, "SELECT") {
			t.Fatalf("msg missing SQL: %q", entry.Msg)
		}
		if !strings.Contains(entry.Msg, "ms]") {
			t.Fatalf("msg missing elapsed time: %q", entry.Msg)
		}
		if entry.Caller != expectedCaller {
			t.Fatalf("caller = %q, want %q", entry.Caller, expectedCaller)
		}
	})

	t.Run("slow warn", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(
			gormx.WithLogLevel(gormlogger.Warn),
			gormx.WithSlowThreshold(time.Nanosecond),
		))
		if err := db.Create(&user{Name: "alice"}).Error; err != nil {
			t.Fatalf("seed user: %v", err)
		}
		buf.Reset()

		var got user
		_, file, line, _ := runtime.Caller(0)
		if err := db.First(&got).Error; err != nil {
			t.Fatalf("query: %v", err)
		}
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		entries := parseLogs(t, buf)
		if len(entries) != 1 {
			t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
		}
		entry := entries[0]
		if entry.Level != "warn" {
			t.Fatalf("level = %q, want warn", entry.Level)
		}
		if !strings.Contains(entry.Msg, "SLOW SQL >= 1ns") {
			t.Fatalf("msg missing slow threshold: %q", entry.Msg)
		}
		if !strings.Contains(entry.Msg, "[rows:1]") || !strings.Contains(entry.Msg, "SELECT") {
			t.Fatalf("msg missing rows or SQL: %q", entry.Msg)
		}
		if entry.Caller != expectedCaller {
			t.Fatalf("caller = %q, want %q", entry.Caller, expectedCaller)
		}
	})

	t.Run("error", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Error)))
		var got user
		_, file, line, _ := runtime.Caller(0)
		err := db.First(&got, 999).Error
		expectedCaller := fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1)
		if err == nil {
			t.Fatal("query missing user: want ErrRecordNotFound")
		}
		entries := parseLogs(t, buf)
		if len(entries) != 1 {
			t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
		}
		entry := entries[0]
		if entry.Level != "error" {
			t.Fatalf("level = %q, want error", entry.Level)
		}
		if !strings.Contains(entry.Msg, "record not found") {
			t.Fatalf("msg missing error: %q", entry.Msg)
		}
		if !strings.Contains(entry.Msg, "[rows:0]") || !strings.Contains(entry.Msg, "SELECT") {
			t.Fatalf("msg missing rows or SQL: %q", entry.Msg)
		}
		if entry.Caller != expectedCaller {
			t.Fatalf("caller = %q, want %q", entry.Caller, expectedCaller)
		}
	})

	t.Run("ignore record not found", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(
			gormx.WithLogLevel(gormlogger.Warn),
			gormx.WithIgnoreRecordNotFoundError(true),
		))
		var got user
		if err := db.First(&got, 999).Error; err == nil {
			t.Fatal("query missing user: want ErrRecordNotFound")
		}
		if buf.Len() != 0 {
			t.Fatalf("ignored ErrRecordNotFound output = %q, want empty", buf.String())
		}
	})

	t.Run("ignore record not found falls back to info", func(t *testing.T) {
		buf := setupKlog(t)
		db := newTestDB(t, gormx.NewLogger(
			gormx.WithLogLevel(gormlogger.Info),
			gormx.WithIgnoreRecordNotFoundError(true),
		))
		var got user
		if err := db.First(&got, 999).Error; err == nil {
			t.Fatal("query missing user: want ErrRecordNotFound")
		}
		entries := parseLogs(t, buf)
		if len(entries) != 1 {
			t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
		}
		if entries[0].Level != "info" {
			t.Fatalf("level = %q, want info", entries[0].Level)
		}
	})

	t.Run("ignore record not found keeps other errors", func(t *testing.T) {
		buf := setupKlog(t)
		logger := gormx.NewLogger(
			gormx.WithLogLevel(gormlogger.Error),
			gormx.WithIgnoreRecordNotFoundError(true),
		)
		logger.Trace(context.Background(), time.Now(), func() (string, int64) {
			return "UPDATE users SET name = 'bob'", 1
		}, errors.New("connection refused"))

		entries := parseLogs(t, buf)
		if len(entries) != 1 {
			t.Fatalf("got %d log entries, want 1: %s", len(entries), buf.String())
		}
		if entries[0].Level != "error" {
			t.Fatalf("level = %q, want error", entries[0].Level)
		}
		if !strings.Contains(entries[0].Msg, "connection refused") || !strings.Contains(entries[0].Msg, "UPDATE") {
			t.Fatalf("msg missing error or SQL: %q", entries[0].Msg)
		}
	})
}

func TestKlogLoggerFCCalledOnlyWhenLogging(t *testing.T) {
	buf := setupKlog(t)
	called := 0
	fc := func() (string, int64) {
		called++
		return "SELECT 1", 1
	}

	cases := []struct {
		name      string
		logger    *gormx.KlogLogger
		err       error
		wantCalls int
	}{
		{
			name:      "silent",
			logger:    gormx.NewLogger(gormx.WithLogLevel(gormlogger.Silent)),
			wantCalls: 0,
		},
		{
			name:      "warn below slow threshold",
			logger:    gormx.NewLogger(gormx.WithLogLevel(gormlogger.Warn)),
			wantCalls: 0,
		},
		{
			name: "ignored not found",
			logger: gormx.NewLogger(
				gormx.WithLogLevel(gormlogger.Error),
				gormx.WithIgnoreRecordNotFoundError(true),
			),
			err:       gormlogger.ErrRecordNotFound,
			wantCalls: 0,
		},
		{
			name:      "info",
			logger:    gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)),
			wantCalls: 1,
		},
		{
			name:      "error",
			logger:    gormx.NewLogger(gormx.WithLogLevel(gormlogger.Error)),
			err:       gormlogger.ErrRecordNotFound,
			wantCalls: 1,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			called = 0
			buf.Reset()
			tt.logger.Trace(context.Background(), time.Now(), fc, tt.err)
			if called != tt.wantCalls {
				t.Fatalf("fc called %d times, want %d", called, tt.wantCalls)
			}
		})
	}
}

func TestKlogLoggerLogModeIndependent(t *testing.T) {
	buf := setupKlog(t)
	logger := gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info))
	silent := logger.LogMode(gormlogger.Silent)
	if silent == logger {
		t.Fatal("LogMode returned the original logger, want a copy")
	}

	fc := func() (string, int64) { return "SELECT 1", 1 }
	logger.Trace(context.Background(), time.Now(), fc, nil)
	if buf.Len() == 0 {
		t.Fatal("original logger stopped logging after LogMode, want independent copy")
	}

	buf.Reset()
	silent.Trace(context.Background(), time.Now(), fc, nil)
	if buf.Len() != 0 {
		t.Fatalf("silent LogMode copy output = %q, want empty", buf.String())
	}

	buf.Reset()
	logger.Trace(context.Background(), time.Now(), fc, nil)
	if buf.Len() == 0 {
		t.Fatal("original logger output is empty after silent copy logged")
	}
}

func TestKlogLoggerContextPropagation(t *testing.T) {
	buf := setupKlog(t)
	provider := trace.NewTracerProvider(trace.WithSampler(trace.AlwaysSample()))
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
	})
	tracer := provider.Tracer("gormx-test")
	ctx, span := tracer.Start(context.Background(), "sql")
	t.Cleanup(func() {
		span.End()
	})
	spanContext := span.SpanContext()

	db := newTestDB(t, gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info)))
	var got user
	if err := db.WithContext(ctx).First(&got).Error; err != nil && err != gorm.ErrRecordNotFound {
		t.Fatalf("query: %v", err)
	}

	entries := parseLogs(t, buf)
	if len(entries) == 0 {
		t.Fatal("no log entries captured")
	}
	for _, entry := range entries {
		if entry.TraceID != spanContext.TraceID().String() {
			t.Fatalf("trace_id = %q, want %q", entry.TraceID, spanContext.TraceID())
		}
		if entry.SpanID != spanContext.SpanID().String() {
			t.Fatalf("span_id = %q, want %q", entry.SpanID, spanContext.SpanID())
		}
	}

	t.Run("info warn error pass ctx", func(t *testing.T) {
		buf.Reset()
		logger := gormx.NewLogger(gormx.WithLogLevel(gormlogger.Info))
		_, file, line, _ := runtime.Caller(0)
		logger.Info(ctx, "info %s", "message")
		logger.Warn(ctx, "warn %s", "message")
		logger.Error(ctx, "error %s", "message")
		wantCallers := []string{
			fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+1),
			fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+2),
			fmt.Sprintf("%s:%d", trimmedCallerPath(file), line+3),
		}

		entries := parseLogs(t, buf)
		if len(entries) != 3 {
			t.Fatalf("got %d log entries, want 3: %s", len(entries), buf.String())
		}
		wantLevels := []string{"info", "warn", "error"}
		for i, entry := range entries {
			if entry.Level != wantLevels[i] {
				t.Fatalf("entry[%d] level = %q, want %q", i, entry.Level, wantLevels[i])
			}
			if entry.TraceID != spanContext.TraceID().String() {
				t.Fatalf("entry[%d] trace_id = %q, want %q", i, entry.TraceID, spanContext.TraceID())
			}
			if entry.SpanID != spanContext.SpanID().String() {
				t.Fatalf("entry[%d] span_id = %q, want %q", i, entry.SpanID, spanContext.SpanID())
			}
			if entry.Caller != wantCallers[i] {
				t.Fatalf("entry[%d] caller = %q, want %q", i, entry.Caller, wantCallers[i])
			}
		}
	})
}

func TestKlogLoggerParameterizedQueries(t *testing.T) {
	ctx := context.Background()
	parameterized := gormx.NewLogger(gormx.WithParameterizedQueries(true))
	sql, params := parameterized.ParamsFilter(ctx, "SELECT * FROM users WHERE id = ?", 1)
	if sql != "SELECT * FROM users WHERE id = ?" || params != nil {
		t.Fatalf("ParamsFilter() = (%q, %v), want (sql, nil)", sql, params)
	}

	plain := gormx.NewLogger()
	sql, params = plain.ParamsFilter(ctx, "SELECT * FROM users WHERE id = ?", 1)
	if sql != "SELECT * FROM users WHERE id = ?" || len(params) != 1 || params[0] != 1 {
		t.Fatalf("ParamsFilter() = (%q, %v), want (sql, [1])", sql, params)
	}
}

func TestDefaultLoggerConfig(t *testing.T) {
	cfg := gormx.DefaultLoggerConfig()
	if cfg.SlowThreshold != 200*time.Millisecond {
		t.Fatalf("SlowThreshold = %v, want 200ms", cfg.SlowThreshold)
	}
	if cfg.LogLevel != gormlogger.Warn {
		t.Fatalf("LogLevel = %v, want Warn", cfg.LogLevel)
	}
	if cfg.IgnoreRecordNotFoundError {
		t.Fatal("IgnoreRecordNotFoundError = true, want false")
	}
	if cfg.ParameterizedQueries {
		t.Fatal("ParameterizedQueries = true, want false")
	}
}
