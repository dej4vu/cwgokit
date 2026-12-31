package gormx

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/cloudwego/kitex/pkg/klog"
	kitexzap "github.com/kitex-contrib/obs-opentelemetry/logging/zap"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const defaultSlowThreshold = 200 * time.Millisecond

// LoggerConfig 是 KlogLogger 的配置项。
type LoggerConfig struct {
	// SlowThreshold 慢 SQL 阈值；为 0 时关闭慢 SQL 日志。
	SlowThreshold time.Duration
	// LogLevel 日志级别，默认 logger.Warn。
	LogLevel logger.LogLevel
	// IgnoreRecordNotFoundError 为 true 时，ErrRecordNotFound 不按错误级别输出。
	IgnoreRecordNotFoundError bool
	// ParameterizedQueries 为 true 时，SQL 日志保留占位符而不展开参数。
	ParameterizedQueries bool
}

// DefaultLoggerConfig 返回与 GORM 默认 logger 对齐的配置。
func DefaultLoggerConfig() LoggerConfig {
	return LoggerConfig{
		SlowThreshold: defaultSlowThreshold,
		LogLevel:      logger.Warn,
	}
}

// LoggerOption 修改 KlogLogger 配置。
type LoggerOption func(*LoggerConfig)

// WithSlowThreshold 设置慢 SQL 阈值；为 0 时关闭慢 SQL 日志。
func WithSlowThreshold(d time.Duration) LoggerOption {
	return func(cfg *LoggerConfig) {
		cfg.SlowThreshold = d
	}
}

// WithLogLevel 设置日志级别。
func WithLogLevel(level logger.LogLevel) LoggerOption {
	return func(cfg *LoggerConfig) {
		cfg.LogLevel = level
	}
}

// WithIgnoreRecordNotFoundError 设置是否忽略 ErrRecordNotFound。
func WithIgnoreRecordNotFoundError(ignore bool) LoggerOption {
	return func(cfg *LoggerConfig) {
		cfg.IgnoreRecordNotFoundError = ignore
	}
}

// WithParameterizedQueries 设置 SQL 日志是否保留占位符。
func WithParameterizedQueries(enabled bool) LoggerOption {
	return func(cfg *LoggerConfig) {
		cfg.ParameterizedQueries = enabled
	}
}

// KlogLogger 是基于 klog 的 GORM logger 实现。
//
// 日志通过 klog 的 CtxInfof / CtxWarnf / CtxErrorf 输出，ctx 会透传给日志实现；
// 使用 kitexzap 时会自动携带 trace_id / span_id。kitexzap 按项目约定配置
// zap.AddCaller() + zap.AddCallerSkip(3) 时，KlogLogger 会自动追加 GORM 与 gormx
// 的内部调用帧偏移，使日志 caller 指向发起 SQL 的业务调用位置。
type KlogLogger struct {
	cfg LoggerConfig
}

var (
	_ logger.Interface  = (*KlogLogger)(nil)
	_ gorm.ParamsFilter = (*KlogLogger)(nil)
)

// NewLogger 创建基于 klog 的 GORM logger，默认配置与 GORM 默认 logger 对齐。
//
// 用法示例:
//
//	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
//	    Logger: gormx.NewLogger(gormx.WithLogLevel(logger.Info)),
//	})
func NewLogger(opts ...LoggerOption) *KlogLogger {
	cfg := DefaultLoggerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &KlogLogger{cfg: cfg}
}

// LogMode 返回独立副本，修改级别不会影响原 logger。
func (l *KlogLogger) LogMode(level logger.LogLevel) logger.Interface {
	clone := *l
	clone.cfg.LogLevel = level
	return &clone
}

// Info 按 Info 级别输出日志，仅在 LogLevel >= logger.Info 时生效。
func (l *KlogLogger) Info(ctx context.Context, msg string, data ...interface{}) {
	if l.cfg.LogLevel < logger.Info {
		return
	}
	l.logf(ctx, klog.LevelInfo, msg, data...)
}

// Warn 按 Warn 级别输出日志，仅在 LogLevel >= logger.Warn 时生效。
func (l *KlogLogger) Warn(ctx context.Context, msg string, data ...interface{}) {
	if l.cfg.LogLevel < logger.Warn {
		return
	}
	l.logf(ctx, klog.LevelWarn, msg, data...)
}

// Error 按 Error 级别输出日志，仅在 LogLevel >= logger.Error 时生效。
func (l *KlogLogger) Error(ctx context.Context, msg string, data ...interface{}) {
	if l.cfg.LogLevel < logger.Error {
		return
	}
	l.logf(ctx, klog.LevelError, msg, data...)
}

// Trace 实现 gorm logger.Interface。
func (l *KlogLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	if l.cfg.LogLevel <= logger.Silent {
		return
	}

	elapsed := time.Since(begin)
	switch {
	case err != nil && l.cfg.LogLevel >= logger.Error &&
		(!errors.Is(err, logger.ErrRecordNotFound) || !l.cfg.IgnoreRecordNotFoundError):
		sql, rows := fc()
		l.logf(ctx, klog.LevelError, "%s", formatSQLTrace(err.Error(), elapsed, rows, sql))
	case elapsed > l.cfg.SlowThreshold && l.cfg.SlowThreshold != 0 && l.cfg.LogLevel >= logger.Warn:
		sql, rows := fc()
		prefix := fmt.Sprintf("SLOW SQL >= %v", l.cfg.SlowThreshold)
		l.logf(ctx, klog.LevelWarn, "%s", formatSQLTrace(prefix, elapsed, rows, sql))
	case l.cfg.LogLevel == logger.Info:
		sql, rows := fc()
		l.logf(ctx, klog.LevelInfo, "%s", formatSQLTrace("", elapsed, rows, sql))
	}
}

// ParamsFilter 在 ParameterizedQueries 为 true 时保留 SQL 占位符。
func (l *KlogLogger) ParamsFilter(_ context.Context, sql string, params ...interface{}) (string, []interface{}) {
	if l.cfg.ParameterizedQueries {
		return sql, nil
	}
	return sql, params
}

func formatSQLTrace(prefix string, elapsed time.Duration, rows int64, sql string) string {
	rowsText := "-"
	if rows != -1 {
		rowsText = strconv.FormatInt(rows, 10)
	}
	trace := fmt.Sprintf("[%.3fms] [rows:%s] %s", float64(elapsed.Nanoseconds())/1e6, rowsText, sql)
	if prefix == "" {
		return trace
	}
	return prefix + " " + trace
}

func (l *KlogLogger) logf(ctx context.Context, level klog.Level, format string, args ...any) {
	if ctx == nil {
		ctx = context.Background()
	}

	current := klog.DefaultLogger()
	if zl, ok := current.(*kitexzap.Logger); ok {
		clone := *zl
		clone.SugaredLogger = zl.WithOptions(zap.AddCallerSkip(callerSkip()))
		switch level {
		case klog.LevelWarn:
			clone.CtxWarnf(ctx, format, args...)
		case klog.LevelError:
			clone.CtxErrorf(ctx, format, args...)
		default:
			clone.CtxInfof(ctx, format, args...)
		}
		return
	}

	switch level {
	case klog.LevelWarn:
		klog.CtxWarnf(ctx, format, args...)
	case klog.LevelError:
		klog.CtxErrorf(ctx, format, args...)
	default:
		klog.CtxInfof(ctx, format, args...)
	}
}

// callerSkip 返回 kitexzap 需要额外跳过的内部调用帧数。
//
// kitexzap 按项目约定配置 zap.AddCallerSkip(3) 时，直接调用 klog.CtxInfof 的
// caller 指向调用方；经过 gormx 与 GORM 内部帧后，需要追加 Trace/Info/Warn/Error
// 到第一个业务调用帧之间的内部帧数，caller 才能落回 DAO 调用行。
func callerSkip() int {
	pcs := make([]uintptr, 32)
	n := runtime.Callers(0, pcs)
	frames := runtime.CallersFrames(pcs[:n])

	seenEntry := false
	skip := 0
	for {
		frame, more := frames.Next()
		if !seenEntry {
			if isLoggerEntry(frame.Function) {
				seenEntry = true
			} else if !more {
				break
			} else {
				continue
			}
		}
		if !isInternalSQLFrame(frame) {
			break
		}
		skip++
		if !more {
			break
		}
	}
	return skip
}

func isLoggerEntry(function string) bool {
	if !strings.HasPrefix(function, "github.com/dej4vu/cwgokit/gormx.(*KlogLogger).") {
		return false
	}
	switch function[strings.LastIndex(function, ".")+1:] {
	case "Trace", "Info", "Warn", "Error":
		return true
	default:
		return false
	}
}

func isInternalSQLFrame(frame runtime.Frame) bool {
	if strings.HasPrefix(frame.Function, "gorm.io/gorm.") || strings.HasPrefix(frame.Function, "gorm.io/gorm/") {
		return true
	}
	if strings.HasPrefix(frame.Function, "github.com/dej4vu/cwgokit/gormx.") {
		return true
	}
	return strings.HasSuffix(frame.File, ".gen.go")
}
