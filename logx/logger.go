package logx

import (
	"context"

	"github.com/cloudwego/kitex/pkg/klog"
)

// Logger 是 cwgokit 各包使用的最小日志接口。
// 默认实现桥接 Kitex 的 klog，业务方可以通过 SetDefault 替换为自己的 logger。
type Logger interface {
	Tracef(format string, v ...any)
	Debugf(format string, v ...any)
	Infof(format string, v ...any)
	Noticef(format string, v ...any)
	Warnf(format string, v ...any)
	Errorf(format string, v ...any)
	Fatalf(format string, v ...any)

	CtxTracef(ctx context.Context, format string, v ...any)
	CtxDebugf(ctx context.Context, format string, v ...any)
	CtxInfof(ctx context.Context, format string, v ...any)
	CtxNoticef(ctx context.Context, format string, v ...any)
	CtxWarnf(ctx context.Context, format string, v ...any)
	CtxErrorf(ctx context.Context, format string, v ...any)
	CtxFatalf(ctx context.Context, format string, v ...any)
}

// DefaultLogger 是包级默认日志实现。
var DefaultLogger Logger = klogLogger{}

// SetDefault 替换默认 logger；传入 nil 时忽略。
func SetDefault(logger Logger) {
	if logger != nil {
		DefaultLogger = logger
	}
}

type klogLogger struct{}

func (klogLogger) Tracef(format string, v ...any)  { klog.Tracef(format, v...) }
func (klogLogger) Debugf(format string, v ...any)  { klog.Debugf(format, v...) }
func (klogLogger) Infof(format string, v ...any)   { klog.Infof(format, v...) }
func (klogLogger) Noticef(format string, v ...any) { klog.Noticef(format, v...) }
func (klogLogger) Warnf(format string, v ...any)   { klog.Warnf(format, v...) }
func (klogLogger) Errorf(format string, v ...any)  { klog.Errorf(format, v...) }
func (klogLogger) Fatalf(format string, v ...any)  { klog.Fatalf(format, v...) }
func (klogLogger) CtxTracef(ctx context.Context, format string, v ...any) {
	klog.CtxTracef(ctx, format, v...)
}
func (klogLogger) CtxDebugf(ctx context.Context, format string, v ...any) {
	klog.CtxDebugf(ctx, format, v...)
}
func (klogLogger) CtxInfof(ctx context.Context, format string, v ...any) {
	klog.CtxInfof(ctx, format, v...)
}
func (klogLogger) CtxNoticef(ctx context.Context, format string, v ...any) {
	klog.CtxNoticef(ctx, format, v...)
}
func (klogLogger) CtxWarnf(ctx context.Context, format string, v ...any) {
	klog.CtxWarnf(ctx, format, v...)
}
func (klogLogger) CtxErrorf(ctx context.Context, format string, v ...any) {
	klog.CtxErrorf(ctx, format, v...)
}
func (klogLogger) CtxFatalf(ctx context.Context, format string, v ...any) {
	klog.CtxFatalf(ctx, format, v...)
}

func Tracef(format string, v ...any)  { DefaultLogger.Tracef(format, v...) }
func Debugf(format string, v ...any)  { DefaultLogger.Debugf(format, v...) }
func Infof(format string, v ...any)   { DefaultLogger.Infof(format, v...) }
func Noticef(format string, v ...any) { DefaultLogger.Noticef(format, v...) }
func Warnf(format string, v ...any)   { DefaultLogger.Warnf(format, v...) }
func Errorf(format string, v ...any)  { DefaultLogger.Errorf(format, v...) }
func Fatalf(format string, v ...any)  { DefaultLogger.Fatalf(format, v...) }

func CtxTracef(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxTracef(ctx, format, v...)
}
func CtxDebugf(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxDebugf(ctx, format, v...)
}
func CtxInfof(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxInfof(ctx, format, v...)
}
func CtxNoticef(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxNoticef(ctx, format, v...)
}
func CtxWarnf(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxWarnf(ctx, format, v...)
}
func CtxErrorf(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxErrorf(ctx, format, v...)
}
func CtxFatalf(ctx context.Context, format string, v ...any) {
	DefaultLogger.CtxFatalf(ctx, format, v...)
}
