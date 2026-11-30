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
//
// 默认值 klogLogger 直接转发给 klog 当前的 FullLogger。klog 的默认实现按固定
// 栈深度记录 file:line，所以包级函数在默认实现下会跳过 klogLogger 这一层，
// 保证日志位置指向真正的调用方。自定义 logger 如需记录调用位置，需要自行
// 处理包装层带来的栈深度差异。
var DefaultLogger Logger = klogLogger{}

// SetDefault 替换默认 logger；传入 nil 时忽略。
//
// 如果只是继续使用 Kitex 的日志实现，应直接配置 klog（klog.SetLogger /
// klog.SetOutput），不要传入 klog.DefaultLogger()，否则会多一层包装，
// 日志中的 file:line 会落到 logx 的包装函数上。
func SetDefault(logger Logger) {
	if logger != nil {
		DefaultLogger = logger
	}
}

type klogLogger struct{}

// 以下方法调用 klog.DefaultLogger() 而不是 klog.Xxxf：前者与业务代码直接调用
// klog.Xxxf 的栈深度一致，后者会多一层 klog 的全局函数帧。
func (klogLogger) Tracef(format string, v ...any) {
	klog.DefaultLogger().Tracef(format, v...)
}
func (klogLogger) Debugf(format string, v ...any) {
	klog.DefaultLogger().Debugf(format, v...)
}
func (klogLogger) Infof(format string, v ...any) {
	klog.DefaultLogger().Infof(format, v...)
}
func (klogLogger) Noticef(format string, v ...any) {
	klog.DefaultLogger().Noticef(format, v...)
}
func (klogLogger) Warnf(format string, v ...any) {
	klog.DefaultLogger().Warnf(format, v...)
}
func (klogLogger) Errorf(format string, v ...any) {
	klog.DefaultLogger().Errorf(format, v...)
}
func (klogLogger) Fatalf(format string, v ...any) {
	klog.DefaultLogger().Fatalf(format, v...)
}
func (klogLogger) CtxTracef(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxTracef(ctx, format, v...)
}
func (klogLogger) CtxDebugf(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxDebugf(ctx, format, v...)
}
func (klogLogger) CtxInfof(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxInfof(ctx, format, v...)
}
func (klogLogger) CtxNoticef(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxNoticef(ctx, format, v...)
}
func (klogLogger) CtxWarnf(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxWarnf(ctx, format, v...)
}
func (klogLogger) CtxErrorf(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxErrorf(ctx, format, v...)
}
func (klogLogger) CtxFatalf(ctx context.Context, format string, v ...any) {
	klog.DefaultLogger().CtxFatalf(ctx, format, v...)
}

func Tracef(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Tracef(format, v...)
		return
	}
	logger.Tracef(format, v...)
}

func Debugf(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Debugf(format, v...)
		return
	}
	logger.Debugf(format, v...)
}

func Infof(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Infof(format, v...)
		return
	}
	logger.Infof(format, v...)
}

func Noticef(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Noticef(format, v...)
		return
	}
	logger.Noticef(format, v...)
}

func Warnf(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Warnf(format, v...)
		return
	}
	logger.Warnf(format, v...)
}

func Errorf(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Errorf(format, v...)
		return
	}
	logger.Errorf(format, v...)
}

func Fatalf(format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().Fatalf(format, v...)
		return
	}
	logger.Fatalf(format, v...)
}

func CtxTracef(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxTracef(ctx, format, v...)
		return
	}
	logger.CtxTracef(ctx, format, v...)
}
func CtxDebugf(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxDebugf(ctx, format, v...)
		return
	}
	logger.CtxDebugf(ctx, format, v...)
}
func CtxInfof(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxInfof(ctx, format, v...)
		return
	}
	logger.CtxInfof(ctx, format, v...)
}
func CtxNoticef(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxNoticef(ctx, format, v...)
		return
	}
	logger.CtxNoticef(ctx, format, v...)
}
func CtxWarnf(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxWarnf(ctx, format, v...)
		return
	}
	logger.CtxWarnf(ctx, format, v...)
}
func CtxErrorf(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxErrorf(ctx, format, v...)
		return
	}
	logger.CtxErrorf(ctx, format, v...)
}
func CtxFatalf(ctx context.Context, format string, v ...any) {
	logger := DefaultLogger
	if _, ok := logger.(klogLogger); ok {
		klog.DefaultLogger().CtxFatalf(ctx, format, v...)
		return
	}
	logger.CtxFatalf(ctx, format, v...)
}
