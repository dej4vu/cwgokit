package internal

import (
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/cloudwego/kitex/pkg/klog"
)

// ErrHandlerPanic 是 handler panic 被转成 error 时的哨兵,可用 errors.Is 识别。
var ErrHandlerPanic = errors.New("handler panic")

// Recover 用于 defer:先执行 cleanups,再捕获 panic 并记录日志。
// 与上游 go-zero core/rescue/recover.go 的差异:用 klog 替代 logx。
//
// 注意 cleanups 不是被保护的函数:它们在 recover 之前执行。要保护 fn,
// 写法是 `defer Recover(); fn()`,对应上游的 threading.RunSafe。
func Recover(cleanups ...func()) {
	for _, cleanup := range cleanups {
		cleanup()
	}
	if p := recover(); p != nil {
		klog.Errorf("[kq] panic recovered: %v\n%s", p, debug.Stack())
	}
}

// RecoverError 用于 defer:把 panic 转成 error 赋给 err,并用 wrap 作为可被
// errors.Is 识别的哨兵。调用方据此决定重试或转投 DLQ,
// 而不是让 panic 终止调用方的循环。
//
//	var err error
//	defer RecoverError(ErrHandlerPanic, &err)
//	err = handler()
func RecoverError(wrap error, err *error) {
	if p := recover(); p != nil {
		*err = fmt.Errorf("%w: %v\n%s", wrap, p, debug.Stack())
	}
}
