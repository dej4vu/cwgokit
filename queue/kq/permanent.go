package kq

import (
	"errors"
	"fmt"
)

// ErrPermanent 标记不可恢复错误:不重试,直接进入失败分支(DLQ / FailureHandler)。
//
// 适用场景:JSON 反序列化失败、字段非法、缺少幂等键、topic 没有注册 handler。
// 这类错误重试多少次都不会成功,重试只会延迟进入 DLQ 并占用分区。
var ErrPermanent = errors.New("kq: permanent error")

// Permanent 把 err 标记为不可恢复。nil 原样返回 nil,便于 `return kq.Permanent(err)`.
// 原始错误仍可被 errors.Is 找到。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrPermanent, err)
}

// IsPermanent 判断 err 是否被 Permanent 标记过,支持多层包装。
func IsPermanent(err error) bool {
	return errors.Is(err, ErrPermanent)
}
