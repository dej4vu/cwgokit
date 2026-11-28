// Package errno defines the business error codes shared by cwgokit based
// services, plus helpers that carry them over Kitex as BizStatusError values.
//
// 业务方自己的错误码无需依赖本包的具体常量：任何以 int32 为底层类型的枚举
// 都可以直接传给 New、NewWithExtra 与 Is，只要它实现了 Kitex 的
// kerrors.BizStatusErrorIface（BizStatusCode / BizMessage / BizExtra / Error）。
package errno

import (
	"fmt"

	"github.com/cloudwego/kitex/pkg/kerrors"
)

// Code 是跨服务的基础业务错误码。
type Code int32

const (
	Success            Code = 0
	NoRoute            Code = 1
	NoMethod           Code = 2
	Params             Code = 10000
	TooManyRequest     Code = 10003
	ServiceErr         Code = 10004
	NetworkTimeout     Code = 10005
	RecordNotFound     Code = 10007
	RecordAlreadyExist Code = 10008
)

var codeMeta = map[Code]struct {
	name    string
	message string
}{
	Success:            {name: "Success", message: "ok"},
	NoRoute:            {name: "NoRoute", message: "route not found"},
	NoMethod:           {name: "NoMethod", message: "method not found"},
	Params:             {name: "Params", message: "invalid parameters"},
	TooManyRequest:     {name: "TooManyRequest", message: "too many requests"},
	ServiceErr:         {name: "ServiceErr", message: "service internal error"},
	NetworkTimeout:     {name: "NetworkTimeout", message: "network timeout"},
	RecordNotFound:     {name: "RecordNotFound", message: "record not found"},
	RecordAlreadyExist: {name: "RecordAlreadyExist", message: "record already exists"},
}

// String 返回错误码名称，未登记的码返回 Code(<n>)。
func (c Code) String() string {
	if meta, ok := codeMeta[c]; ok {
		return meta.name
	}
	return fmt.Sprintf("Code(%d)", int32(c))
}

// Message 返回错误码的默认文案。
func (c Code) Message() string {
	if meta, ok := codeMeta[c]; ok {
		return meta.message
	}
	return c.String()
}

// Error 让 Code 可以直接作为 error 返回。
func (c Code) Error() string { return c.Message() }

// BizStatusCode 返回业务错误码，实现 kerrors.BizStatusErrorIface。
func (c Code) BizStatusCode() int32 { return int32(c) }

// BizMessage 返回业务错误文案，实现 kerrors.BizStatusErrorIface。
func (c Code) BizMessage() string { return c.Message() }

// BizExtra 返回额外信息，实现 kerrors.BizStatusErrorIface。
func (c Code) BizExtra() map[string]string { return nil }

// New 构造 Kitex 业务错误；message 为空时使用该错误码的默认文案。
func New[T ~int32](code T, message ...string) error {
	return kerrors.NewGRPCBizStatusError(int32(code), resolveMessage(int32(code), message))
}

// NewWithExtra 构造携带额外信息的业务错误，例如限流返回 retry_after_seconds。
func NewWithExtra[T ~int32](code T, extra map[string]string, message ...string) error {
	return kerrors.NewGRPCBizStatusErrorWithExtra(int32(code), resolveMessage(int32(code), message), extra)
}

// Is 判断错误链中是否包含指定业务错误码。
//
// 比较的是 int32 数值而不是具体类型，因此业务方枚举、Code 以及未来新增的
// 错误码类型之间可以互相匹配。
func Is[T ~int32](err error, code T) bool {
	bizErr, ok := kerrors.FromBizStatusError(err)
	return ok && bizErr.BizStatusCode() == int32(code)
}

// From 提取错误链中的业务错误码与文案；非业务错误返回 ok=false。
func From(err error) (code int32, message string, ok bool) {
	bizErr, ok := kerrors.FromBizStatusError(err)
	if !ok {
		return 0, "", false
	}
	return bizErr.BizStatusCode(), bizErr.BizMessage(), true
}

func resolveMessage(code int32, message []string) string {
	if len(message) > 0 && message[0] != "" {
		return message[0]
	}
	return Code(code).Message()
}
