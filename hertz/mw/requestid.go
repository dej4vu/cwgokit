package mw

import (
	"github.com/cloudwego/hertz/pkg/app"
)

// RequestIDHeader 是请求 ID 在请求头与响应头中使用的字段名。
const RequestIDHeader = "X-Request-Id"

// RequestID 返回当前请求的 ID。
//
// 经 NewAccessLog 的请求已由中间件写入并回写响应头，直接读取即可；
// 未经该中间件的路径按同一规则从请求头解析，不合法时生成新 ID。
func RequestID(c *app.RequestContext) string {
	value := string(c.GetHeader(RequestIDHeader))
	if isValidRequestID(value) {
		return value
	}
	return newRequestID(value)
}
