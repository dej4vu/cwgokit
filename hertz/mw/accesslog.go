package mw

import (
	"context"
	"strings"
	"time"

	"github.com/dej4vu/cwgokit/iplocator"
	"github.com/dej4vu/cwgokit/logx"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/hlog"
	"github.com/google/uuid"
)

const (
	maxRequestIDLength     = 64
	maxRequestBodyLogSize  = 2048
	maxResponseBodyLogSize = 512
)

// NewAccessLog 返回请求 ID 与访问日志中间件。
// 字段包含 requestId、query、请求体与响应体；敏感字段由 logx 脱敏。
func NewAccessLog() []app.HandlerFunc {
	return NewAccessLogWithOptions([]string{"platform", "deviceId", "appVersion"})
}

// NewAccessLogWithOptions 与 NewAccessLog 相同，但可以指定要额外记录的请求头。
func NewAccessLogWithOptions(extraHeaders []string) []app.HandlerFunc {
	return []app.HandlerFunc{requestID(), accessLog(extraHeaders)}
}

func requestID() app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		id := newRequestID(string(c.GetHeader(RequestIDHeader)))
		c.Request.Header.Set(RequestIDHeader, id)
		c.Header(RequestIDHeader, id)
		c.Next(ctx)
	}
}

func newRequestID(value string) string {
	id := strings.TrimSpace(value)
	if !isValidRequestID(id) {
		return uuid.NewString()
	}
	return id
}

func isValidRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLength {
		return false
	}
	for i := 0; i < len(id); i++ {
		ch := id[i]
		switch {
		case ch >= 'a' && ch <= 'z':
		case ch >= 'A' && ch <= 'Z':
		case ch >= '0' && ch <= '9':
		case ch == '-', ch == '_', ch == '.':
		default:
			return false
		}
	}
	return true
}

func accessLog(extraHeaders []string) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		start := time.Now()
		c.Next(ctx)

		contentType := c.Request.Header.Get("Content-Type")
		ip := ClientIP(c)
		ipLocation := iplocator.Location(ip)
		if ipLocation == "" {
			ipLocation = "未知"
		}
		hlog.CtxInfof(ctx,
			"[%s] %d - %s [%s] %s %s %s ip=%s ipLocation=%s ua=[%s]%s ctype=%s - reqBody:[%s] resBody:[%s]",
			time.Now().Format("15:04:05"),
			c.Response.StatusCode(),
			time.Since(start),
			string(c.GetHeader(RequestIDHeader)),
			string(c.Method()),
			string(c.Path()),
			c.Request.URI().QueryArgs().String(),
			ip,
			ipLocation,
			string(c.Request.Header.UserAgent()),
			formatExtraHeaders(c, extraHeaders),
			contentType,
			logx.FormatJSONPayload(c.Request.Body(), contentType, maxRequestBodyLogSize),
			logx.FormatJSONPayload(c.Response.Body(), c.Response.Header.Get("Content-Type"), maxResponseBodyLogSize),
		)
	}
}

func formatExtraHeaders(c *app.RequestContext, headers []string) string {
	if len(headers) == 0 {
		return ""
	}
	var b strings.Builder
	for _, header := range headers {
		b.WriteByte(' ')
		b.WriteString(header)
		b.WriteByte('=')
		b.WriteString(c.Request.Header.Get(header))
	}
	return b.String()
}
