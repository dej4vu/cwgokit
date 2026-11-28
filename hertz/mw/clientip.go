package mw

import (
	"github.com/dej4vu/cwgokit/ipx"

	"github.com/cloudwego/hertz/pkg/app"
)

// ClientIP 返回统一解析后的客户端 IP，供访问日志与业务层共用。
func ClientIP(c *app.RequestContext) string {
	return ipx.Resolve(
		string(c.Request.Header.Peek("X-Forwarded-For")),
		string(c.Request.Header.Peek("X-Real-IP")),
		c.RemoteAddr().String(),
	)
}
