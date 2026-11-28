package mw

import (
	"slices"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/hertz-contrib/cors"
)

// NewCORS 返回管理端跨域中间件。allowOrigins 为空时等价于 ["*"]。
// 通配来源不能与 AllowCredentials 同时使用，因此只有在来源白名单明确时才允许携带凭证。
func NewCORS(allowOrigins []string) []app.HandlerFunc {
	if len(allowOrigins) == 0 {
		allowOrigins = []string{"*"}
	}
	allowAll := slices.Contains(allowOrigins, "*")
	return []app.HandlerFunc{cors.New(cors.Config{
		AllowOrigins:     allowOrigins,
		AllowMethods:     []string{"*"},
		AllowHeaders:     []string{"*"},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: !allowAll,
		MaxAge:           12 * time.Hour,
	})}
}
