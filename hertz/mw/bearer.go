package mw

import "strings"

// BearerToken 从 Authorization 头解析访问令牌：
// 带 Bearer 前缀时取前缀后的部分，否则按裸令牌处理。
func BearerToken(authorization string) string {
	value := strings.TrimSpace(authorization)
	const scheme = "Bearer "
	if len(value) >= len(scheme) && strings.EqualFold(value[:len(scheme)], scheme) {
		return strings.TrimSpace(value[len(scheme):])
	}
	return value
}
