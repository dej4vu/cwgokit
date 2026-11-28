// Package ipx 统一网关侧的客户端 IP 解析。
//
// 线上链路为 客户端 → CDN/SLB → nginx → 网关：每一跳代理都会把自己的直连 peer
// 追加到 X-Forwarded-For 末尾，因此 nginx 追加的那一项（最后一跳）不是客户端，
// 它前一项才是 CDN/SLB 认证过的客户端 IP。客户端自带的 X-Forwarded-For 前缀排在
// 更前面，只能当作不可信输入丢弃。
package ipx

import (
	"net"
	"strings"
)

// edgeAppendedHops 是 nginx 在 X-Forwarded-For 末尾追加的跳数。
// 若网关前再插入一层代理，需要同步调整这个值。
const edgeAppendedHops = 1

// Resolve 返回单个可落库的客户端 IP（IPv4 点分或 IPv6 规范形式）。
// 解析顺序：X-Forwarded-For → X-Real-IP → 直连地址；均不可用时返回空串。
func Resolve(forwardedFor, realIP, remoteAddr string) string {
	if ip := fromForwardedFor(forwardedFor); ip != "" {
		return ip
	}
	if ip := Normalize(realIP); ip != "" {
		return ip
	}
	return Normalize(remoteAddr)
}

// Normalize 把单个地址规范化为 IP 字面量，兼容端口、方括号、引号与 IPv6 zone。
// 非 IP 输入返回空串。
func Normalize(value string) string {
	item := strings.TrimSpace(value)
	item = strings.Trim(item, `"`)
	if item == "" {
		return ""
	}
	if ip := parseIP(item); ip != nil {
		return ip.String()
	}
	if host, _, err := net.SplitHostPort(item); err == nil {
		if ip := parseIP(host); ip != nil {
			return ip.String()
		}
	}
	return ""
}

func fromForwardedFor(value string) string {
	entries := make([]string, 0, 4)
	for _, part := range strings.Split(value, ",") {
		if ip := Normalize(part); ip != "" {
			entries = append(entries, ip)
		}
	}
	if len(entries) == 0 {
		return ""
	}
	index := len(entries) - 1 - edgeAppendedHops
	if index < 0 {
		index = 0
	}
	return entries[index]
}

func parseIP(value string) net.IP {
	item := strings.TrimSpace(value)
	if len(item) >= 2 && item[0] == '[' && item[len(item)-1] == ']' {
		item = item[1 : len(item)-1]
	}
	if i := strings.LastIndexByte(item, '%'); i >= 0 {
		item = item[:i]
	}
	return net.ParseIP(item)
}
