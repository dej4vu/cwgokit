// Package iplocator 基于 ip2region 离线库解析 IP 归属地。
//
// 离线库只覆盖 IPv4：私网与回环地址直接返回「内网」，公网 IPv6 返回空串，
// 避免把内网地址误判成境外地区，也避免每次请求都落到兜底分支。
package iplocator

import (
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/lionsoul2014/ip2region/binding/golang/service"
)

// DefaultDBPath 是网关镜像内置的 IPv4 离线库路径（相对进程工作目录）。
const DefaultDBPath = "ip2region_v4.xdb"

// defaultSearchers 是离线库的默认查询器数量；查询无锁竞争，20 个足够覆盖网关并发。
const defaultSearchers = 20

var (
	mu      sync.RWMutex
	locator *service.Ip2Region
)

// Init 加载离线库；dbPath 为空时使用 DefaultDBPath。
func Init(dbPath string) error {
	return InitWithSearchers(dbPath, defaultSearchers)
}

// InitWithSearchers 加载离线库并指定查询器数量；searchers <= 0 时使用默认值。
func InitWithSearchers(dbPath string, searchers int) error {
	if dbPath == "" {
		dbPath = DefaultDBPath
	}
	if searchers <= 0 {
		searchers = defaultSearchers
	}
	cfg, err := service.NewV4Config(service.VIndexCache, dbPath, searchers)
	if err != nil {
		return fmt.Errorf("load ip2region %q: %w", dbPath, err)
	}
	svc, err := service.NewIp2Region(cfg, nil)
	if err != nil {
		return fmt.Errorf("create ip2region service: %w", err)
	}
	mu.Lock()
	locator = svc
	mu.Unlock()
	return nil
}

// Location 返回「省+市」级别的归属地（如 广东省深圳市）。
// 私网/回环地址返回「内网」；无法解析或公网 IPv6 返回空串。
func Location(ip string) string {
	addr := net.ParseIP(strings.TrimSpace(ip))
	if addr == nil {
		return ""
	}
	if isInner(addr) {
		return "内网"
	}
	if addr.To4() == nil {
		return ""
	}
	region, ok := lookup(addr.String())
	if !ok {
		return ""
	}
	return formatLocation(region)
}

func formatLocation(region string) string {
	parts := strings.Split(region, "|")
	if len(parts) != 4 {
		return ""
	}
	nation, province, city := parts[0], parts[1], parts[2]
	if known(province) && known(city) {
		return province + city
	}
	if known(province) {
		return province
	}
	if known(nation) {
		return nation
	}
	return ""
}

// ShortLocation 返回省级归属地（如 广东），用于「IP 属地」展示。
func ShortLocation(ip string) string {
	addr := net.ParseIP(strings.TrimSpace(ip))
	if addr == nil {
		return ""
	}
	if isInner(addr) {
		return "内网"
	}
	if addr.To4() == nil {
		return ""
	}
	region, ok := lookup(addr.String())
	if !ok {
		return ""
	}
	return formatShortLocation(region)
}

func formatShortLocation(region string) string {
	parts := strings.Split(region, "|")
	if len(parts) != 4 {
		return ""
	}
	nation, province := parts[0], parts[1]
	if known(province) {
		return trimProvinceSuffix(province)
	}
	if known(nation) {
		return nation
	}
	return ""
}

func lookup(ip string) (string, bool) {
	mu.RLock()
	svc := locator
	mu.RUnlock()
	if svc == nil {
		return "", false
	}
	region, err := svc.SearchByStr(ip)
	if err != nil || region == "" {
		return "", false
	}
	return region, true
}

func isInner(addr net.IP) bool {
	return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast()
}

func known(value string) bool {
	return value != "" && value != "0"
}

func trimProvinceSuffix(province string) string {
	for _, suffix := range []string{"特别行政区", "自治区", "省", "市"} {
		if strings.HasSuffix(province, suffix) && len(province) > len(suffix) {
			return strings.TrimSuffix(province, suffix)
		}
	}
	return province
}
