package kq

import "github.com/dej4vu/cwgokit/queue/kq/internal"

// Service 同时提供 Start 与 Stop。Queue 实现了它。
type Service = internal.Service

// ServiceGroup 聚合一组 Service(如多个 Queue),统一启动与停止。
//
// 来源: go-zero core/service/servicegroup.go。停止时按加入的逆序串行执行,
// 每个 Stop 各自 recover;Stop 可重复调用。
type ServiceGroup struct {
	group *internal.ServiceGroup
}

// NewServiceGroup 返回一个 ServiceGroup。
func NewServiceGroup() *ServiceGroup {
	return &ServiceGroup{group: internal.NewServiceGroup()}
}

// Add 把 service 加入组。
func (g *ServiceGroup) Add(service Service) {
	g.group.Add(service)
}

// Start 启动全部 service 并阻塞,直到每个 service 的 Start 都返回。
// 调用方应 `go group.Start()`。各 service 的启动顺序不保证。
func (g *ServiceGroup) Start() {
	g.group.Start()
}

// Stop 停止全部 service 并阻塞,直到每个 Stop 都返回。
// 对 Queue 而言,这意味着在途消息已处理完(或超过 ShutdownTimeout)。
func (g *ServiceGroup) Stop() {
	g.group.Stop()
}
