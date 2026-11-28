package internal

import "sync"

// Service 同时提供 Start 与 Stop。
//
// 来源: go-zero core/service/servicegroup.go。
type Service interface {
	Start()
	Stop()
}

// ServiceGroup 聚合一组 Service,统一启动与停止。
// 注意:不保证各 service 的启动顺序。
type ServiceGroup struct {
	services []Service
	stopOnce func()
}

// NewServiceGroup 返回一个 ServiceGroup。
func NewServiceGroup() *ServiceGroup {
	sg := new(ServiceGroup)
	sg.stopOnce = sync.OnceFunc(sg.doStop)
	return sg
}

// Add 把 service 加入 sg。停止时按加入的逆序逐个停止。
func (sg *ServiceGroup) Add(service Service) {
	sg.services = append(sg.services, service)
}

// Start 启动全部 service 并阻塞,直到所有 service 的 Start 返回。
// 该方法返回后不应再有业务逻辑。
func (sg *ServiceGroup) Start() {
	sg.doStart()
}

// Stop 停止全部 service。可重复调用,只有第一次生效。
func (sg *ServiceGroup) Stop() {
	sg.stopOnce()
}

func (sg *ServiceGroup) doStart() {
	routineGroup := NewRoutineGroup()
	for i := range sg.services {
		service := sg.services[i]
		routineGroup.Run(service.Start)
	}
	routineGroup.Wait()
}

func (sg *ServiceGroup) doStop() {
	// 与上游的差异:上游把所有 Stop 并发扔进 RoutineGroup,"逆序"并不严格成立。
	// 这里串行逆序停止,后启动的先停,对有依赖关系的资源才是正确的释放顺序。
	// 每个 Stop 各自 recover,一个 service 停不下来不影响其余 service。
	for i := len(sg.services) - 1; i >= 0; i-- {
		Recover(sg.services[i].Stop)
	}
}
