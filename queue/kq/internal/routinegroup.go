package internal

import "sync"

// RoutineGroup 把一组 goroutine 归组,并等待全部结束。
//
// 来源: go-zero core/threading/routinegroup.go。
type RoutineGroup struct {
	waitGroup sync.WaitGroup
}

// NewRoutineGroup 返回一个 RoutineGroup。
func NewRoutineGroup() *RoutineGroup {
	return new(RoutineGroup)
}

// Run 在新 goroutine 中执行 fn。fn 自己负责 recover。
// 不要在 fn 里引用外部会被其他 goroutine 修改的变量。
func (g *RoutineGroup) Run(fn func()) {
	g.waitGroup.Add(1)

	go func() {
		defer g.waitGroup.Done()
		fn()
	}()
}

// RunSafe 在新 goroutine 中执行 fn,并捕获 panic。
func (g *RoutineGroup) RunSafe(fn func()) {
	g.waitGroup.Add(1)

	go func() {
		defer g.waitGroup.Done()
		defer Recover()
		fn()
	}()
}

// Wait 等待所有正在执行的函数结束。
func (g *RoutineGroup) Wait() {
	g.waitGroup.Wait()
}
