// Package outbox 提供事务性 outbox（Transactional Outbox）的通用调度与认领封装。
//
// 包内分层由外到内，每层可以单独使用：
//
//   - Waker：零依赖的唤醒信号，多次唤醒合并为一次；
//   - Scheduler：按「唤醒 + 兜底轮询」驱动业务 drain，并保证 drain 不重入；
//   - Relay：组合 Store 与业务 PublishFunc，统一投递、写回和失败处理；
//   - Store：基于 GORM / MySQL 8 的事件认领与租约写回（FOR UPDATE SKIP LOCKED）。
//
// 本包不定义 topic、消息结构、状态枚举值与表 DDL，这些由业务侧提供。
// 用法与分工见 outbox/README.md。
package outbox

// Waker 是容量为 1 的非阻塞唤醒信号。
//
// 业务在事务提交后调用 Wake，Scheduler 通过 C 感知后立即触发一轮 drain。
// 通道未消费前的多次 Wake 会合并为一次，生产方永远不会被阻塞。
// 零值不可用，请通过 NewWaker 构造。
type Waker struct {
	ch chan struct{}
}

// NewWaker 创建唤醒信号。
func NewWaker() *Waker {
	return &Waker{ch: make(chan struct{}, 1)}
}

// Wake 发出一次唤醒。通道里已有未消费的信号时本次直接丢弃，因此可以放心
// 在高并发路径上调用，不会阻塞也不会堆积。
func (w *Waker) Wake() {
	select {
	case w.ch <- struct{}{}:
	default:
	}
}

// C 返回只读信号通道，交给 NewScheduler 作为 wake 参数。
func (w *Waker) C() <-chan struct{} {
	return w.ch
}
