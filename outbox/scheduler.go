package outbox

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/dej4vu/cwgokit/logx"
)

// DefaultInterval 是未设置 WithInterval 时的兜底轮询间隔。
const DefaultInterval = 30 * time.Second

// DrainFunc 执行一轮排空：连续认领并投递，直到没有到期事件或本轮达到上限。
// 返回的 error 只会记录日志，不会让 Scheduler 退出循环。
type DrainFunc func(ctx context.Context) error

// Option 配置 Scheduler。
type Option func(*Scheduler)

// WithInterval 设置兜底轮询间隔，必须大于 0；非正值保持默认的 DefaultInterval。
//
// ticker 不能去掉：它是进程崩溃恢复与唤醒信号丢失时的兜底，间隔决定的是
// 最坏情况下的补发延迟，而不是正常路径的投递延迟（正常路径靠唤醒）。
func WithInterval(d time.Duration) Option {
	return func(s *Scheduler) {
		if d > 0 {
			s.interval = d
		}
	}
}

// WithDrainTimeout 设置单轮 drain 的上限，默认 0 表示不限制、仅受 Start 传入的
// ctx 约束。超时后本轮 drain 的 ctx 结束，下一轮（唤醒或 ticker）照常触发。
func WithDrainTimeout(d time.Duration) Option {
	return func(s *Scheduler) {
		if d > 0 {
			s.drainTimeout = d
		}
	}
}

type schedulerState uint8

const (
	schedulerIdle schedulerState = iota
	schedulerRunning
	schedulerStopping
)

// Scheduler 按「唤醒信号 + 兜底轮询」驱动业务 drain。
//
// 调度器自身不认识数据库，只负责：收到信号立即 drain、按固定间隔兜底 drain、
// 以及保证同一时刻只有一轮 drain 在执行。上一轮 drain 未结束时到达的唤醒
// 不会丢失：会被记为待处理，当前这一轮结束后立即补跑一轮，因此慢 drain
// 期间新写入的事件不必等到下一次 ticker。
type Scheduler struct {
	drain        DrainFunc
	wake         <-chan struct{}
	interval     time.Duration
	drainTimeout time.Duration

	running atomic.Bool
	pending atomic.Bool
	rerun   chan struct{}

	mu         sync.Mutex
	state      schedulerState
	generation uint64
	cancel     context.CancelFunc
	done       chan struct{}
}

// NewScheduler 创建调度器。
//
// drain 是业务的排空实现；wake 可以为 nil，此时退化为纯轮询。
// 调用方负责 drain 的并发安全：同一 Scheduler 不会并发执行 drain，但多个
// Scheduler 实例（多进程）之间需要由 Store 的行锁保证互斥。
func NewScheduler(drain DrainFunc, wake <-chan struct{}, opts ...Option) *Scheduler {
	s := &Scheduler{
		drain:    drain,
		wake:     wake,
		interval: DefaultInterval,
		rerun:    make(chan struct{}, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Start 启动调度循环，立即返回。只有 idle 状态生效，running 或 stopping
// 期间重复调用会被忽略。
//
// ctx 结束时循环退出；通过 Stop 可以提前停止。drain 返回的错误只记日志。
func (s *Scheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.state != schedulerIdle {
		s.mu.Unlock()
		return
	}
	s.generation++
	generation := s.generation
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.state = schedulerRunning
	s.cancel = cancel
	s.done = done
	select {
	case <-s.rerun:
	default:
	}
	s.mu.Unlock()

	gopool.CtxGo(runCtx, func() {
		defer s.finish(generation, cancel, done)
		// 启动即扫一轮：进程重启后，上次崩溃时遗留的待发事件不必等到第一个 ticker。
		s.run(runCtx)
		s.loop(runCtx)
	})
}

func (s *Scheduler) finish(generation uint64, cancel context.CancelFunc, done chan struct{}) {
	cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.generation == generation && s.done == done {
		s.state = schedulerIdle
		s.cancel = nil
		s.done = nil
	}
	close(done)
}

func (s *Scheduler) loop(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wakeOrDone(ctx):
			s.run(ctx)
		case <-s.rerun:
			s.run(ctx)
		case <-ticker.C:
			s.run(ctx)
		}
	}
}

// requestRun 合并触发一次内部续跑；实际执行仍由 loop 串行派发。
func (s *Scheduler) requestRun() {
	select {
	case s.rerun <- struct{}{}:
	default:
	}
}

// wakeOrDone 在 wake 为 nil 时返回 ctx.Done，使 select 退化为只响应轮询与取消。
func (s *Scheduler) wakeOrDone(ctx context.Context) <-chan struct{} {
	if s.wake == nil {
		return ctx.Done()
	}
	return s.wake
}

// run 触发一轮 drain。上一轮尚未结束时只记一笔待处理，由持有者在跑完后补跑，
// 保证唤醒不丢失；同一时刻仍然只有一轮 drain 在执行。
//
// 退出前必须按「清 pending → 释放 running → 复查 pending」的顺序：
// 若唤醒落在「清 pending」之后、「释放 running」之前，它会把 pending 重新置为
// true 且因为 running 仍被占用而无法自己起跑；释放后复查一次即可接住这种信号。
// 用循环而不是递归，drain 持续慢于唤醒频率时栈深不增长。
//
// 补跑语义用显式的 pending 标记实现，不依赖「run 同步执行、未消费的信号
// 留在 waker channel 里」这类隐含前提；将来 run 改为异步派发也不会丢唤醒。
func (s *Scheduler) run(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if !s.running.CompareAndSwap(false, true) {
		s.pending.Store(true)
		logx.CtxDebugf(ctx, "[outbox] previous drain still running, will rerun after it finishes")
		return
	}
	for {
		s.drainOnce(ctx)
		s.pending.Store(false)
		s.running.Store(false)
		if ctx.Err() != nil || !s.pending.Load() || !s.running.CompareAndSwap(false, true) {
			return
		}
	}
}

func (s *Scheduler) drainOnce(ctx context.Context) {
	runCtx := ctx
	cancel := context.CancelFunc(func() {})
	if s.drainTimeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, s.drainTimeout)
	}
	defer cancel()
	defer func() {
		if recovered := recover(); recovered != nil {
			logx.CtxErrorf(ctx, "[outbox] drain panic: %v\n%s", recovered, debug.Stack())
		}
	}()
	if err := s.drain(runCtx); err != nil && !isContextDone(ctx, err) {
		logx.CtxErrorf(ctx, "[outbox] drain failed: %v", err)
	}
}

func isContextDone(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
}

// Stop 停止调度循环并等待 goroutine 退出。幂等，未启动或已停止时返回 nil。
// ctx 超时则返回 ctx.Err()，此时循环仍会在 ctx 结束后自行退出。
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.state == schedulerIdle {
		s.mu.Unlock()
		return nil
	}
	s.state = schedulerStopping
	cancel, done := s.cancel, s.done
	s.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
