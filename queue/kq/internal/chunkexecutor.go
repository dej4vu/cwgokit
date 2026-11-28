package internal

import (
	"sync"
	"time"
)

const defaultChunkSize = 100

// ChunkOption 定制 ChunkExecutor。
type ChunkOption func(*chunkOptions)

// ChunkExecutor 攒批执行任务:以下任一条件满足时触发一次 Execute。
//  1. 攒够给定条数;
//  2. flush 间隔到期。
//
// 来源: go-zero core/executors/chunkexecutor.go + periodicalexecutor.go。
// 与上游的差异:
//   - 只保留核心的"条数或间隔触发"语义,按条数而非字节数计数;
//   - Flush/Wait 可等待批量执行完成,用于确定性停机;
//   - 不做空闲自动退出,不注册进程级 shutdown 钩子,不依赖 timex;
//   - Execute 的 panic 只记录日志,不终止后台 goroutine。
//
// 并发模型:后台 goroutine 独占任务缓冲。Add/Flush 把操作作为闭包经 commands
// 交给后台串行执行,因此容器不需要加锁,回调里也可以安全地再次 Add。
type ChunkExecutor[T any] struct {
	execute      func([]T)
	maxChunkSize int
	commands     chan func(buf *[]T)
	stop         chan struct{}
	done         chan struct{}
	closeOnce    sync.Once
}

type chunkOptions struct {
	chunkSize     int
	flushInterval time.Duration
}

// NewChunkExecutor 返回一个 ChunkExecutor。
func NewChunkExecutor[T any](execute func([]T), opts ...ChunkOption) *ChunkExecutor[T] {
	options := chunkOptions{
		chunkSize:     defaultChunkSize,
		flushInterval: time.Second,
	}
	for _, opt := range opts {
		opt(&options)
	}
	if options.chunkSize < 1 {
		options.chunkSize = 1
	}
	if options.flushInterval <= 0 {
		options.flushInterval = time.Second
	}

	executor := &ChunkExecutor[T]{
		execute:      execute,
		maxChunkSize: options.chunkSize,
		commands:     make(chan func(buf *[]T)),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}
	go executor.run(options.flushInterval)
	return executor
}

// Add 把一条任务加入攒批。执行器已关闭时直接丢弃。
func (ce *ChunkExecutor[T]) Add(task T) {
	ce.submit(func(buf *[]T) {
		*buf = append(*buf, task)
		if len(*buf) >= ce.maxChunkSize {
			ce.drain(buf)
		}
	})
}

// Flush 立即写出已攒批的任务,返回时本次批量已执行完成。
func (ce *ChunkExecutor[T]) Flush() {
	ce.submit(func(buf *[]T) {
		ce.drain(buf)
	})
}

// Wait 写出剩余任务并等待全部执行完成。之后 Add 不再接受任务。
func (ce *ChunkExecutor[T]) Wait() {
	ce.closeOnce.Do(func() { close(ce.stop) })
	<-ce.done
}

// submit 把一个操作交给后台 goroutine 串行执行;执行器关闭时放弃该操作。
func (ce *ChunkExecutor[T]) submit(op func(buf *[]T)) {
	select {
	case ce.commands <- op:
	case <-ce.stop:
	}
}

// drain 取出缓冲中的全部任务并执行。只能在后台 goroutine 中调用。
func (ce *ChunkExecutor[T]) drain(buf *[]T) {
	if len(*buf) == 0 {
		return
	}
	tasks := *buf
	*buf = nil

	defer Recover()
	ce.execute(tasks)
}

func (ce *ChunkExecutor[T]) run(flushInterval time.Duration) {
	defer close(ce.done)

	var buf []T
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	for {
		select {
		case op := <-ce.commands:
			op(&buf)
		case <-ticker.C:
			ce.drain(&buf)
		case <-ce.stop:
			// 停机:先处理已经排队的操作,再做最后一次写出。
			for {
				select {
				case op := <-ce.commands:
					op(&buf)
				default:
					ce.drain(&buf)
					return
				}
			}
		}
	}
}

// WithChunkSize 设置触发写出的条数阈值。
func WithChunkSize(size int) ChunkOption {
	return func(options *chunkOptions) {
		options.chunkSize = size
	}
}

// WithFlushInterval 设置未满批时的最长等待时间。
func WithFlushInterval(duration time.Duration) ChunkOption {
	return func(options *chunkOptions) {
		options.flushInterval = duration
	}
}
