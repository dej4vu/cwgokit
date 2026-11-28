package internal

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ErrTaskPanic 表示某个任务在处理过程中 panic,没有产出结果。
var ErrTaskPanic = errors.New("task panic")

const defaultStableRunnerFactor = 10

// StableRunner 保证结果按 push 的顺序被取出,而处理是并发进行的。
// 典型用途:Kafka 消费者并行处理消息,但需要按接收顺序提交 offset。
//
// 来源: go-zero core/threading/stablerunner.go,环形缓冲算法与上游一致。
// 与上游的差异:
//   - 缓冲区大小与并发度可配置(上游固定为 NumCPU*10 与 NumCPU);
//   - 处理函数 panic 时以 ErrTaskPanic 结束该槽位,而不是让 Get 永久阻塞
//     (上游依赖 rescue.Recover 吞掉 panic,槽位的 channel 永远没有值);
//   - 新增 Close 用于确定性地停机。
type StableRunner[I, O any] struct {
	handle        func(I) O
	consumedIndex uint64
	writtenIndex  uint64
	ring          []*stableSlot[O]
	runner        *TaskRunner
	bufSize       uint64
	done          chan struct{}
}

type stableSlot[O any] struct {
	value chan O
	err   chan error
	lock  sync.Mutex
}

// StableRunnerOption 定制 StableRunner。
type StableRunnerOption func(*stableRunnerOptions)

type stableRunnerOptions struct {
	bufferSize  int
	concurrency int
}

// WithStableRunnerBufferSize 设置环形缓冲槽数。小于 1 时取默认值。
func WithStableRunnerBufferSize(size int) StableRunnerOption {
	return func(o *stableRunnerOptions) {
		o.bufferSize = size
	}
}

// WithStableRunnerConcurrency 设置并发处理数。小于 1 时取默认值。
func WithStableRunnerConcurrency(n int) StableRunnerOption {
	return func(o *stableRunnerOptions) {
		o.concurrency = n
	}
}

// NewStableRunner 返回一个使用 fn 处理消息的 StableRunner。
func NewStableRunner[I, O any](fn func(I) O, opts ...StableRunnerOption) *StableRunner[I, O] {
	options := stableRunnerOptions{
		bufferSize:  runtime.NumCPU() * defaultStableRunnerFactor,
		concurrency: runtime.NumCPU(),
	}
	for _, opt := range opts {
		opt(&options)
	}
	if options.bufferSize < 1 {
		options.bufferSize = runtime.NumCPU() * defaultStableRunnerFactor
	}
	if options.concurrency < 1 {
		options.concurrency = runtime.NumCPU()
	}

	ring := make([]*stableSlot[O], options.bufferSize)
	for i := range ring {
		ring[i] = &stableSlot[O]{
			value: make(chan O, 1),
			err:   make(chan error, 1),
		}
	}

	return &StableRunner[I, O]{
		handle:  fn,
		ring:    ring,
		runner:  NewTaskRunner(options.concurrency),
		bufSize: uint64(options.bufferSize), // #nosec G115 -- bufferSize is validated >= 1 above
		done:    make(chan struct{}),
	}
}

// Get 返回下一条已处理的消息,顺序与 push 顺序一致。只能在单个 goroutine 中调用。
func (r *StableRunner[I, O]) Get() (O, error) {
	index := atomic.LoadUint64(&r.consumedIndex)
	offset := index % r.bufSize
	holder := r.ring[offset]

	var (
		out O
		err error
	)
	select {
	case out = <-holder.value:
	case err = <-holder.err:
	case <-r.done:
		// 关闭时,已 push 但尚未被取走的消息仍要能取到。
		if atomic.LoadUint64(&r.consumedIndex) < atomic.LoadUint64(&r.writtenIndex) {
			select {
			case out = <-holder.value:
			case err = <-holder.err:
			}
		} else {
			return out, ErrRunnerClosed
		}
	}

	atomic.AddUint64(&r.consumedIndex, 1)
	return out, err
}

// Push 把消息 v 交给 runner 并发处理,处理完成后缓存起来供调用方按 push 顺序取出。
func (r *StableRunner[I, O]) Push(v I) error {
	select {
	case <-r.done:
		return ErrRunnerClosed
	default:
	}

	// 槽位锁在 Push 中获取、在任务结束时释放:
	// 同一个槽位被环形复用前,前一个任务必须已经完成。
	index := atomic.AddUint64(&r.writtenIndex, 1)
	offset := (index - 1) % r.bufSize
	holder := r.ring[offset]
	holder.lock.Lock()

	if err := r.runner.Schedule(func() {
		defer holder.lock.Unlock()
		r.process(v, holder)
	}); err != nil {
		holder.lock.Unlock()
		return err
	}

	return nil
}

func (r *StableRunner[I, O]) process(v I, holder *stableSlot[O]) {
	var (
		out O
		err error
	)
	func() {
		defer RecoverError(ErrTaskPanic, &err)
		out = r.handle(v)
	}()
	if err != nil {
		holder.err <- err
		return
	}
	holder.value <- out
}

// Wait 处理完所有已 push 的消息,然后关闭 runner。之后 Push 返回 ErrRunnerClosed。
// 已处理但尚未 Get 的消息仍然可以按顺序取出,取完后返回 ErrRunnerClosed。
func (r *StableRunner[I, O]) Wait() {
	close(r.done)
	r.runner.Close()
	for atomic.LoadUint64(&r.consumedIndex) < atomic.LoadUint64(&r.writtenIndex) {
		// 等待调用方把剩余结果取走。
		time.Sleep(time.Millisecond)
	}
}

// Close 关闭 runner:拒绝新消息,并等待在途处理结束。已 push 的消息会被处理完,
// 但不再保证能被 Get 取出。
func (r *StableRunner[I, O]) Close() {
	select {
	case <-r.done:
		return
	default:
	}
	close(r.done)
	r.runner.Close()
}
