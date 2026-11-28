package internal

import (
	"errors"
	"sync"
)

// ErrRunnerClosed 表示 runner 已关闭,不再接受新任务。
var ErrRunnerClosed = errors.New("runner closed")

// TaskRunner 控制一组任务的并发度。
//
// 来源: go-zero core/threading/taskrunner.go。与上游的差异:
//   - 新增 Close:拒绝新任务并等待在途任务结束,让调用方可以确定性地停机;
//   - Schedule 在关闭后返回 ErrRunnerClosed,而不是永久阻塞;
//   - 未搬运 ScheduleImmediately(kq 不使用)。
type TaskRunner struct {
	limitChan chan struct{}
	waitGroup sync.WaitGroup

	mu     sync.Mutex
	closed bool
}

// NewTaskRunner 返回一个并发度为 concurrency 的 TaskRunner。
func NewTaskRunner(concurrency int) *TaskRunner {
	if concurrency < 1 {
		concurrency = 1
	}
	return &TaskRunner{
		limitChan: make(chan struct{}, concurrency),
	}
}

// Schedule 在并发度约束下调度一个任务。名额已满时阻塞,直到有空位。
func (rp *TaskRunner) Schedule(task func()) error {
	// 先 Add 再取名额:避免"任务已排队但 Wait 已返回"的竞态。
	rp.mu.Lock()
	if rp.closed {
		rp.mu.Unlock()
		return ErrRunnerClosed
	}
	rp.waitGroup.Add(1)
	rp.mu.Unlock()

	rp.limitChan <- struct{}{}

	go func() {
		defer Recover(func() {
			<-rp.limitChan
			rp.waitGroup.Done()
		})

		task()
	}()

	return nil
}

// Wait 等待所有在途任务结束,不改变 runner 的可调度状态。
func (rp *TaskRunner) Wait() {
	rp.waitGroup.Wait()
}

// Close 拒绝新任务并等待在途任务结束。可重复调用。
func (rp *TaskRunner) Close() {
	rp.mu.Lock()
	rp.closed = true
	rp.mu.Unlock()
	rp.waitGroup.Wait()
}
