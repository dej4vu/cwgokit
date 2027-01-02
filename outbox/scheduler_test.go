package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/logx"
	"github.com/dej4vu/cwgokit/outbox"
)

// captureLogger 拦截 CtxErrorf / CtxDebugf，用来断言「停机期间的取消错误不算故障」。
// 其余方法不要被触达：嵌入的 logx.Logger 为 nil，调到即 panic，可作为意外路径的哨兵。
type captureLogger struct {
	logx.Logger
	mu       sync.Mutex
	errs     []string
	warnings []string
}

func (l *captureLogger) CtxErrorf(_ context.Context, format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, fmt.Sprintf(format, args...))
}

func (l *captureLogger) CtxWarnf(_ context.Context, format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warnings = append(l.warnings, fmt.Sprintf(format, args...))
}

func (l *captureLogger) CtxDebugf(_ context.Context, _ string, _ ...any) {}

func (l *captureLogger) errorLogs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errs...)
}

func (l *captureLogger) warningLogs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.warnings...)
}

func captureOutboxLogs(t *testing.T) *captureLogger {
	t.Helper()
	previous := logx.DefaultLogger
	capture := &captureLogger{}
	logx.SetDefault(capture)
	t.Cleanup(func() { logx.SetDefault(previous) })
	return capture
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestSchedulerWakeTriggersDrain(t *testing.T) {
	w := outbox.NewWaker()
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}, w.C(), outbox.WithInterval(time.Hour))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	// Start 会先做一轮启动扫描，等它结束后再验证唤醒路径。
	waitFor(t, "initial drain", func() bool { return calls.Load() == 1 })
	calls.Store(0)
	w.Wake()
	waitFor(t, "drain after wake", func() bool { return calls.Load() == 1 })

	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected exactly one drain, got %d", got)
	}
}

func TestSchedulerTickerFallback(t *testing.T) {
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}, nil, outbox.WithInterval(20*time.Millisecond))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	waitFor(t, "ticker drain", func() bool { return calls.Load() >= 3 })
}

func TestSchedulerNeverRunsDrainConcurrentlyAndRerunsAfterWake(t *testing.T) {
	w := outbox.NewWaker()
	var (
		started    atomic.Int32
		finished   atomic.Int32
		concurrent atomic.Int32
		inFlight   atomic.Int32
		release    = make(chan struct{})
	)
	s := outbox.NewScheduler(func(ctx context.Context) error {
		// 同一时刻只允许一个 drain 在执行；这里用 inFlight 检测重入。
		if inFlight.Add(1) != 1 {
			concurrent.Add(1)
		}
		defer inFlight.Add(-1)
		started.Add(1)
		<-release
		finished.Add(1)
		return nil
	}, w.C(), outbox.WithInterval(time.Hour))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	waitFor(t, "first drain started", func() bool { return started.Load() == 1 })

	// 第一轮阻塞期间连续唤醒：不能重入，也不能丢。
	for i := 0; i < 5; i++ {
		w.Wake()
	}
	time.Sleep(50 * time.Millisecond)
	if got := started.Load(); got != 1 {
		t.Fatalf("drain must not run concurrently, started=%d", got)
	}

	// 放行后：5 次唤醒合并成恰好 1 次补跑。
	close(release)
	waitFor(t, "rerun after blocked drain", func() bool { return started.Load() == 2 })
	time.Sleep(50 * time.Millisecond)
	if got := started.Load(); got != 2 {
		t.Fatalf("5 coalesced wakes must trigger exactly one rerun, started=%d", got)
	}
	if got := concurrent.Load(); got != 0 {
		t.Fatalf("drain ran concurrently %d time(s)", got)
	}
}

func TestSchedulerDrainErrorDoesNotStopLoop(t *testing.T) {
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return errors.New("boom")
	}, nil, outbox.WithInterval(15*time.Millisecond))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	waitFor(t, "loop continues after error", func() bool { return calls.Load() >= 3 })
}

func TestSchedulerStopIsIdempotent(t *testing.T) {
	s := outbox.NewScheduler(func(ctx context.Context) error { return nil }, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// 未启动时 Stop 返回 nil。
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop before Start: %v", err)
	}

	s.Start(context.Background())
	s.Start(context.Background()) // 重复 Start 应被忽略
	for i := 0; i < 3; i++ {
		if err := s.Stop(ctx); err != nil {
			t.Fatalf("Stop #%d: %v", i, err)
		}
	}
}

func TestSchedulerStopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}, nil, outbox.WithInterval(10*time.Millisecond))
	s.Start(ctx)

	waitFor(t, "at least one drain", func() bool { return calls.Load() >= 1 })
	cancel()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop after cancel: %v", err)
	}
}

func TestSchedulerDrainTimeout(t *testing.T) {
	errCh := make(chan error, 1)
	w := outbox.NewWaker()
	s := outbox.NewScheduler(func(ctx context.Context) error {
		<-ctx.Done()
		errCh <- ctx.Err()
		return ctx.Err()
	}, w.C(), outbox.WithInterval(time.Hour), outbox.WithDrainTimeout(30*time.Millisecond))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	w.Wake()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drain deadline")
	}
}

func TestSchedulerWithoutDrainTimeoutUsesParentContext(t *testing.T) {
	errCh := make(chan error, 1)
	w := outbox.NewWaker()
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	s := outbox.NewScheduler(func(ctx context.Context) error {
		<-ctx.Done()
		errCh <- ctx.Err()
		return ctx.Err()
	}, w.C(), outbox.WithInterval(time.Hour))
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(parent)
	w.Wake()
	time.Sleep(30 * time.Millisecond)

	// drainTimeout 为 0 时 drain 不应被提前取消。
	select {
	case err := <-errCh:
		t.Fatalf("drain finished early with %v", err)
	default:
	}
	cancelParent()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("drain did not observe parent cancel")
	}
}

func TestSchedulerDoesNotLogCancelledDrainAsError(t *testing.T) {
	previous := logx.DefaultLogger
	capture := &captureLogger{}
	logx.SetDefault(capture)
	t.Cleanup(func() { logx.SetDefault(previous) })

	parent, cancelParent := context.WithCancel(context.Background())
	s := outbox.NewScheduler(func(ctx context.Context) error {
		<-ctx.Done()
		// 业务层通常会包装错误；包装后的取消错误同样不应记为故障。
		return fmt.Errorf("drain: %w", ctx.Err())
	}, nil, outbox.WithInterval(time.Hour))
	s.Start(parent)

	// 等首轮 drain 跑起来后取消。
	time.Sleep(30 * time.Millisecond)
	cancelParent()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	for _, line := range capture.errs {
		if strings.Contains(line, "context canceled") {
			t.Fatalf("cancelled drain must not be logged as error, got %q", line)
		}
	}
}

// TestSchedulerWakeRacedWithRerunExit 高频唤醒 + 极短 drain，覆盖
// 「清 pending → 释放 running → 复查 pending」的竞态窗口：
// 不 panic、不并发、Stop 能正常退出。
func TestSchedulerWakeRacedWithRerunExit(t *testing.T) {
	w := outbox.NewWaker()
	var (
		inFlight   atomic.Int32
		concurrent atomic.Int32
		total      atomic.Int32
	)
	s := outbox.NewScheduler(func(ctx context.Context) error {
		if inFlight.Add(1) != 1 {
			concurrent.Add(1)
		}
		total.Add(1)
		inFlight.Add(-1)
		return nil
	}, w.C(), outbox.WithInterval(5*time.Millisecond))
	s.Start(context.Background())

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					w.Wake()
				}
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := concurrent.Load(); got != 0 {
		t.Fatalf("drain ran concurrently %d time(s)", got)
	}
	if got := total.Load(); got == 0 {
		t.Fatal("drain never ran")
	}
}

func TestSchedulerRestartAfterStop(t *testing.T) {
	var calls atomic.Int32
	w := outbox.NewWaker()
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}, w.C(), outbox.WithInterval(time.Hour))

	s.Start(context.Background())
	w.Wake()
	waitFor(t, "first run", func() bool { return calls.Load() >= 1 })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	before := calls.Load()
	s.Start(context.Background()) // 重新启动应触发启动扫描
	waitFor(t, "restart initial drain", func() bool { return calls.Load() > before })
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop after restart: %v", err)
	}
}

func TestSchedulerStopTimeoutPreventsConcurrentRestart(t *testing.T) {
	var (
		started  = make(chan struct{}, 2)
		release  = make(chan struct{})
		finished atomic.Int32
	)
	s := outbox.NewScheduler(func(ctx context.Context) error {
		started <- struct{}{}
		<-release
		finished.Add(1)
		return nil
	}, nil, outbox.WithInterval(time.Hour))
	s.Start(context.Background())
	<-started

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stopCancel()
	if err := s.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Stop = %v, want deadline exceeded", err)
	}

	s.Start(context.Background())
	close(release)
	waitFor(t, "old scheduler loop to exit", func() bool { return finished.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	select {
	case <-started:
		t.Fatal("Start during stopping launched a second scheduler loop")
	default:
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := s.Stop(waitCtx); err != nil {
		t.Fatalf("Stop after old loop exited: %v", err)
	}

	s.Start(context.Background())
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not restart after stopping completed")
	}
	stopCtx, stopCancel = context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("final Stop: %v", err)
	}
}

func TestSchedulerConcurrentStopWaitsForSameRun(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	s := outbox.NewScheduler(func(ctx context.Context) error {
		close(started)
		<-release
		return nil
	}, nil, outbox.WithInterval(time.Hour))
	s.Start(context.Background())
	<-started

	const stoppers = 4
	results := make(chan error, stoppers)
	for range stoppers {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			results <- s.Stop(ctx)
		}()
	}
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-results:
		t.Fatalf("Stop returned before drain exited: %v", err)
	default:
	}
	close(release)
	for range stoppers {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("concurrent Stop: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("concurrent Stop did not return")
		}
	}
}

func TestSchedulerCleansUpAfterParentContextCancellation(t *testing.T) {
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}, nil, outbox.WithInterval(time.Hour))
	parent, cancel := context.WithCancel(context.Background())
	s.Start(parent)
	waitFor(t, "initial drain", func() bool { return calls.Load() == 1 })
	cancel()

	waitFor(t, "scheduler cleanup after cancel", func() bool {
		s.Start(context.Background())
		return calls.Load() >= 2
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop restarted scheduler: %v", err)
	}
}

func TestSchedulerRecoversDrainPanicAndKeepsRunning(t *testing.T) {
	logs := captureOutboxLogs(t)
	w := outbox.NewWaker()
	var calls atomic.Int32
	s := outbox.NewScheduler(func(ctx context.Context) error {
		if calls.Add(1) == 1 {
			panic("drain panic probe")
		}
		return nil
	}, w.C(), outbox.WithInterval(time.Hour))
	s.Start(context.Background())
	waitFor(t, "panic log", func() bool {
		for _, line := range logs.errorLogs() {
			if strings.Contains(line, "drain panic probe") && strings.Contains(line, "goroutine") {
				return true
			}
		}
		return false
	})
	w.Wake()
	waitFor(t, "drain after recovered panic", func() bool { return calls.Load() >= 2 })

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop after panic recovery: %v", err)
	}
}

// TestSchedulerWakeDuringBlockedDrainIsNotLost 锁定契约：drain 阻塞期间到达的
// 唤醒，在阻塞解除后必须触发一次补跑。实现用显式 pending 标记，而不是依赖
// 「run 同步执行、信号留在 waker channel 里」这一隐含前提。
func TestSchedulerWakeDuringBlockedDrainIsNotLost(t *testing.T) {
	w := outbox.NewWaker()
	var started atomic.Int32
	release := make(chan struct{})
	s := outbox.NewScheduler(func(ctx context.Context) error {
		started.Add(1)
		<-release
		return nil
	}, w.C(), outbox.WithInterval(time.Hour))
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	}()

	s.Start(context.Background())
	waitFor(t, "first drain", func() bool { return started.Load() == 1 })
	w.Wake()
	time.Sleep(30 * time.Millisecond)
	close(release)
	waitFor(t, "rerun after blocked drain", func() bool { return started.Load() == 2 })
}
