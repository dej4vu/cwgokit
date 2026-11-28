package internal

import (
	"errors"
	"testing"
	"time"
)

// gatedHandler 让指定消息显式放行,以构造"后进的先完成"的乱序场景。
type gatedHandler struct {
	gates map[string]chan struct{}
}

func (h gatedHandler) handle(id string) string {
	if gate, ok := h.gates[id]; ok {
		<-gate
	}
	return id
}

func TestStableRunner_GetReturnsPushOrder(t *testing.T) {
	gates := map[string]chan struct{}{
		"a": make(chan struct{}),
		"b": make(chan struct{}),
		"c": make(chan struct{}),
	}
	runner := NewStableRunner(gatedHandler{gates: gates}.handle,
		WithStableRunnerBufferSize(8), WithStableRunnerConcurrency(4))

	for _, id := range []string{"a", "b", "c"} {
		if err := runner.Push(id); err != nil {
			t.Fatalf("Push(%s): %v", id, err)
		}
	}

	// c 先完成,a 最后完成;Get 仍必须按 push 顺序返回。
	close(gates["c"])
	close(gates["b"])
	time.Sleep(20 * time.Millisecond)
	close(gates["a"])

	for _, want := range []string{"a", "b", "c"} {
		got, err := runner.Get()
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got != want {
			t.Errorf("Get = %q, want %q", got, want)
		}
	}
	runner.Close()
}

// 缓冲区远小于消息数:槽位会被环形复用。StableRunner 必须保证在这种情况下
// 也不丢、不乱序——复用同一槽位的前一条结果必须先被取走,后一条才能写入。
//
// 注意 Push 是否阻塞取决于处理耗时而不是"缓冲区是否满"(与上游算法一致):
// 槽位锁只保证同一槽位上不会有两个处理函数同时运行。所以本用例不断言
// Push 的阻塞时机,只断言结果序列完全等于 push 顺序。
func TestStableRunner_RingReuseKeepsOrder(t *testing.T) {
	const (
		bufSize = 3
		total   = 40
	)
	runner := NewStableRunner(func(id int) int {
		time.Sleep(time.Duration(id%3) * time.Millisecond)
		return id
	}, WithStableRunnerBufferSize(bufSize), WithStableRunnerConcurrency(4))

	// Push 与 Get 并发进行:Get 持续腾出槽位,Push 才能把 40 条全部塞进 3 个槽位。
	type result struct {
		id  int
		err error
	}
	results := make(chan result, total)
	go func() {
		for i := 0; i < total; i++ {
			got, err := runner.Get()
			results <- result{id: got, err: err}
		}
	}()

	for i := 0; i < total; i++ {
		if err := runner.Push(i); err != nil {
			t.Fatalf("Push(%d): %v", i, err)
		}
	}

	for i := 0; i < total; i++ {
		select {
		case r := <-results:
			if r.err != nil {
				t.Fatalf("Get #%d: %v", i, r.err)
			}
			if r.id != i {
				t.Fatalf("Get #%d = %d, want %d", i, r.id, i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Get #%d timed out: Push is blocked and nobody is draining", i)
		}
	}
	runner.Close()
}

// Wait 的契约(与上游一致):等待所有已 push 的消息被处理**并被取走**。
// 调用方必须在 Wait 期间持续 Get,否则会一直等待。
func TestStableRunner_Wait_DrainsPending(t *testing.T) {
	runner := NewStableRunner(func(id string) string { return id },
		WithStableRunnerBufferSize(8), WithStableRunnerConcurrency(2))
	for i := 0; i < 6; i++ {
		if err := runner.Push("x"); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}

	// 在另一个 goroutine 里持续取,直到 Wait 关闭 runner。
	drained := make(chan int, 1)
	go func() {
		got := 0
		for {
			if _, err := runner.Get(); err != nil {
				drained <- got
				return
			}
			got++
		}
	}()

	waited := make(chan struct{})
	go func() {
		runner.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return while the caller kept draining with Get")
	}

	select {
	case got := <-drained:
		if got != 6 {
			t.Errorf("got = %d, want 6", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("drain goroutine did not finish after Wait")
	}
	if err := runner.Push("y"); !errors.Is(err, ErrRunnerClosed) {
		t.Errorf("Push after Wait = %v, want ErrRunnerClosed", err)
	}
}

func TestStableRunner_PanicInHandlerDoesNotDeadlock(t *testing.T) {
	runner := NewStableRunner(func(id string) string {
		if id == "poison" {
			panic("boom")
		}
		return id
	}, WithStableRunnerBufferSize(4), WithStableRunnerConcurrency(1))
	defer runner.Close()
	if err := runner.Push("poison"); err != nil {
		t.Fatalf("Push: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := runner.Get()
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrTaskPanic) {
			t.Errorf("Get = %v, want ErrTaskPanic", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get blocked forever: panic in handler must not deadlock the ring buffer")
	}
}
