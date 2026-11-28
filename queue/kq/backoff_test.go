package kq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/message"
)

// fetchBackoff.next 的区间是 [current, 2*current):下界保证退避生效,上界保证 jitter 有界。
// 取样多次,确保随机性不会让断言偶然通过或偶然失败。
func TestFetchBackoff_NextStaysInBounds(t *testing.T) {
	for attempt := 0; attempt < 200; attempt++ {
		b := newBackoff(time.Millisecond, time.Second, 2, 1)
		current := time.Millisecond
		for step := 0; step < 12; step++ {
			got := b.next()
			if got < current || got >= 2*current {
				t.Fatalf("step %d: next() = %v, want [%v, %v)", step, got, current, 2*current)
			}
			current = min(2*current, time.Second)
		}
	}
}

// 重试退避:从 base 起每次乘 mult 并封顶 max;抖动只向上加,下界就是名义值。
func TestBackoff_RetryParameters(t *testing.T) {
	const jitter = 0.2
	b := newBackoff(500*time.Millisecond, 30*time.Second, 2, jitter)
	nominal := []time.Duration{
		500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second,
	}
	for i, want := range nominal {
		got := b.next()
		upper := want + time.Duration(float64(want)*jitter)
		if got < want || got > upper {
			t.Fatalf("next #%d = %v, want [%v, %v]", i+1, got, want, upper)
		}
	}
}

// 负的抖动比例表示关闭抖动:返回值必须正好是名义退避。
func TestBackoff_NegativeJitterDisablesIt(t *testing.T) {
	b := newBackoff(10*time.Millisecond, time.Second, 2, -1)
	if got := b.next(); got != 10*time.Millisecond {
		t.Errorf("first next = %v, want 10ms exactly", got)
	}
	if got := b.next(); got != 20*time.Millisecond {
		t.Errorf("second next = %v, want 20ms exactly", got)
	}
}

// 非法参数归一:base 非正取默认值,max 小于 base 时取 base,mult 小于 1 取 1。
func TestNewBackoff_NormalizesInvalidParams(t *testing.T) {
	b := newBackoff(0, time.Millisecond, 0.5, -1)
	if b.base != 500*time.Millisecond {
		t.Errorf("base = %v, want 500ms", b.base)
	}
	if b.max != b.base {
		t.Errorf("max = %v, want it raised to base %v", b.max, b.base)
	}
	if b.mult != 1 {
		t.Errorf("mult = %v, want 1", b.mult)
	}
	if b.jitter != 0 {
		t.Errorf("jitter = %v, want 0", b.jitter)
	}
}

// 连续失败时退避下界(current)必须递增,且封顶在 max:broker 宕机几分钟时不能无界增长。
//
// 断言盯的是 b.current 而不是 next() 的返回值:返回值带 jitter,在封顶阶段于 [max, 2*max)
// 内随机,单次采样完全可能比上一次小。保证不紧循环的是 current(下界),它必须单调不减。
func TestFetchBackoff_GrowsAndCapsAtMax(t *testing.T) {
	b := newFetchBackoff()

	prevCurrent := time.Duration(0)
	for i := 0; i < 40; i++ {
		got := b.next()
		if b.current < prevCurrent {
			t.Fatalf("current = %v at call %d, want >= previous %v: backoff must not shrink on consecutive failures", b.current, i, prevCurrent)
		}
		if got >= 2*30*time.Second {
			t.Fatalf("next() = %v at call %d, want < 2x max (60s)", got, i)
		}
		if got < prevCurrent && prevCurrent < 30*time.Second {
			t.Fatalf("next() = %v at call %d, below the lower bound %v", got, i, prevCurrent)
		}
		prevCurrent = b.current
	}
	if b.current != 30*time.Second {
		t.Errorf("current = %v after 40 failures, want the 30s cap", b.current)
	}
}

// 成功取到消息后 reset:下一次失败必须从起点重新开始,而不是沿用上次的高位。
func TestFetchBackoff_ResetRestartsFromBase(t *testing.T) {
	b := newFetchBackoff()
	for i := 0; i < 10; i++ {
		b.next()
	}
	b.reset()

	if got := b.next(); got < 100*time.Millisecond || got >= 200*time.Millisecond {
		t.Errorf("next() after reset = %v, want [100ms, 200ms)", got)
	}
}

// 接线验证:broker 持续不可达时,真实 fetch 间隔必须逐次拉长。
// 只断言下界——jitter 只会让间隔更长,不会更短。
//
// 只取前 3 次失败:之后的等待会指数增长到秒级,超出 waitFor 的上限,
// 而前 3 次已足以证明退避确实被接线(没有退避时 4 次失败会在毫秒内完成)。
func TestFetch_RetriesWithGrowingBackoff(t *testing.T) {
	reader := newFakeReader()
	reader.setFetchErr(errors.New("broker unreachable"))
	q := newTestQueue(t, ConsumerConfig{}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		t.Error("handler must not be called while fetch keeps failing")
		return nil
	}))

	go q.Start()
	defer q.Stop()
	waitFor(t, "4 fetch calls (3 failures spaced out)", func() bool { return reader.fetchCount() >= 4 })
	reader.clearFetchErr()

	gaps := reader.fetchGaps()
	// 第 1 次失败后等 [100ms,200ms),第 2 次后等 [200ms,400ms),第 3 次后 [400ms,800ms)。
	for i := 0; i < 3; i++ {
		minGap := 100 * time.Millisecond << i
		if gaps[i] < minGap {
			t.Errorf("gap after failure %d = %v, want >= %v", i+1, gaps[i], minGap)
		}
	}
}

// 对照组:fetch 正常时不引入任何等待。
func TestFetch_NoBackoffWhenSucceeding(t *testing.T) {
	var handled atomic.Int32
	reader := newFakeReader(
		buildTestKafkaMessage("t", 0, 0, "k", "a", time.Now()),
		buildTestKafkaMessage("t", 0, 1, "k", "b", time.Now()),
	)
	q := newTestQueue(t, ConsumerConfig{}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		handled.Add(1)
		return nil
	}))

	go q.Start()
	defer q.Stop()
	waitFor(t, "2 messages handled", func() bool { return handled.Load() == 2 })

	if gaps := reader.fetchGaps(); len(gaps) > 0 && gaps[0] >= 100*time.Millisecond {
		t.Errorf("gap between successful fetches = %v, want < 100ms: backoff must not apply to success", gaps[0])
	}
}
