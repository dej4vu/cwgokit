package kq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	kqhandler "github.com/dej4vu/cwgokit/queue/kq/handler"
	"github.com/dej4vu/cwgokit/queue/kq/message"
)

// fakeDlq 记录转投调用,用于断言停机时不转投。
type fakeDlq struct {
	calls int
}

func (d *fakeDlq) Publish(context.Context, *DlqMessage) error {
	d.calls++
	return nil
}

func (d *fakeDlq) Close() error { return nil }

// newTestQueue 用 fake reader 构造 Queue,不连 broker。cfg 为 nil 时用最小配置。
func newTestQueue(t *testing.T, cfg ConsumerConfig, reader kafkaReader, h kqhandler.Handler, opts ...QueueOption) *Queue {
	t.Helper()
	if cfg.Brokers == nil {
		cfg.Brokers = []string{"unused:9092"}
	}
	if cfg.Group == "" {
		cfg.Group = "g"
	}
	if cfg.Topic == "" && len(cfg.Topics) == 0 {
		cfg.Topic = "t"
	}
	if cfg.RetryBackoff == 0 {
		cfg.RetryBackoff = time.Millisecond
	}
	q, err := newQueueWithReader(cfg, h, reader, opts...)
	if err != nil {
		t.Fatalf("newQueueWithReader: %v", err)
	}
	return q
}

// 等待 condition 成立,超时则 fatal。
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// stopFast 调用 Stop 并断言它立刻返回。
//
// Stop 在等不到 Start 退出时会等到 ShutdownTimeout(默认 8s)才返回。只断言最终状态的
// 测试会被这种"被超时掩盖的死锁"骗过,所以凡是 Stop 应当立即返回的地方都用它。
func stopFast(t *testing.T, q *Queue) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		q.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Stop did not return promptly: Start is probably still running (shutdown deadlock?)")
	}
}

// P0-1 端到端:一条毒消息的 panic 不能终止消费循环,后续消息照常处理,
// 且毒消息本身也会被提交(未启用 DLQ 时记录后跳过)。
func TestStart_HandlerPanicDoesNotStopLoop(t *testing.T) {
	reader := newFakeReader(
		buildTestKafkaMessage("t", 0, 0, "k", "poison", time.Now()),
		buildTestKafkaMessage("t", 0, 1, "k", "fine", time.Now()),
	)
	var handled []string
	q := newTestQueue(t, ConsumerConfig{}, reader, handlerFunc(func(_ context.Context, msg message.Message) error {
		if string(msg.Value()) == "poison" {
			panic("boom")
		}
		handled = append(handled, string(msg.Value()))
		return nil
	}))
	defer q.Stop()

	go q.Start()
	waitFor(t, "both offsets committed", func() bool {
		c := reader.committed()
		return len(c) == 2 && c[0] == 0 && c[1] == 1
	})
	if len(handled) != 1 || handled[0] != "fine" {
		t.Errorf("handled = %v, want [fine]", handled)
	}
}

// Stop 必须等在途消息处理完并提交后才返回,不能把处理到一半的消息丢掉。
func TestStop_WaitsForInflightMessage(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 5, "k", "slow", time.Now()))
	entered := make(chan struct{})
	release := make(chan struct{})
	q := newTestQueue(t, ConsumerConfig{}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		close(entered)
		<-release
		return nil
	}))

	go q.Start()
	<-entered

	stopped := make(chan struct{})
	go func() {
		q.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while a message was still being handled")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return after the handler finished")
	}
	if c := reader.committed(); len(c) != 1 || c[0] != 5 {
		t.Errorf("committed = %v, want [5]: the in-flight message must be committed on shutdown", c)
	}
}

// 停机时在途消息处理失败:不能转投 DLQ(没时间可靠转投),也不能提交,
// 留给下次启动重新消费。
//
// 对照组是 TestConsume_FailureIsDeadLettered:只有停机才跳过 DLQ,
// 否则这个用例可能因为 DLQ 路径根本没被走到而假通过。
func TestStop_InflightFailureIsNotDeadLettered(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 9, "k", "v", time.Now()))
	entered := make(chan struct{})
	release := make(chan struct{})
	dlq := &fakeDlq{}
	q := newTestQueue(t, ConsumerConfig{}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		close(entered)
		<-release
		return errors.New("failed during shutdown")
	}), WithDlqPublisher(dlq))

	go q.Start()
	<-entered
	go q.Stop()
	// 等 Stop 开始取消 ctx 后再放行 handler。
	time.Sleep(20 * time.Millisecond)
	close(release)
	stopFast(t, q) // 等待第一次 Stop 完成(幂等)。

	if dlq.calls != 0 {
		t.Errorf("DLQ publisher called %d times, want 0 during shutdown", dlq.calls)
	}
	if c := reader.committed(); len(c) != 0 {
		t.Errorf("committed = %v, want none: a failed in-flight message must be redelivered", c)
	}
}

// 正常运行时 handler 重试耗尽:必须转投 DLQ,然后提交 offset。
func TestConsume_FailureIsDeadLettered(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 3, "k", "v", time.Now()))
	dlq := &fakeDlq{}
	q := newTestQueue(t, ConsumerConfig{MaxRetries: 1}, reader, failHandler{}, WithDlqPublisher(dlq))
	defer q.Stop()

	go q.Start()
	waitFor(t, "offset 3 committed after dead-lettering", func() bool {
		c := reader.committed()
		return len(c) == 1 && c[0] == 3
	})
	if dlq.calls != 1 {
		t.Errorf("DLQ publisher called %d times, want 1", dlq.calls)
	}
}

// ---- Processors > 0:并发处理,按取出顺序提交 ----

// 消息按 offset 顺序 fetch;偶数条故意处理得慢。提交仍必须严格按 0,1,2,... 的顺序。
func TestConcurrent_CommitsInFetchOrder(t *testing.T) {
	const total = 12
	msgs := make([]*kafka.Message, 0, total)
	for i := 0; i < total; i++ {
		msgs = append(msgs, buildTestKafkaMessage("t", 0, int64(i), "k", fmt.Sprint(i), time.Now()))
	}
	reader := newFakeReader(msgs...)
	q := newTestQueue(t, ConsumerConfig{Processors: 4}, reader, handlerFunc(func(_ context.Context, msg message.Message) error {
		if msg.Offset%2 == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		return nil
	}))
	defer q.Stop()

	go q.Start()
	waitFor(t, "all offsets committed", func() bool { return len(reader.committed()) == total })

	got := reader.committed()
	for i, off := range got {
		if off != int64(i) {
			t.Fatalf("commit order = %v, want strictly ascending by fetch order", got)
		}
	}
}

// 并发处理数不能超过 Processors。
func TestConcurrent_RespectsProcessorLimit(t *testing.T) {
	const total = 16
	msgs := make([]*kafka.Message, 0, total)
	for i := 0; i < total; i++ {
		msgs = append(msgs, buildTestKafkaMessage("t", 0, int64(i), "k", "v", time.Now()))
	}
	reader := newFakeReader(msgs...)

	const processors = 3
	var (
		mu      sync.Mutex
		active  int
		maxSeen int
	)
	release := make(chan struct{})
	q := newTestQueue(t, ConsumerConfig{Processors: processors}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		mu.Lock()
		active++
		if active > maxSeen {
			maxSeen = active
		}
		mu.Unlock()
		<-release
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}))

	go q.Start()
	// 等 worker 把名额占满。
	waitFor(t, "workers to saturate", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return active == processors
	})
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	got := maxSeen
	mu.Unlock()
	// 下界证明并发确实发生(inline 实现下 maxSeen 只会是 1),上界证明没有超发。
	if got != processors {
		t.Errorf("max concurrent handlers = %d, want exactly %d", got, processors)
	}
	close(release)
	stopFast(t, q)
}

// 并发模式停机:等所有在途 handler 跑完并提交后,Stop 才返回。
// 消息数 = Processors,保证每条都已进入 handler,没有"尚未 fetch"的窗口。
func TestConcurrent_StopDrainsInflight(t *testing.T) {
	msgs := []*kafka.Message{
		buildTestKafkaMessage("t", 0, 0, "k", "v", time.Now()),
		buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now()),
	}
	reader := newFakeReader(msgs...)
	var entered atomic.Int32
	release := make(chan struct{})
	q := newTestQueue(t, ConsumerConfig{Processors: 2}, reader, handlerFunc(func(_ context.Context, _ message.Message) error {
		entered.Add(1)
		<-release
		return nil
	}))

	go q.Start()
	waitFor(t, "both handlers to start", func() bool { return entered.Load() == 2 })

	stopped := make(chan struct{})
	go func() {
		q.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while handlers were still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not return after handlers finished")
	}
	if c := reader.committed(); len(c) != 2 {
		t.Errorf("committed = %v, want both in-flight messages committed", c)
	}
}

// 并发模式停机时某条处理失败:不能提交它,也不能提交它之后的任何消息
// (否则会越过它、把它丢掉)。全部留给下次启动。
//
// 构造:offset 0 的 handler 阻塞到 Stop 取消 ctx 后才失败;offset 1 在此之前已成功。
// 由于提交必须按序,offset 1 不能先于 offset 0 提交,所以最终一条都不能提交。
func TestConcurrent_StopFailureHaltsOrderedCommits(t *testing.T) {
	msgs := []*kafka.Message{
		buildTestKafkaMessage("t", 0, 0, "k", "first", time.Now()),
		buildTestKafkaMessage("t", 0, 1, "k", "second", time.Now()),
	}
	reader := newFakeReader(msgs...)
	secondDone := make(chan struct{})
	q := newTestQueue(t, ConsumerConfig{Processors: 2}, reader, handlerFunc(func(ctx context.Context, msg message.Message) error {
		if msg.Offset == 1 {
			close(secondDone)
			return nil
		}
		// offset 0:等 ctx 被停机取消后再失败,模拟被中断的处理。
		<-ctx.Done()
		return ctx.Err()
	}), WithDlqPublisher(&fakeDlq{}))

	go q.Start()
	<-secondDone
	stopFast(t, q)

	if c := reader.committed(); len(c) != 0 {
		t.Errorf("committed = %v, want none: a failed message must not be skipped over by later commits", c)
	}
}
