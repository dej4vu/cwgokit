package kq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// newAsyncPusher 构造走 ChunkExecutor 的异步 Pusher,writer 可控。
func newAsyncPusher(t *testing.T, rw *recordingWriter, onError func([]Record, error), opts ...PushOption) *Pusher {
	t.Helper()
	opts = append([]PushOption{WithAsyncPush(onError)}, opts...)
	return newPusherWithWriter(ProducerConfig{Topic: "t"}, rw, resolvePushOptions(opts...))
}

// 异步模式:Push 立即返回,消息在后台攒批写出。
func TestAsyncPush_ReturnsImmediatelyAndFlushesOnSize(t *testing.T) {
	rw := &recordingWriter{}
	p := newAsyncPusher(t, rw, nil, WithChunkSize(3), WithFlushInterval(time.Hour))

	start := time.Now()
	for i := 0; i < 3; i++ {
		if err := p.Push(context.Background(), "v"); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("3 async Push calls took %v, they must not block on the broker", elapsed)
	}
	closeFast(t, p) // Close 刷出缓冲

	batches := rw.snapshot()
	if len(batches) != 1 || len(batches[0]) != 3 {
		t.Fatalf("batches = %d x ..., want one batch of 3", len(batches))
	}
}

// 异步模式:未满批时按 flush 间隔写出。
func TestAsyncPush_FlushesOnInterval(t *testing.T) {
	rw := &recordingWriter{}
	p := newAsyncPusher(t, rw, nil, WithChunkSize(100), WithFlushInterval(20*time.Millisecond))

	_ = p.Push(context.Background(), "v")
	deadline := time.Now().Add(2 * time.Second)
	for len(rw.snapshot()) == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if len(rw.snapshot()) != 1 {
		t.Fatalf("batches = %d, want 1 flushed by the interval", len(rw.snapshot()))
	}
	closeFast(t, p)
}

// closeFast 关闭 Pusher 并断言 Close 立刻返回。
func closeFast(t *testing.T, p *Pusher) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = p.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Close did not return promptly")
	}
}

// 异步模式最关键的正确性:Close 必须把缓冲里的消息刷出去,不能丢。
func TestAsyncPush_CloseFlushesBufferedMessages(t *testing.T) {
	rw := &recordingWriter{}
	p := newAsyncPusher(t, rw, nil, WithChunkSize(1000), WithFlushInterval(time.Hour))

	for i := 0; i < 5; i++ {
		_ = p.Push(context.Background(), "v")
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	total := 0
	for _, b := range rw.snapshot() {
		total += len(b)
	}
	if total != 5 {
		t.Fatalf("messages written on Close = %d, want 5: buffered messages must not be lost", total)
	}
}

// 异步模式的写失败只进回调,不返回给调用方。
func TestAsyncPush_WriteErrorsGoToCallback(t *testing.T) {
	rw := &recordingWriter{err: errors.New("broker down")}
	var (
		mu     sync.Mutex
		gotLen int
		gotErr error
	)
	p := newAsyncPusher(t, rw, func(records []Record, err error) {
		mu.Lock()
		defer mu.Unlock()
		gotLen, gotErr = len(records), err
	}, WithChunkSize(2), WithFlushInterval(time.Hour))

	if err := p.Push(context.Background(), "v"); err != nil {
		t.Fatalf("async Push returned %v, want nil", err)
	}
	_ = p.Push(context.Background(), "v") // 满 2 条触发写出 → 失败 → 回调
	p.Close()

	mu.Lock()
	defer mu.Unlock()
	if gotLen != 2 || !errors.Is(gotErr, rw.err) {
		t.Fatalf("onError(records=%d, err=%v), want 2 records and the write error", gotLen, gotErr)
	}
}

// onError 自身 panic 不能终止后台 flusher,后续消息仍要被写出。
func TestAsyncPush_CallbackPanicDoesNotKillFlusher(t *testing.T) {
	rw := &recordingWriter{err: errors.New("boom")}
	var calls int
	p := newAsyncPusher(t, rw, func([]Record, error) {
		calls++
		panic("callback panic")
	}, WithChunkSize(1), WithFlushInterval(time.Hour))

	_ = p.Push(context.Background(), "a")
	_ = p.Push(context.Background(), "b")
	p.Close()

	if calls != 2 {
		t.Fatalf("onError called %d times, want 2: a panicking callback must not stop the executor", calls)
	}
}

// 异步模式下 PushBatch 仍是同步的:调用方需要一个确定的同步出口。
func TestAsyncPush_PushBatchStaysSynchronous(t *testing.T) {
	rw := &recordingWriter{}
	p := newAsyncPusher(t, rw, nil, WithChunkSize(1000), WithFlushInterval(time.Hour))
	defer p.Close()

	err := p.PushBatch(context.Background(), []Record{{Value: []byte("x")}})
	if err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	if len(rw.snapshot()) != 1 {
		t.Fatalf("PushBatch must write synchronously even in async mode, got %d batches", len(rw.snapshot()))
	}
}

// 默认(未传 WithAsyncPush)仍是同步:Push 返回时消息已写出。
func TestPusher_DefaultIsSynchronous(t *testing.T) {
	rw := &recordingWriter{}
	p := newPusherWithWriter(ProducerConfig{Topic: "t"}, rw, resolvePushOptions())
	defer p.Close()

	if err := p.Push(context.Background(), "v"); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if len(rw.snapshot()) != 1 {
		t.Fatalf("batches = %d, want 1: default Push must be synchronous", len(rw.snapshot()))
	}
}
