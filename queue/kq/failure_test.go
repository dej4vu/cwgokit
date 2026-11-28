package kq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/message"
)

// recordingDlq 记录转投次数,可配置转投失败。
type recordingDlq struct {
	err   error
	calls int
}

func (d *recordingDlq) Publish(context.Context, *DlqMessage) error {
	d.calls++
	return d.err
}

func (d *recordingDlq) Close() error { return nil }

// failureRecorder 收集 FailureHandler 收到的 FailureInfo。
type failureRecorder struct {
	mu    sync.Mutex
	infos []FailureInfo
}

func (r *failureRecorder) handler(_ context.Context, _ message.Message, info FailureInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.infos = append(r.infos, info)
}

func (r *failureRecorder) got() []FailureInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]FailureInfo(nil), r.infos...)
}

// 转投成功:DeadLettered=true,没有 DLQ 错误,Attempts 是实际尝试次数。
func TestFailureHandler_DeadLettered(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 7, "k", "v", time.Now()))
	dlq := &recordingDlq{}
	rec := &failureRecorder{}
	cfg := testConsumerCfg("dlq-topic")
	cfg.MaxRetries, cfg.RetryBackoff = 1, time.Millisecond

	q := newTestQueue(t, cfg, reader, failHandler{}, WithDlqPublisher(dlq), WithFailureHandler(rec.handler))
	defer q.Stop()

	go q.Start()
	waitFor(t, "offset 7 committed after dead-lettering", func() bool {
		c := reader.committed()
		return len(c) == 1 && c[0] == 7
	})

	infos := rec.got()
	if len(infos) != 1 {
		t.Fatalf("FailureHandler called %d times, want 1", len(infos))
	}
	info := infos[0]
	if !info.DeadLettered {
		t.Error("DeadLettered = false, want true: message was published to DLQ")
	}
	if info.DlqErr != nil {
		t.Errorf("DlqErr = %v, want nil", info.DlqErr)
	}
	if info.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2 (1 attempt + 1 retry)", info.Attempts)
	}
	if info.Err == nil {
		t.Error("Err = nil, want the last handler error")
	}
	if dlq.calls != 1 {
		t.Errorf("DLQ publish calls = %d, want 1", dlq.calls)
	}
}

// 转投失败:DeadLettered=false 且 DlqErr 非空 —— 调用方据此判断消息已丢失。
func TestFailureHandler_DlqPublishFailed(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 8, "k", "v", time.Now()))
	dlqErr := errors.New("dlq broker down")
	dlq := &recordingDlq{err: dlqErr}
	rec := &failureRecorder{}

	q := newTestQueue(t, testConsumerCfg("dlq-topic"), reader, failHandler{},
		WithDlqPublisher(dlq), WithFailureHandler(rec.handler))
	defer q.Stop()

	go q.Start()
	waitFor(t, "offset 8 committed after DLQ failure", func() bool {
		c := reader.committed()
		return len(c) == 1 && c[0] == 8
	})

	infos := rec.got()
	if len(infos) != 1 {
		t.Fatalf("FailureHandler called %d times, want 1", len(infos))
	}
	info := infos[0]
	if info.DeadLettered {
		t.Error("DeadLettered = true, want false: DLQ publish failed")
	}
	if !errors.Is(info.DlqErr, dlqErr) {
		t.Errorf("DlqErr = %v, want it to wrap %v", info.DlqErr, dlqErr)
	}
	if info.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1 (MaxRetries=0)", info.Attempts)
	}
}

// 未启用 DLQ:消息直接跳过,DeadLettered=false 且没有 DLQ 错误。
func TestFailureHandler_DlqDisabled(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 9, "k", "v", time.Now()))
	rec := &failureRecorder{}

	q := newTestQueue(t, testConsumerCfg(""), reader, failHandler{}, WithFailureHandler(rec.handler))
	defer q.Stop()

	go q.Start()
	waitFor(t, "offset 9 committed without DLQ", func() bool {
		c := reader.committed()
		return len(c) == 1 && c[0] == 9
	})

	infos := rec.got()
	if len(infos) != 1 {
		t.Fatalf("FailureHandler called %d times, want 1", len(infos))
	}
	if infos[0].DeadLettered {
		t.Error("DeadLettered = true, want false: no DLQ configured")
	}
	if infos[0].DlqErr != nil {
		t.Errorf("DlqErr = %v, want nil", infos[0].DlqErr)
	}
}

// FailureHandler panic 不能吞掉 ErrorHandler,也不能阻止提交。
func TestFailureHandler_PanicIsContained(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 10, "k", "v", time.Now()))
	var errCalls int

	q := newTestQueue(t, testConsumerCfg(""), reader, failHandler{},
		WithFailureHandler(func(context.Context, message.Message, FailureInfo) {
			panic("failure handler boom")
		}),
		WithErrorHandler(func(context.Context, message.Message, error) {
			errCalls++
		}),
	)
	defer q.Stop()

	go q.Start()
	waitFor(t, "offset 10 committed despite callback panic", func() bool {
		c := reader.committed()
		return len(c) == 1 && c[0] == 10
	})
	if errCalls != 1 {
		t.Errorf("ErrorHandler calls = %d, want 1: a panicking FailureHandler must not skip it", errCalls)
	}
}

// 停机中的失败不触发 FailureHandler(那条消息没有结论,下次启动会重新消费)。
func TestFailureHandler_NotCalledOnShutdown(t *testing.T) {
	reader := newFakeReader(buildTestKafkaMessage("t", 0, 11, "k", "v", time.Now()))
	entered := make(chan struct{})
	release := make(chan struct{})
	rec := &failureRecorder{}

	q := newTestQueue(t, testConsumerCfg("dlq-topic"), reader, handlerFunc(func(context.Context, message.Message) error {
		close(entered)
		<-release
		return errors.New("failed during shutdown")
	}), WithDlqPublisher(&recordingDlq{}), WithFailureHandler(rec.handler))

	go q.Start()
	<-entered
	go q.Stop()
	time.Sleep(20 * time.Millisecond)
	close(release)
	stopFast(t, q)

	if infos := rec.got(); len(infos) != 0 {
		t.Errorf("FailureHandler called %d times during shutdown, want 0", len(infos))
	}
}
