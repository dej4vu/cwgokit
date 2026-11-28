package kq

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/message"
)

func TestPermanent_NilStaysNil(t *testing.T) {
	if err := Permanent(nil); err != nil {
		t.Errorf("Permanent(nil) = %v, want nil", err)
	}
}

// 标记后既能识别为永久错误,也保留原始错误链。
func TestPermanent_PreservesCause(t *testing.T) {
	cause := errors.New("bad json")
	err := Permanent(cause)

	if !IsPermanent(err) {
		t.Error("IsPermanent(Permanent(x)) = false, want true")
	}
	if !errors.Is(err, cause) {
		t.Errorf("error chain lost the cause %v", cause)
	}
}

// 多层包装后仍然可识别。
func TestPermanent_SurvivesWrapping(t *testing.T) {
	err := fmt.Errorf("handler: %w", fmt.Errorf("decode: %w", Permanent(errors.New("bad json"))))
	if !IsPermanent(err) {
		t.Error("IsPermanent(wrapped) = false, want true")
	}
}

func TestIsPermanent_PlainErrorIsFalse(t *testing.T) {
	if IsPermanent(errors.New("transient")) {
		t.Error("IsPermanent(plain error) = true, want false")
	}
	if IsPermanent(nil) {
		t.Error("IsPermanent(nil) = true, want false")
	}
}

// 永久错误不重试:handler 只被调用一次,Attempts=1。
func TestHandleWithRetry_PermanentErrorIsNotRetried(t *testing.T) {
	calls := 0
	h := handlerFunc(func(_ context.Context, _ message.Message) error {
		calls++
		return Permanent(errors.New("bad json"))
	})
	cfg := testConsumerCfg("")
	cfg.MaxRetries, cfg.RetryBackoff = 5, time.Millisecond
	q := newTestQueue(t, cfg, newFakeReader(), h)
	defer q.Stop()

	src := buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now())
	attempts, err := q.handleWithRetry(context.Background(), src)

	if attempts != 1 {
		t.Errorf("attempts = %d, want 1: a permanent error must not be retried", attempts)
	}
	if !IsPermanent(err) {
		t.Errorf("err = %v, want it to stay permanent", err)
	}
	if calls != 1 {
		t.Errorf("handler calls = %d, want 1", calls)
	}
}
