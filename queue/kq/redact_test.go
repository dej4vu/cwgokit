package kq

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/message"
)

func redactTestMessage(value string) message.Message {
	return message.NewMessage(buildTestKafkaMessage("t", 0, 1, "k", value, time.Now()))
}

// 已进 DLQ 的消息只打元数据:payload 为空,不会把对话原文写进日志。
func TestBuildErrorLogView_DeadLetteredHasNoPayload(t *testing.T) {
	cfg := testConsumerCfg("dlq-topic")
	view := buildErrorLogView(cfg, redactTestMessage("user text"), errors.New("boom"), nil)

	if view.lost {
		t.Error("lost = true, want false: message was dead-lettered")
	}
	if view.payload != "" {
		t.Errorf("payload = %q, want empty for a dead-lettered message", view.payload)
	}
}

// DLQ 转投失败:消息即将丢失,必须保留正文。
func TestBuildErrorLogView_DlqPublishFailedKeepsPayload(t *testing.T) {
	cfg := testConsumerCfg("dlq-topic")
	err := fmt.Errorf("%w: %v: %v", errDlqPublishFailed, errors.New("boom"), errors.New("dlq down"))
	view := buildErrorLogView(cfg, redactTestMessage("user text"), err, nil)

	if !view.lost {
		t.Error("lost = false, want true: DLQ publish failed")
	}
	if view.payload != "user text" {
		t.Errorf("payload = %q, want the raw value", view.payload)
	}
}

// 未启用 DLQ:消息同样即将被跳过,必须保留正文。
func TestBuildErrorLogView_DlqDisabledKeepsPayload(t *testing.T) {
	view := buildErrorLogView(testConsumerCfg(""), redactTestMessage("user text"), errors.New("boom"), nil)

	if !view.lost {
		t.Error("lost = false, want true: no DLQ configured")
	}
	if view.payload != "user text" {
		t.Errorf("payload = %q, want the raw value", view.payload)
	}
}

// 脱敏钩子只影响日志:丢失路径也走钩子,返回值替代原文。
func TestBuildErrorLogView_RedactorReplacesPayload(t *testing.T) {
	cfg := testConsumerCfg("dlq-topic")
	err := fmt.Errorf("%w: %v", errDlqPublishFailed, errors.New("dlq down"))
	view := buildErrorLogView(cfg, redactTestMessage(`{"user_text":"secret"}`), err,
		func(topic string, value []byte) string {
			if topic != "t" {
				t.Errorf("redactor topic = %q, want t", topic)
			}
			return fmt.Sprintf("<redacted %d bytes>", len(value))
		})

	if !view.lost {
		t.Error("lost = false, want true")
	}
	if view.payload != `<redacted 22 bytes>` {
		t.Errorf("payload = %q, want the redacted placeholder", view.payload)
	}
}

// 钩子返回空串 = 连丢失路径也不打正文,用于严格环境。
func TestBuildErrorLogView_RedactorCanSuppressPayload(t *testing.T) {
	cfg := testConsumerCfg("")
	view := buildErrorLogView(cfg, redactTestMessage("secret"), errors.New("boom"),
		func(string, []byte) string { return "" })

	if !view.lost {
		t.Error("lost = false, want true")
	}
	if view.payload != "" {
		t.Errorf("payload = %q, want empty when the redactor suppresses it", view.payload)
	}
}

// 未设置 WithErrorHandler 时,NewQueue 必须装上默认处理器;显式设置时不被覆盖。
func TestNewQueue_DefaultErrorHandlerIsWired(t *testing.T) {
	q, err := NewQueue(testConsumerCfg(""), failHandler{})
	if err != nil {
		t.Fatalf("NewQueue: %v", err)
	}
	defer q.Stop()

	if q.errorHandler == nil {
		t.Fatal("errorHandler = nil, want the default handler")
	}
	q.errorHandler(context.Background(), redactTestMessage("v"), errors.New("boom"))
}
