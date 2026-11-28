package kq

import (
	"context"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/handler"
	"github.com/dej4vu/cwgokit/queue/kq/message"

	"github.com/cloudwego/kitex/pkg/klog"
)

// ErrorStore 错误持久化接口，由业务方实现存储逻辑
type ErrorStore interface {
	Save(ctx context.Context, record *ErrorRecord) error
}

// ErrorRecord 消费错误记录
type ErrorRecord struct {
	Topic     string    // 主题
	Partition int       // 分区
	Offset    int64     // 偏移量
	Key       string    // 消息 Key（人类可读）
	Value     string    // 消息内容（人类可读）
	Error     string    // 错误信息
	Timestamp time.Time // 发生时间
}

// PersistErrorHandler 创建持久化错误处理器
// 用法：kq.MustNewQueue(cfg, handler, kq.WithErrorHandler(PersistErrorHandler(store)))
func PersistErrorHandler(store ErrorStore) handler.ErrorHandler {
	return func(ctx context.Context, msg message.Message, err error) {
		record := &ErrorRecord{
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.Offset,
			Key:       string(msg.Key()),
			Value:     string(msg.Value()),
			Error:     err.Error(),
			Timestamp: time.Now(),
		}
		if saveErr := store.Save(ctx, record); saveErr != nil {
			klog.CtxErrorf(ctx, "[kq] failed to save error record: topic=%s, partition=%d, offset=%d, error=%v",
				record.Topic, record.Partition, record.Offset, saveErr)
		}
	}
}
