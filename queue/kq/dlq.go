package kq

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bytedance/sonic"
	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/segmentio/kafka-go"
)

// DLQ 头部约定:错误元数据写入消息 headers,便于不反序列化信封即可初筛。
// 完整元数据(原 topic/partition/offset 等)在信封 value 里,见 DlqMessage。
const (
	// HeaderDlq 标记该消息来自 DLQ 转投,值为 "true"
	HeaderDlq = "x-kq-dlq"
	// HeaderSrcTopic 原始 topic
	HeaderSrcTopic = "x-kq-src-topic"
	// HeaderSrcGroup 消费该消息的消费者组
	HeaderSrcGroup = "x-kq-src-group"
	// HeaderError 重试耗尽后最后一次的处理错误
	HeaderError = "x-kq-error"
	// HeaderRetries 进程内重试次数
	HeaderRetries = "x-kq-retries"
	// HeaderDlqVersion 死信信封版本,无需反序列化 value 即可判断
	HeaderDlqVersion = "x-kq-dlq-version"
)

const (
	// DlqVersion 当前死信信封版本
	DlqVersion = 2
	// dlqMaxPublishRetries DLQ 转投自身的重试次数(超过后放弃并上抛错误)
	dlqMaxPublishRetries = 3
	// dlqPublishBackoff DLQ 转投重试基础间隔,第 i 次前等待 i*dlqPublishBackoff
	dlqPublishBackoff = 500 * time.Millisecond
)

// DlqHeader 原始消息 header。Value 在 JSON 中按 base64 编码,支持任意二进制值。
type DlqHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// DlqMessage 死信信封:保留原消息全部元数据,供 DLQ 消费者审查与重放。
// Version=0 表示阶段 B 之前写入的 v1 信封(没有 Version/Group/Headers)。
type DlqMessage struct {
	// Version 信封版本,当前为 2;v1 缺省为 0
	Version int `json:"version,omitempty"`
	// Topic 原始 topic
	Topic string `json:"topic"`
	// Partition 原始分区
	Partition int `json:"partition"`
	// Offset 原始 offset
	Offset int64 `json:"offset"`
	// Group 消费该消息的消费者组
	Group string `json:"group,omitempty"`
	// Key 原始消息 key(json 序列化为 base64)
	Key []byte `json:"key,omitempty"`
	// Value 原始消息内容
	Value []byte `json:"value"`
	// Headers 原始消息 headers,重放时原样写回
	Headers []DlqHeader `json:"headers,omitempty"`
	// Timestamp 原始消息时间戳
	Timestamp time.Time `json:"timestamp"`
	// Retries 进程内重试次数
	Retries int `json:"retries"`
	// Error 重试耗尽后最后一次的处理错误
	Error string `json:"error"`
	// DlqTime 转投时间
	DlqTime time.Time `json:"dlq_time"`
}

// newDlqMessage 由原始消息构造死信信封
func newDlqMessage(msg *kafka.Message, retries int, err error, group string) *DlqMessage {
	env := &DlqMessage{
		Version:   DlqVersion,
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Group:     group,
		Key:       msg.Key,
		Value:     msg.Value,
		Timestamp: msg.Time,
		Retries:   retries,
		Error:     err.Error(),
		DlqTime:   time.Now(),
	}
	if len(msg.Headers) > 0 {
		env.Headers = make([]DlqHeader, len(msg.Headers))
		for i, header := range msg.Headers {
			env.Headers[i] = DlqHeader{Key: header.Key, Value: header.Value}
		}
	}
	return env
}

// dlqWriter DLQ 转投器:独立 kafka.Writer 同步写,保证先落 DLQ 再提交原消息。
type dlqWriter struct {
	writer *kafka.Writer
	group  string
}

// newDlqWriter 创建 DLQ 转投器。DLQ topic 允许自动创建以便开箱即用;
// 生产环境建议预先建好(分区数 1 即可,顺序保审查可读性)。
func newDlqWriter(cfg ConsumerConfig) *dlqWriter {
	return &dlqWriter{
		group:  cfg.Group,
		writer: newDlqKafkaWriter(cfg),
	}
}

// newDlqKafkaWriter 构造 DLQ 的 kafka.Writer。认证与消费端共用同一套配置:
// 消费端能连上的集群,DLQ writer 也必须能连上。
func newDlqKafkaWriter(cfg ConsumerConfig) *kafka.Writer {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Topic:                  cfg.DlqTopic,
		Balancer:               &kafka.LeastBytes{},
		Compression:            kafka.Snappy,
		AllowAutoTopicCreation: true,
		// 死信必须等到 broker 确认才算"已落 DLQ",否则会静默丢失。
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		// DLQ 转投发生在消费循环里,kafka-go 默认的 10 次 × 10s 最坏会卡住分区约 100s。
		MaxAttempts:  DefaultMaxAttempts,
		WriteTimeout: DefaultWriteTimeout,
		Logger:       kafkaInfoLogger,
		ErrorLogger:  kafkaErrorLogger,
	}
	transport, err := cfg.auth().transport()
	if err != nil {
		panic(fmt.Errorf("kq: dlq writer auth config: %w", err))
	}
	// 只有非 nil 才赋值:把 nil *kafka.Transport 塞进接口字段会得到一个非 nil 的接口值,
	// kafka-go 使用时会 panic。
	if transport != nil {
		w.Transport = transport
	}
	return w
}

// buildDlqRecord 由死信信封组装 DLQ 消息记录
func buildDlqRecord(env *DlqMessage, group string) (kafka.Message, error) {
	value, err := sonic.Marshal(env)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("marshal dlq envelope: %w", err)
	}
	return kafka.Message{
		// 保留原始 key,使 DLQ 分区分布与原消息一致,便于按 key 关联排查
		Key:   env.Key,
		Value: value,
		Headers: []kafka.Header{
			{Key: HeaderDlq, Value: []byte("true")},
			{Key: HeaderSrcTopic, Value: []byte(env.Topic)},
			{Key: HeaderSrcGroup, Value: []byte(group)},
			{Key: HeaderError, Value: []byte(env.Error)},
			{Key: HeaderRetries, Value: []byte(fmt.Sprintf("%d", env.Retries))},
			{Key: HeaderDlqVersion, Value: []byte(fmt.Sprintf("%d", DlqVersion))},
		},
	}, nil
}

// Publish 将死信信封转投 DLQ topic,自身重试 dlqMaxPublishRetries 次,
// 第 i 次前等待 i*dlqPublishBackoff。返回耗尽后的最后一次错误。
func (d *dlqWriter) Publish(ctx context.Context, env *DlqMessage) error {
	kmsg, err := buildDlqRecord(env, d.group)
	if err != nil {
		return err
	}

	var lastErr error
	for attempt := 0; attempt <= dlqMaxPublishRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return fmt.Errorf("dlq publish aborted by ctx: %w", ctx.Err())
			case <-time.After(time.Duration(attempt) * dlqPublishBackoff):
			}
		}
		if lastErr = d.writer.WriteMessages(ctx, kmsg); lastErr == nil {
			return nil
		}
		klog.Errorf("[kq] dlq publish failed, topic: %s, attempt: %d/%d, src topic: %s, offset: %d, error: %v",
			d.writer.Topic, attempt+1, dlqMaxPublishRetries+1, env.Topic, env.Offset, lastErr)
	}
	return fmt.Errorf("dlq publish exhausted after %d attempts: %w", dlqMaxPublishRetries+1, lastErr)
}

// Close 关闭底层 writer
func (d *dlqWriter) Close() error {
	return d.writer.Close()
}

// errDlqPublishFailed DLQ 转投最终失败时的包装错误,经 errorHandler 上抛
var errDlqPublishFailed = errors.New("dlq publish failed, message skipped (at-most-once)")
