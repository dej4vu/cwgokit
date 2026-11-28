package kq

import (
	"context"
	"time"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/segmentio/kafka-go"

	"github.com/dej4vu/cwgokit/queue/kq/internal"
)

const (
	defaultAsyncChunkSize     = 100
	defaultAsyncFlushInterval = 100 * time.Millisecond
)

// PushErrorHandler 异步推送失败时的回调。records 是写出失败的那一批。
type PushErrorHandler func(records []Record, err error)

// PushOption 定制 Pusher 的推送方式。
type PushOption func(*pushOptions)

type pushOptions struct {
	async         bool
	onError       PushErrorHandler
	chunkSize     int
	flushInterval time.Duration
	balancer      *Balancer
}

func defaultPushOptions() pushOptions {
	return pushOptions{
		chunkSize:     defaultAsyncChunkSize,
		flushInterval: defaultAsyncFlushInterval,
	}
}

// WithSyncPush 同步推送(默认):Push 阻塞到 broker ack,失败把错误返回给调用方。
func WithSyncPush() PushOption {
	return func(o *pushOptions) {
		o.async = false
	}
}

// WithBalancer 覆盖 ProducerConfig.Balancer:选项优先于配置。
// 适用于同一份配置下,个别链路需要不同分区策略的场景(如日志类消息用轮询)。
// 非法值在 NewPusher 时 panic,与 ProducerConfig.Balancer 一致。
func WithBalancer(b Balancer) PushOption {
	return func(o *pushOptions) {
		o.balancer = &b
	}
}

// WithAsyncPush 异步推送:Push 立即返回,消息在后台攒批写出;
// 写失败只通过 onError 上报,调用方拿不到发送结果。
// onError 为 nil 时失败只记日志。Close 会刷出缓冲中的消息。
//
// 需要可靠投递的链路(如 outbox)不要用异步模式:它没有"发送成功"的返回值。
func WithAsyncPush(onError PushErrorHandler) PushOption {
	return func(o *pushOptions) {
		o.async = true
		o.onError = onError
	}
}

// WithChunkSize 攒批条数阈值,满则写出(异步模式生效)。
func WithChunkSize(n int) PushOption {
	return func(o *pushOptions) {
		if n > 0 {
			o.chunkSize = n
		}
	}
}

// WithFlushInterval 未满批时的最长等待(异步模式生效)。
func WithFlushInterval(d time.Duration) PushOption {
	return func(o *pushOptions) {
		if d > 0 {
			o.flushInterval = d
		}
	}
}

// asyncExecutor 是异步推送的后台攒批写入器。
//
// 来源: go-zero core/executors 的 ChunkExecutor。与 go-queue/kq 的差异:
// Close/Wait 可等待地刷出缓冲,不会在停机时丢消息。
type asyncExecutor struct {
	executor *internal.ChunkExecutor[Record]
	writer   kafkaWriter
	topic    string
	onError  PushErrorHandler
}

func newAsyncExecutor(topic string, writer kafkaWriter, opts pushOptions) *asyncExecutor {
	e := &asyncExecutor{writer: writer, topic: topic, onError: opts.onError}
	e.executor = internal.NewChunkExecutor(e.write,
		internal.WithChunkSize(opts.chunkSize),
		internal.WithFlushInterval(opts.flushInterval))
	return e
}

// Add 把一条消息交给后台攒批。
func (e *asyncExecutor) Add(records ...Record) {
	for _, rec := range records {
		e.executor.Add(rec)
	}
}

// write 是 ChunkExecutor 的批量执行函数。panic 由 ChunkExecutor 捕获,不会终止后台 goroutine。
func (e *asyncExecutor) write(records []Record) {
	msgs := make([]kafka.Message, 0, len(records))
	for _, rec := range records {
		msgs = append(msgs, toKafkaMessage(rec.Key, rec.Value, rec.Headers))
	}
	if err := e.writer.WriteMessages(context.Background(), msgs...); err != nil {
		klog.Errorf("[kq] async write failed, topic: %s, count: %d, error: %v", e.topic, len(records), err)
		if e.onError != nil {
			e.onError(records, err)
		}
	}
}

// Wait 刷出缓冲中的消息并等待写出完成。
func (e *asyncExecutor) Wait() {
	e.executor.Wait()
}
