package kq

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/segmentio/kafka-go"
)

// kafkaWriter 是 Pusher 依赖的写入能力。用接口隔离 kafka-go,
// 使 Push 的编排逻辑可以在不连 broker 的情况下测试。
type kafkaWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Record 一条待发送的消息。
type Record struct {
	// Key 分区键;nil 表示不指定 key,由 balancer 决定分区
	Key []byte
	// Value 消息内容
	Value []byte
	// Headers 可选的消息头
	Headers map[string]string
}

// Pusher Kafka 生产者
//
// 所有 Push* 方法同步写:WriteMessages 阻塞到 broker ack,发送失败把错误
// 返回给调用方。ChunkSize/BatchLinger 映射为 kafka.Writer 的攒批参数,
// 作用于 Writer 内部缓冲,不改变调用方的同步语义。
type Pusher struct {
	topic    string
	producer kafkaWriter
	// executor 非 nil 表示异步模式:消息先进后台攒批,而不是直接写。
	executor *asyncExecutor
}

// NewPusher 创建 Pusher。默认同步推送;传 WithAsyncPush 切换为异步攒批。
func NewPusher(cfg ProducerConfig, opts ...PushOption) *Pusher {
	klog.Infof("[kq] creating pusher for topic: %s, brokers: %v", cfg.Topic, cfg.Brokers)

	// 先解析选项:WithBalancer 会改写 cfg,必须在构造 writer 之前生效。
	options := resolvePushOptions(opts...)
	if options.balancer != nil {
		cfg.Balancer = *options.balancer
	}
	writer := newKafkaWriter(cfg)
	if cfg.FlushInterval > 0 {
		klog.Warnf("[kq] ProducerConfig.FlushInterval is deprecated and no longer takes effect, "+
			"use BatchLinger instead: topic: %s, flush_interval: %d", cfg.Topic, cfg.FlushInterval)
	}

	klog.Infof("[kq] pusher created for topic: %s, batchSize: %d, batchTimeout: %v",
		cfg.Topic, writer.BatchSize, writer.BatchTimeout)
	return newPusherWithWriter(cfg, writer, options)
}

// resolvePushOptions 把选项叠加到默认值上。
func resolvePushOptions(opts ...PushOption) pushOptions {
	options := defaultPushOptions()
	for _, opt := range opts {
		opt(&options)
	}
	return options
}

// newPusherWithWriter 用调用方提供的 writer 构造 Pusher,不连 broker。
func newPusherWithWriter(cfg ProducerConfig, writer kafkaWriter, options pushOptions) *Pusher {
	p := &Pusher{topic: cfg.Topic, producer: writer}
	if options.async {
		p.executor = newAsyncExecutor(cfg.Topic, writer, options)
	}
	return p
}

// newKafkaWriter 把 ProducerConfig 映射为 kafka.Writer。
// 不使用 kafka.NewWriter:它的默认值(RequiredAcks 等)与这里要的语义不一致,
// 这里逐项显式设置,避免依赖零值。
func newKafkaWriter(cfg ProducerConfig) *kafka.Writer {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Topic:                  cfg.Topic,
		Balancer:               toKafkaBalancer(cfg.Balancer),
		Compression:            kafka.Snappy,
		AllowAutoTopicCreation: cfg.AllowAutoTopicCreation,
		RequiredAcks:           toKafkaRequiredAcks(cfg.RequiredAcks),
		// 显式 false:同步 Push 把写入错误返回给调用方。
		Async: false,
		// 暴露 kafka-go Writer 内部事件:写入失败重试、写退避(backoff)等。详见 logger.go。
		Logger:      kafkaInfoLogger,
		ErrorLogger: kafkaErrorLogger,
	}

	// 无认证时 Transport 保持 nil,Writer 使用 DefaultTransport。
	transport, err := cfg.auth().transport()
	if err != nil {
		panic(err) // 配置错误快速失败,与 MustNewQueue 一致
	}
	// 只有非 nil 才赋值:把 nil *kafka.Transport 塞进接口字段会得到一个非 nil 的接口值,
	// kafka-go 使用时会 panic。
	if transport != nil {
		writer.Transport = transport
	}

	if cfg.ChunkSize > 0 {
		writer.BatchSize = cfg.ChunkSize
	}
	// FlushInterval 已 deprecated,不再映射为 BatchTimeout。
	writer.BatchTimeout = cfg.batchLinger()
	writer.MaxAttempts = cfg.maxAttempts()
	writer.WriteTimeout = cfg.writeTimeout()

	return writer
}

// maxAttempts 返回生效的最大尝试次数,0 取默认值;负值视为 1(只试一次)。
func (c ProducerConfig) maxAttempts() int {
	switch {
	case c.MaxAttempts > 0:
		return c.MaxAttempts
	case c.MaxAttempts < 0:
		return 1
	default:
		return DefaultMaxAttempts
	}
}

// writeTimeout 返回生效的写入超时,非正数取默认值。
func (c ProducerConfig) writeTimeout() time.Duration {
	if c.WriteTimeout <= 0 {
		return DefaultWriteTimeout
	}
	return c.WriteTimeout
}

// toKafkaBalancer 把配置枚举映射为 kafka-go 的 Balancer。
// 零值按 Hash 处理:PushWithKey 承诺"相同 key 进入相同分区",LeastBytes 不读 key,做不到这一点。
func toKafkaBalancer(b Balancer) kafka.Balancer {
	switch b {
	case "", BalancerHash:
		return &kafka.Hash{}
	case BalancerLeastBytes:
		return &kafka.LeastBytes{}
	case BalancerRoundRobin:
		return &kafka.RoundRobin{}
	default:
		panic(fmt.Errorf("kq: unknown Balancer %q (want hash|least_bytes|round_robin)", string(b)))
	}
}

// Close 关闭 Pusher。
// 异步模式下先刷出缓冲中的消息并等待写出完成;同步模式下所有 Push* 已完成,无需刷新。
func (p *Pusher) Close() error {
	klog.Infof("[kq] closing pusher for topic: %s", p.topic)
	if p.executor != nil {
		p.executor.Wait()
	}
	if err := p.producer.Close(); err != nil {
		klog.Errorf("[kq] close pusher failed, topic: %s, error: %v", p.topic, err)
		return err
	}
	klog.Infof("[kq] pusher closed, topic: %s", p.topic)
	return nil
}

// Topic 返回主题名称
func (p *Pusher) Topic() string {
	return p.topic
}

// Push 发送一条不带 key 的消息,分区由 balancer 决定(Hash 对 nil key 回退为轮询)。
// 不保证与其他消息的顺序;需要同 key 分区内有序请用 PushWithKey。
func (p *Pusher) Push(ctx context.Context, value string) error {
	return p.push(ctx, Record{Value: []byte(value)})
}

// PushWithKey 发送带 Key 的消息(相同 key 进入相同分区,保证分区内顺序)
func (p *Pusher) PushWithKey(ctx context.Context, key int64, value string) error {
	return p.push(ctx, Record{Key: []byte(strconv.FormatInt(key, 10)), Value: []byte(value)})
}

// PushWithHeaders 发送带 Key 与 Headers 的消息
func (p *Pusher) PushWithHeaders(ctx context.Context, key, value string, headers map[string]string) error {
	k := []byte(key)
	if len(k) == 0 {
		// 空 key 不伪造时间戳:那会让 Hash 退化成随机分区,且无法按 key 追溯。
		k = nil
	}
	return p.push(ctx, Record{Key: k, Value: []byte(value), Headers: headers})
}

// PushRaw 发送原始 key/value 字节消息
func (p *Pusher) PushRaw(ctx context.Context, key, value []byte) error {
	return p.push(ctx, Record{Key: key, Value: value})
}

// PushBatch 一次调用写出多条消息,同步等待全部完成。
// 部分消息失败时返回 kafka.WriteErrors(按 Record 下标给出每条的错误),
// 调用方据此决定哪些需要重发;上下文被取消时整批视为失败。
func (p *Pusher) PushBatch(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	msgs := make([]kafka.Message, 0, len(records))
	for _, rec := range records {
		msgs = append(msgs, toKafkaMessage(rec.Key, rec.Value, rec.Headers))
	}
	return p.write(ctx, msgs)
}

// push 推送一条消息:异步模式交给后台攒批并立即返回,同步模式直接写出。
func (p *Pusher) push(ctx context.Context, rec Record) error {
	if p.executor != nil {
		p.executor.Add(rec)
		return nil
	}
	return p.write(ctx, []kafka.Message{toKafkaMessage(rec.Key, rec.Value, rec.Headers)})
}

// toKafkaMessage 把 key/value/headers 组装为 kafka.Message。
// headers 来自 map,遍历顺序不确定。
func toKafkaMessage(key, value []byte, headers map[string]string) kafka.Message {
	msg := kafka.Message{Key: key, Value: value}
	for k, v := range headers {
		msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return msg
}

// write 调用底层 writer 并统一记录失败日志。
func (p *Pusher) write(ctx context.Context, msgs []kafka.Message) error {
	if err := p.producer.WriteMessages(ctx, msgs...); err != nil {
		klog.Errorf("[kq] write message failed, topic: %s, count: %d, key: %s, error: %v",
			p.topic, len(msgs), string(msgs[0].Key), err)
		return err
	}

	klog.Infof("[kq] message sent, topic: %s, count: %d, size: %d bytes",
		p.topic, len(msgs), totalSize(msgs))
	return nil
}

// totalSize 返回一批消息 value 的总字节数。
func totalSize(msgs []kafka.Message) int {
	total := 0
	for i := range msgs {
		total += len(msgs[i].Value)
	}
	return total
}
