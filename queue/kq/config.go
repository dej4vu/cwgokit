package kq

import (
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	// OffsetFirst 从最早的消息开始消费
	OffsetFirst = "first"
	// OffsetLast 从最新的消息开始消费
	OffsetLast = "last"
)

const (
	// DefaultBatchLinger 同步 Push 的默认攒批等待。kafka-go 的默认值是 1s,
	// 串行调用时每条都要等满;这里取毫秒级,并发调用时仍能自然合批。
	DefaultBatchLinger = 5 * time.Millisecond
	// maxBatchLinger BatchLinger 的上限,避免误配把同步 Push 拖回秒级。
	maxBatchLinger = 100 * time.Millisecond

	// DefaultMaxAttempts 单次同步写入的最大尝试次数。
	// kafka-go 默认 10 次,配合默认 10s 的 WriteTimeout 最坏可阻塞约 100s。
	DefaultMaxAttempts = 3
	// DefaultWriteTimeout 单次写入尝试的超时。
	DefaultWriteTimeout = 5 * time.Second

	// DefaultShutdownTimeout Stop 等待在途消息处理完的上限。
	// 必须小于容器的 stop grace period,否则进程会被 SIGKILL 硬杀。
	DefaultShutdownTimeout = 8 * time.Second

	// DefaultRetryMaxBackoff 单次重试等待的上限。
	DefaultRetryMaxBackoff = 30 * time.Second
	// DefaultRetryMultiplier 重试退避的指数倍数。
	DefaultRetryMultiplier = 2.0
	// DefaultRetryJitter 重试退避的抖动比例。
	DefaultRetryJitter = 0.2

	// commitTimeout 单次 offset 提交的超时。提交用独立 ctx,不受停机取消影响。
	commitTimeout = 5 * time.Second
)

// Balancer 生产者的分区选择策略。
type Balancer string

const (
	// BalancerHash 按 key 哈希选分区,相同 key 进入相同分区(默认)。零值 "" 按此处理。
	BalancerHash Balancer = "hash"
	// BalancerLeastBytes 选累计字节最少的分区,不读 key,不保证同 key 有序。
	BalancerLeastBytes Balancer = "least_bytes"
	// BalancerRoundRobin 轮询选分区,不读 key。
	BalancerRoundRobin Balancer = "round_robin"
)

// RequiredAcks 生产者等待 broker 确认的级别,映射 kafka-go 的 RequiredAcks。
type RequiredAcks string

const (
	// AcksAll 等待全部 ISR 副本确认(默认)。零值 "" 按此处理。
	AcksAll RequiredAcks = "all"
	// AcksOne 只等待 leader 确认。
	AcksOne RequiredAcks = "one"
	// AcksNone 不等待确认(协议层 fire-and-forget)。broker 在响应里返回的错误对调用方不可见。
	AcksNone RequiredAcks = "none"
)

// ConsumerConfig Kafka 消费者配置
type ConsumerConfig struct {
	// Brokers Kafka 集群地址
	Brokers []string
	// Group 消费者组
	Group string
	// Topic 主题
	Topic string
	// Topics 消费组模式下订阅的多个主题；非空时优先于 Topic
	Topics []string
	// Name 消费者名称,用于标识(不传给 kafka-go,仅作日志标识)
	Name string

	// Offset 消费起始位置: first | last(仅对无已提交 offset 的新分区生效)
	Offset string
	// CaFile CA 证书文件路径
	CaFile string
	// Username SASL 用户名
	Username string
	// Password SASL 密码
	Password string
	// SkipTLSVerify 跳过 broker 证书校验,仅用于开发/自签环境;需要同时配置 CaFile。
	// 默认校验证书。
	SkipTLSVerify bool

	// MinBytes 每次拉取最小字节数,默认 10KB
	MinBytes int
	// MaxBytes 每次拉取最大字节数,默认 10MB
	MaxBytes int
	// MaxWait 最大等待时间(秒),默认 1。低流量 topic 下消息最迟等 MaxWait 才返回,
	// 需要更高吞吐可调大。
	MaxWait int
	// QueueCapacity Reader 内部预取队列容量,默认 100(rebalance 时按 generation 版本丢弃旧消息,不驱动重复时长)
	QueueCapacity int

	// SessionTimeout 无心跳多久后协调器认定消费者死亡并触发 rebalance(0 用 kafka-go 默认 30s)
	SessionTimeout time.Duration
	// HeartbeatInterval 心跳频率(0 用 kafka-go 默认 3s)
	HeartbeatInterval time.Duration
	// RebalanceTimeout rebalance 时协调器等待成员加入的时间(0 用 kafka-go 默认 30s)
	RebalanceTimeout time.Duration

	// DlqTopic 死信队列主题。非空时启用 DLQ:handler 重试耗尽后,原消息
	// (含元数据与错误信息)转投该 topic,再提交 offset;为空保持旧行为
	// (errorHandler 记录后提交跳过)。
	DlqTopic string
	// MaxRetries handler 失败后的进程内重试次数(0 表示不重试,失败直接走
	// errorHandler / DLQ)。
	MaxRetries int
	// RetryBackoff 重试的初始间隔,之后按 RetryMultiplier 指数增长,默认 500ms。
	RetryBackoff time.Duration
	// RetryMaxBackoff 单次重试等待的上限,默认 30s。
	RetryMaxBackoff time.Duration
	// RetryMultiplier 退避倍数,默认 2;小于 1 按 1 处理。
	RetryMultiplier float64
	// RetryJitter 抖动比例:每次等待在 [d, d*(1+RetryJitter)) 内随机,默认 0.2。
	// 显式传负数关闭抖动。
	RetryJitter float64

	// Processors 并发处理消息的 worker 数。
	// 0(默认)= inline:取到一条、处理完、提交后,再取下一条。分区内严格有序,停机不丢在途消息。
	// >0 = Processors 个 worker 并发处理,按取出顺序提交。单分区 topic 下 fetch 本身是串行的,
	// 开启几乎无吞吐收益,却会引入乱序与停机复杂度;仅在多分区且 handler 慢时开启。
	Processors int
	// ShutdownTimeout Stop 等待在途消息处理完的上限,默认 8s。
	// 超时后 Stop 直接关闭 reader,未处理完的消息不提交,下次启动重新消费。
	ShutdownTimeout time.Duration
}

// ProducerConfig Kafka 生产者配置
type ProducerConfig struct {
	// Brokers Kafka 集群地址
	Brokers []string
	// Topic 主题
	Topic string

	// AllowAutoTopicCreation 允许自动创建主题
	AllowAutoTopicCreation bool
	// ChunkSize 攒批消息数,超过即触发批量写出(映射 kafka.Writer.BatchSize,0 用库默认)
	ChunkSize int
	// FlushInterval 攒批等待时间(秒)。
	//
	// Deprecated: 映射到 kafka-go 的 BatchTimeout 后,串行的同步 Push 每条都要等满该时长。
	// 字段仍被解析以保持配置兼容,但不再生效;攒批等待请用 BatchLinger。
	FlushInterval int
	// BatchLinger 攒批最长等待,默认 5ms,上限 100ms。
	BatchLinger time.Duration
	// MaxAttempts 单次同步写入的最大尝试次数,默认 3(kafka-go 默认 10)。
	// 最坏阻塞时间约为 MaxAttempts × WriteTimeout,请求路径上的同步 Push 依赖这个上界。
	MaxAttempts int
	// WriteTimeout 单次写入尝试的超时,默认 5s(kafka-go 默认 10s)。
	WriteTimeout time.Duration
	// Balancer 分区选择策略: hash(默认) | least_bytes | round_robin
	Balancer Balancer
	// RequiredAcks 等待 broker 确认的级别: all(默认) | one | none
	RequiredAcks RequiredAcks

	// SASLUsername / SASLPassword SASL/PLAIN 凭证,两者都非空才启用(与消费端语义一致)。
	SASLUsername string
	SASLPassword string
	// TLSCAFile CA 证书文件路径。非空时启用 TLS 并校验 broker 证书。
	TLSCAFile string
	// SkipTLSVerify 跳过 broker 证书校验,仅用于开发/自签环境;需要同时配置 TLSCAFile。
	SkipTLSVerify bool
}

// auth 把 ProducerConfig 的认证字段映射为共用的 authConfig。
func (c ProducerConfig) auth() authConfig {
	return authConfig{
		Username: c.SASLUsername, Password: c.SASLPassword,
		CaFile: c.TLSCAFile, SkipTLSVerify: c.SkipTLSVerify,
		label: c.Topic,
	}
}

// auth 把 ConsumerConfig 的认证字段映射为共用的 authConfig。
func (c ConsumerConfig) auth() authConfig {
	return authConfig{
		Username: c.Username, Password: c.Password,
		CaFile: c.CaFile, SkipTLSVerify: c.SkipTLSVerify,
		label: topicLabel(c),
	}
}

// batchLinger 返回生效的攒批等待:显式配置优先,否则取默认值,并限制在上限内。
func (c ProducerConfig) batchLinger() time.Duration {
	if c.BatchLinger <= 0 {
		return DefaultBatchLinger
	}
	if c.BatchLinger > maxBatchLinger {
		return maxBatchLinger
	}
	return c.BatchLinger
}

// toKafkaRequiredAcks 把配置枚举映射为 kafka-go 的 RequiredAcks。
// 零值按 AcksAll 处理:直接构造 kafka.Writer{} 时零值是 RequireNone(fire-and-forget),
// 不能依赖它。未知值属于配置错误,直接 panic 快速失败。
func toKafkaRequiredAcks(acks RequiredAcks) kafka.RequiredAcks {
	switch acks {
	case "", AcksAll:
		return kafka.RequireAll
	case AcksOne:
		return kafka.RequireOne
	case AcksNone:
		return kafka.RequireNone
	default:
		panic(fmt.Errorf("kq: unknown RequiredAcks %q (want all|one|none)", string(acks)))
	}
}

// ensureConfig 设置消费者默认配置
func ensureConfig(cfg *ConsumerConfig) {
	if cfg.MinBytes < 1 {
		cfg.MinBytes = 10240 // 10KB
	}
	if cfg.MaxBytes < 1 {
		cfg.MaxBytes = 10485760 // 10MB
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 1
	}
	if cfg.QueueCapacity < 1 {
		cfg.QueueCapacity = 100
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 500 * time.Millisecond
	}
	if cfg.RetryMaxBackoff <= 0 {
		cfg.RetryMaxBackoff = DefaultRetryMaxBackoff
	}
	if cfg.RetryMultiplier == 0 {
		cfg.RetryMultiplier = DefaultRetryMultiplier
	}
	if cfg.RetryJitter == 0 {
		cfg.RetryJitter = DefaultRetryJitter
	}
	if cfg.RetryJitter < 0 {
		cfg.RetryJitter = 0
	}
	if cfg.Processors < 0 {
		cfg.Processors = 0
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
}

// validateConsumerConfig 校验无法安全回退的配置。Offset 为空时沿用 kafka-go
// 的 last 语义;其他非法值必须启动失败,不能静默按 last 消费。
func validateConsumerConfig(cfg ConsumerConfig) error {
	switch cfg.Offset {
	case "", OffsetFirst, OffsetLast:
		return nil
	default:
		return fmt.Errorf("invalid consumer offset %q, want empty, %q or %q", cfg.Offset, OffsetFirst, OffsetLast)
	}
}

// toReaderConfig 把 kq ConsumerConfig 映射为 group 模式 kafka.ReaderConfig。
// dialer 为 SASL/TLS 拨号器,无认证时为 nil(使用默认拨号器)。
func toReaderConfig(cfg ConsumerConfig, dialer *kafka.Dialer) kafka.ReaderConfig {
	startOffset := int64(kafka.LastOffset)
	if cfg.Offset == OffsetFirst {
		startOffset = kafka.FirstOffset
	}
	rc := kafka.ReaderConfig{
		Brokers:           cfg.Brokers,
		GroupID:           cfg.Group,
		StartOffset:       startOffset,
		MinBytes:          cfg.MinBytes,
		MaxBytes:          cfg.MaxBytes,
		MaxWait:           time.Duration(cfg.MaxWait) * time.Second,
		QueueCapacity:     cfg.QueueCapacity,
		SessionTimeout:    cfg.SessionTimeout,
		HeartbeatInterval: cfg.HeartbeatInterval,
		RebalanceTimeout:  cfg.RebalanceTimeout,
		// 暴露 kafka-go 内部底层事件:分区订阅(rebalance)、offset seek、
		// broker 读取失败(网络重连)、消费组协调错误等。详见 logger.go。
		Logger:      kafkaInfoLogger,
		ErrorLogger: kafkaErrorLogger,
	}
	if dialer != nil {
		rc.Dialer = dialer
	}
	if len(cfg.Topics) > 0 {
		rc.GroupTopics = cfg.Topics
	} else {
		rc.Topic = cfg.Topic
	}
	return rc
}
