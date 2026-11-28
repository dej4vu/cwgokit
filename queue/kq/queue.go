package kq

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/handler"
	"github.com/dej4vu/cwgokit/queue/kq/internal"
	"github.com/dej4vu/cwgokit/queue/kq/message"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/segmentio/kafka-go"
	_ "github.com/segmentio/kafka-go/gzip"
	_ "github.com/segmentio/kafka-go/lz4"
	_ "github.com/segmentio/kafka-go/snappy"
)

// kafkaReader 是 Queue 依赖的读取能力。用接口隔离 kafka-go,
// 使消费循环可以在不连 broker 的情况下测试。
type kafkaReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// dlqPublisher 是 Queue 依赖的死信转投能力,dlqWriter 实现了它。
type dlqPublisher interface {
	Publish(ctx context.Context, env *DlqMessage) error
	Close() error
}

// Queue Kafka 消费者队列(group 模式 Reader + inline 处理,无应用层 channel,rebalance 安全)
//
// 消费失败语义(参考 franz-go 官方 DLQ 模式):
//   - handler 失败后进程内按指数退避重试 MaxRetries 次;panic 视同失败;
//   - 重试耗尽:启用 DlqTopic 时,原消息(含元数据与错误信息)转投 DLQ 后提交
//     offset,交由 DLQ 消费者事后审查重放;未启用时 errorHandler 记录后提交跳过。
//   - DLQ 转投最终失败时,消息按兜底语义跳过(at-most-once)并经 errorHandler
//     上抛错误。
//   - 停机时在途消息处理失败:不转投 DLQ、不提交,留给下次启动重新消费。
//     此时的失败很可能只是 ctx 被取消,不能据此判定消息有问题。
type Queue struct {
	cfg            ConsumerConfig
	reader         kafkaReader
	handler        handler.Handler
	errorHandler   handler.ErrorHandler
	failureHandler FailureHandler
	dlq            dlqPublisher // DlqTopic 为空时为 nil

	// fetchCtx 只用于 FetchMessage;Stop 时先取消它,停止拉取新消息。
	fetchCtx    context.Context
	fetchCancel context.CancelFunc
	// handleCtx 传给 handler;Stop 时取消,用于中断重试间的退避等待。
	handleCtx    context.Context
	handleCancel context.CancelFunc

	started  chan struct{}
	done     chan struct{} // Start 返回时关闭
	stopOnce sync.Once

	// committed 记录每个 (topic, partition) 最后成功提交的 offset,仅用于停机日志。
	committed sync.Map
}

type commitOffsetKey struct {
	topic     string
	partition int
}

// NewQueue 创建消费者队列
func NewQueue(cfg ConsumerConfig, h handler.Handler, opts ...QueueOption) (*Queue, error) {
	ensureConfig(&cfg)
	if err := validateConsumerConfig(cfg); err != nil {
		return nil, err
	}

	var options queueOptions
	for _, opt := range opts {
		opt(&options)
	}
	if options.errorHandler == nil {
		options.errorHandler = defaultErrorHandler(cfg, options.errorValueRedactor)
	}

	dialer, err := buildDialer(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to build dialer: %w", err)
	}

	reader := kafka.NewReader(toReaderConfig(cfg, dialer))

	var dlq dlqPublisher
	if cfg.DlqTopic != "" {
		dlq = newDlqWriter(cfg)
	}
	if options.dlqPublisher != nil {
		dlq = options.dlqPublisher
	}

	klog.Infof("[kq] queue created, topic: %s, group: %s, dlq: %s, maxRetries: %d",
		topicLabel(cfg), cfg.Group, cfg.DlqTopic, cfg.MaxRetries)

	return newQueue(cfg, h, reader, dlq, options.errorHandler, options.failureHandler), nil
}

// MustNewQueue 创建消费者队列,失败则 panic
func MustNewQueue(cfg ConsumerConfig, h handler.Handler, opts ...QueueOption) *Queue {
	q, err := NewQueue(cfg, h, opts...)
	if err != nil {
		klog.Fatalf("[kq] create queue failed: %v", err)
	}
	return q
}

// newQueueWithReader 用调用方提供的 reader 构造 Queue,不连 broker。仅用于测试。
func newQueueWithReader(cfg ConsumerConfig, h handler.Handler, reader kafkaReader, opts ...QueueOption) (*Queue, error) {
	ensureConfig(&cfg)
	if err := validateConsumerConfig(cfg); err != nil {
		return nil, err
	}

	var options queueOptions
	for _, opt := range opts {
		opt(&options)
	}
	if options.errorHandler == nil {
		options.errorHandler = func(context.Context, message.Message, error) {}
	}
	return newQueue(cfg, h, reader, options.dlqPublisher, options.errorHandler, options.failureHandler), nil
}

func newQueue(
	cfg ConsumerConfig, h handler.Handler, reader kafkaReader, dlq dlqPublisher,
	errorHandler handler.ErrorHandler, failureHandler FailureHandler,
) *Queue {
	fetchCtx, fetchCancel := context.WithCancel(context.Background())
	handleCtx, handleCancel := context.WithCancel(context.Background())
	return &Queue{
		cfg:            cfg,
		reader:         reader,
		handler:        h,
		errorHandler:   errorHandler,
		failureHandler: failureHandler,
		dlq:            dlq,
		fetchCtx:       fetchCtx,
		fetchCancel:    fetchCancel,
		handleCtx:      handleCtx,
		handleCancel:   handleCancel,
		started:        make(chan struct{}),
		done:           make(chan struct{}),
	}
}

// Start 启动消费(阻塞,直到 Stop)。调用方应 `go queue.Start()`。
// inline fetch → handle → CommitMessages,无应用层 channel;
// rebalance 由 kafka-go Reader 内部处理(自动 re-subscribe、版本丢弃旧消息),对调用方透明。
//
// 只能调用一次。Start 返回前会处理完在途消息。
func (q *Queue) Start() {
	select {
	case <-q.started:
		return // 已经启动过
	default:
		close(q.started)
	}
	defer close(q.done)
	defer internal.Recover()

	klog.Infof("[kq] queue starting, topic: %s, group: %s", topicLabel(q.cfg), q.cfg.Group)
	if q.cfg.Processors > 0 {
		q.startConcurrent()
		return
	}
	q.fetch(q.consumeOne)
}

// fetch 拉取消息并逐条交给 into,阻塞到 Stop。fetch 失败按指数退避重试。
func (q *Queue) fetch(into func(*kafka.Message)) {
	backoff := newFetchBackoff()

	for {
		msg, err := q.reader.FetchMessage(q.fetchCtx)
		if err != nil {
			if q.fetchCtx.Err() != nil {
				klog.Infof("[kq] queue stopped, topic: %s, group: %s", topicLabel(q.cfg), q.cfg.Group)
				return
			}
			// broker 不可达等持续失败:指数退避,避免紧循环刷日志。
			delay := backoff.next()
			klog.Errorf("[kq] fetch message failed, topic: %s, retry in %v, error: %v",
				topicLabel(q.cfg), delay, err)
			backoff.wait(q.fetchCtx, delay)
			continue
		}
		backoff.reset()
		into(&msg)
	}
}

// concurrentResult 是并发处理一条消息的结果,供提交循环按序消费。
type concurrentResult struct {
	msg      *kafka.Message
	attempts int
	err      error
	elapsed  time.Duration
}

// startConcurrent 并发处理模式(Processors > 0):
//
//	fetch ──Push──▶ StableRunner(Processors 个 worker 并发处理) ──Get──▶ 按取出顺序提交
//
// StableRunner 保证结果按 push 顺序被取出,因此 offset 提交不会越过未完成的消息。
// 在途消息数受 StableRunner 缓冲区大小限制,fetch 会在缓冲区满时自然背压。
func (q *Queue) startConcurrent() {
	klog.Infof("[kq] queue starting with %d processors, topic: %s, group: %s",
		q.cfg.Processors, topicLabel(q.cfg), q.cfg.Group)

	runner := internal.NewStableRunner(q.processConcurrent,
		internal.WithStableRunnerConcurrency(q.cfg.Processors),
		internal.WithStableRunnerBufferSize(q.cfg.Processors*4),
	)

	var commitDone sync.WaitGroup
	commitDone.Add(1)
	go func() {
		defer commitDone.Done()
		defer internal.Recover()
		q.commitLoop(runner)
	}()

	q.fetch(func(msg *kafka.Message) {
		if err := runner.Push(msg); err != nil {
			// 只在 runner 已关闭(停机)时发生:这条消息不处理、不提交,下次启动重新消费。
			klog.Warnf("[kq] message dropped on shutdown, topic: %s, partition: %d, offset: %d",
				msg.Topic, msg.Partition, msg.Offset)
		}
	})

	// 等已 push 的消息全部处理完并被提交循环取走,再等提交循环把最后几条提交完。
	runner.Wait()
	commitDone.Wait()
}

// processConcurrent 是 StableRunner 的处理函数:在 worker 中执行重试。
func (q *Queue) processConcurrent(msg *kafka.Message) *concurrentResult {
	start := time.Now()
	attempts, err := q.handleWithRetry(q.handleCtx, msg)
	return &concurrentResult{msg: msg, attempts: attempts, err: err, elapsed: time.Since(start)}
}

// commitLoop 按取出顺序处理结果并提交 offset。只能在单个 goroutine 中调用。
func (q *Queue) commitLoop(runner *internal.StableRunner[*kafka.Message, *concurrentResult]) {
	// halted:遇到停机中的失败后置位。之后的结果只取不提交,把 runner 排空,
	// 让 Wait 能返回;这些消息全部留给下次启动。
	halted := false
	for {
		res, err := runner.Get()
		if err != nil {
			return // runner 已关闭且结果已全部取走
		}
		if halted {
			continue
		}
		if res.err != nil {
			if q.stopping() {
				// 停机中的失败不转投 DLQ,也不提交;它之后的消息同样不提交,
				// 否则会越过它、把它丢掉。全部留给下次启动重新消费。
				klog.Warnf("[kq] concurrent commit halted on shutdown, topic: %s, partition: %d, offset: %d, error: %v",
					res.msg.Topic, res.msg.Partition, res.msg.Offset, res.err)
				halted = true
				continue
			}
			q.handleFailure(q.handleCtx, res.msg, res.attempts, res.err)
		}
		q.commit(res.msg, res.elapsed)
	}
}

// consumeOne 处理并提交一条消息。
func (q *Queue) consumeOne(msg *kafka.Message) {
	start := time.Now()
	attempts, err := q.handleWithRetry(q.handleCtx, msg)
	if err != nil {
		if q.stopping() {
			// 停机中:失败很可能只是 ctx 被取消。不转投 DLQ、不提交,留给下次启动。
			klog.Warnf("[kq] in-flight message not committed on shutdown, topic: %s, partition: %d, offset: %d, error: %v",
				msg.Topic, msg.Partition, msg.Offset, err)
			return
		}
		q.handleFailure(q.handleCtx, msg, attempts, err)
	}
	elapsed := time.Since(start)
	q.commit(msg, elapsed)
}

// commit 提交 offset。使用独立 ctx:停机时 handleCtx 已取消,但已处理完的消息仍应提交。
func (q *Queue) commit(msg *kafka.Message, elapsed time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
	defer cancel()

	if err := q.reader.CommitMessages(ctx, *msg); err != nil {
		klog.Errorf("[kq] commit failed, topic: %s, partition: %d, offset: %d, duration: %v, error: %v",
			msg.Topic, msg.Partition, msg.Offset, elapsed, err)
		return
	}
	q.trackCommitted(msg)
	klog.Debugf("[kq] message committed, topic: %s, partition: %d, offset: %d, duration: %v",
		msg.Topic, msg.Partition, msg.Offset, elapsed)
}

// trackCommitted 记录分区最后提交的 offset。CompareAndSwap 防止乱序完成时回退。
func (q *Queue) trackCommitted(msg *kafka.Message) {
	key := commitOffsetKey{topic: msg.Topic, partition: msg.Partition}
	for {
		current, ok := q.committed.Load(key)
		if !ok {
			actual, loaded := q.committed.LoadOrStore(key, msg.Offset)
			if !loaded {
				return
			}
			current = actual
		}
		if current.(int64) >= msg.Offset {
			return
		}
		if q.committed.CompareAndSwap(key, current, msg.Offset) {
			return
		}
	}
}

// lastCommitted 返回当前记录的最后提交位点快照。
func (q *Queue) lastCommitted() map[commitOffsetKey]int64 {
	offsets := make(map[commitOffsetKey]int64)
	q.committed.Range(func(key, value any) bool {
		offsets[key.(commitOffsetKey)] = value.(int64)
		return true
	})
	return offsets
}

// formatCommitted 把最后提交位点格式化为稳定顺序的日志字段。
func formatCommitted(offsets map[commitOffsetKey]int64) string {
	if len(offsets) == 0 {
		return "none"
	}
	keys := make([]commitOffsetKey, 0, len(offsets))
	for key := range offsets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].topic != keys[j].topic {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].partition < keys[j].partition
	})
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s/%d=%d", key.topic, key.partition, offsets[key]))
	}
	return strings.Join(parts, ",")
}

// stopping 报告 Queue 是否正在停机。
func (q *Queue) stopping() bool {
	return q.handleCtx.Err() != nil
}

func topicLabel(cfg ConsumerConfig) string {
	if cfg.Name != "" {
		return cfg.Name
	}
	if len(cfg.Topics) == 0 {
		return cfg.Topic
	}
	return strings.Join(cfg.Topics, ",")
}

// handleWithRetry 执行 handler,失败后按指数退避重试 MaxRetries 次。
// 返回实际尝试次数(含首次)与耗尽后的最后一次错误;退避等待期间 Stop 可中断。
// 被 Permanent 标记的错误不重试,直接返回。
func (q *Queue) handleWithRetry(ctx context.Context, msg *kafka.Message) (int, error) {
	bo := newBackoff(q.cfg.RetryBackoff, q.cfg.RetryMaxBackoff, q.cfg.RetryMultiplier, q.cfg.RetryJitter)
	var err error
	for attempt := 1; ; attempt++ {
		err = q.safeHandle(ctx, msg)
		if err == nil {
			return attempt, nil
		}
		if attempt > q.cfg.MaxRetries || IsPermanent(err) {
			return attempt, err
		}
		delay := bo.next()
		if !sleepCtx(ctx, delay) {
			return attempt, err // Stop 中断,按最后一次错误走失败分支
		}
		klog.Warnf("[kq] retrying message, topic: %s, partition: %d, offset: %d, attempt: %d/%d, delay: %v, last error: %v",
			msg.Topic, msg.Partition, msg.Offset, attempt, q.cfg.MaxRetries, delay, err)
	}
}

// safeHandle 执行 handler,并把 panic 转成 error。
// 一条毒消息的 panic 不能终止整个消费循环,它应该走正常的重试 → DLQ 路径。
func (q *Queue) safeHandle(ctx context.Context, msg *kafka.Message) (err error) {
	defer internal.RecoverError(internal.ErrHandlerPanic, &err)
	return q.handler.Handle(ctx, message.NewMessage(msg))
}

// handleFailure 重试耗尽后的失败分支:优先转投 DLQ,未启用则仅记录。
// 两种路径最终都会提交 offset(失败消息不阻塞分区)。
// FailureHandler 在三种出口都只调用一次,用 FailureInfo 区分消息去向。
func (q *Queue) handleFailure(ctx context.Context, msg *kafka.Message, attempts int, err error) {
	// errorHandler 自身 panic 不能杀循环。
	defer internal.Recover()

	info := FailureInfo{Err: err, Attempts: attempts}
	if q.dlq == nil {
		q.reportFailure(ctx, msg, info, err)
		return
	}

	env := newDlqMessage(msg, attempts-1, err, q.cfg.Group)
	if pubErr := q.dlq.Publish(ctx, env); pubErr != nil {
		// DLQ 兜底:转投失败的消息只能跳过,上抛包装错误保证错误可见
		info.DlqErr = pubErr
		q.reportFailure(ctx, msg, info, fmt.Errorf("%w: %v: %v", errDlqPublishFailed, err, pubErr))
		return
	}
	info.DeadLettered = true
	klog.Warnf("[kq] message dead-lettered, topic: %s, partition: %d, offset: %d, dlq: %s, retries: %d, error: %v",
		msg.Topic, msg.Partition, msg.Offset, q.cfg.DlqTopic, env.Retries, err)
	// DLQ 已持久化失败消息,errorHandler 仍照常记录(如 ErrorStore 旁路审计)
	q.reportFailure(ctx, msg, info, err)
}

// reportFailure 先通知 FailureHandler 再调 ErrorHandler。两个回调各自 recover,
// 保证一个回调 panic 不会吞掉另一个。
func (q *Queue) reportFailure(ctx context.Context, msg *kafka.Message, info FailureInfo, err error) {
	if q.failureHandler != nil {
		func() {
			defer internal.Recover()
			q.failureHandler(ctx, message.NewMessage(msg), info)
		}()
	}
	func() {
		defer internal.Recover()
		q.errorHandler(ctx, message.NewMessage(msg), err)
	}()
}

// sleepCtx 等待 d;ctx 结束时返回 false
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Stop 停止队列。可重复调用,只有第一次生效;返回时在途消息已处理完
// (或已超过 ShutdownTimeout),reader 与 DLQ writer 已关闭。
func (q *Queue) Stop() {
	q.stopOnce.Do(q.stop)
}

func (q *Queue) stop() {
	label := topicLabel(q.cfg)
	klog.Infof("[kq] stopping queue, topic: %s, group: %s", label, q.cfg.Group)

	// 1. 先停拉取,再中断在途 handler 的退避等待。
	q.fetchCancel()
	q.handleCancel()

	// 2. 等在途消息处理完。Start 从未被调用时跳过。
	select {
	case <-q.started:
		select {
		case <-q.done:
		case <-time.After(q.cfg.ShutdownTimeout):
			klog.Errorf("[kq] shutdown timeout (%v) with messages still in flight; uncommitted messages will be consumed again after restart, topic: %s",
				q.cfg.ShutdownTimeout, label)
		}
	default:
	}

	// 3. 释放资源。reader.Close 会让仍在 FetchMessage 上的 goroutine 返回。
	if err := q.reader.Close(); err != nil {
		klog.Errorf("[kq] close reader failed, topic: %s, error: %v", label, err)
	}
	if q.dlq != nil {
		if err := q.dlq.Close(); err != nil {
			klog.Errorf("[kq] close dlq writer failed, topic: %s, dlq: %s, error: %v",
				label, q.cfg.DlqTopic, err)
		}
	}
	klog.Infof("[kq] queue stopped, topic: %s, group: %s, last_committed: %s",
		label, q.cfg.Group, formatCommitted(q.lastCommitted()))
}

// buildDialer 根据 SASL/TLS 配置构造拨号器;无认证返回 nil。
// 默认校验 broker 证书,只有显式 SkipTLSVerify 才跳过。
func buildDialer(cfg ConsumerConfig) (*kafka.Dialer, error) {
	dialer, err := cfg.auth().dialer()
	if err != nil {
		return nil, err
	}
	return dialer, nil
}

// QueueOption 队列选项
type QueueOption func(*queueOptions)

type queueOptions struct {
	errorHandler       handler.ErrorHandler
	failureHandler     FailureHandler
	errorValueRedactor func(topic string, value []byte) string
	dlqPublisher       dlqPublisher
}

// WithErrorHandler 设置错误处理器
func WithErrorHandler(h handler.ErrorHandler) QueueOption {
	return func(o *queueOptions) {
		o.errorHandler = h
	}
}

// WithErrorValueRedactor 设置错误日志的脱敏钩子。设置后,日志里的消息正文一律
// 用钩子的返回值替代;返回空串表示不打印正文。钩子只影响日志,不改变消息本身,
// 也不影响 DLQ 信封(信封保留原文才能重放)。
//
// 不设置时:消息已进 DLQ 只打元数据;消息即将丢失(未启用 DLQ 或转投失败)
// 才打印正文——那是它唯一剩下的副本。
func WithErrorValueRedactor(redact func(topic string, value []byte) string) QueueOption {
	return func(o *queueOptions) {
		o.errorValueRedactor = redact
	}
}

// FailureInfo 描述一次“重试耗尽”的失败。
type FailureInfo struct {
	// Err 最后一次 handler 错误
	Err error
	// Attempts 实际尝试次数(含首次)
	Attempts int
	// DeadLettered true 表示消息已写入 DLQ;false 表示消息即将被跳过(丢失)
	DeadLettered bool
	// DlqErr DLQ 转投错误,仅在启用 DLQ 但转投失败时非空
	DlqErr error
}

// FailureHandler 在消息重试耗尽时调用一次。三种出口(未启用 DLQ / 转投失败 /
// 转投成功)都会调用,用 FailureInfo 区分消息去向。
type FailureHandler func(ctx context.Context, msg message.Message, info FailureInfo)

// WithFailureHandler 设置失败回调。与 WithErrorHandler 可同时使用:
// FailureHandler 先调用,ErrorHandler 随后调用(保持既有日志行为)。
func WithFailureHandler(h FailureHandler) QueueOption {
	return func(o *queueOptions) {
		o.failureHandler = h
	}
}

// WithDlqPublisher 替换默认的 DLQ 转投实现(主要供测试注入)。
func WithDlqPublisher(p dlqPublisher) QueueOption {
	return func(o *queueOptions) {
		o.dlqPublisher = p
	}
}

// errorLogView 决定一条失败消息的日志内容。
type errorLogView struct {
	// lost 消息即将被跳过(未启用 DLQ 或 DLQ 转投失败)
	lost bool
	// payload 仅 lost 时有值;空串表示不打印正文
	payload string
}

// buildErrorLogView 按消息去向决定是否在日志里保留正文。
// 已进 DLQ 的消息只打元数据;即将丢失的消息必须保留正文,否则无从找回。
func buildErrorLogView(
	cfg ConsumerConfig, msg message.Message, err error, redact func(topic string, value []byte) string,
) errorLogView {
	if cfg.DlqTopic != "" && !errors.Is(err, errDlqPublishFailed) {
		return errorLogView{}
	}
	payload := string(msg.Value())
	if redact != nil {
		payload = redact(msg.Topic, msg.Value())
	}
	return errorLogView{lost: true, payload: payload}
}

// defaultErrorHandler 是未设置 WithErrorHandler 时的错误日志。
// 不再无条件打印消息正文:对话原文等 PII 只在消息即将丢失时才落日志。
func defaultErrorHandler(cfg ConsumerConfig, redact func(topic string, value []byte) string) handler.ErrorHandler {
	return func(_ context.Context, msg message.Message, err error) {
		view := buildErrorLogView(cfg, msg, err, redact)
		if view.lost {
			klog.Errorf("[kq] consume error, message lost, topic: %s, group: %s, partition: %d, offset: %d, error: %v, value: %s",
				msg.Topic, cfg.Group, msg.Partition, msg.Offset, err, view.payload)
			return
		}
		klog.Errorf("[kq] consume error, topic: %s, group: %s, partition: %d, offset: %d, error: %v, value_bytes: %d",
			msg.Topic, cfg.Group, msg.Partition, msg.Offset, err, len(msg.Value()))
	}
}
