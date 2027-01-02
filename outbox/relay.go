package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dej4vu/cwgokit/logx"
)

const (
	defaultRelayPollInterval = 30 * time.Second
	defaultRelayLease        = 30 * time.Second
	defaultRelayPublishTTL   = 5 * time.Second
	defaultRelayWriteBackTTL = 2 * time.Second
	defaultRelayBatchSize    = 50
	defaultRelayMaxAttempts  = int32(5)
)

// PublishFunc 定义一条已认领事件的投递逻辑。
//
// 返回 nil 表示发布器已经确认消息写入；超时、断连等结果不确定的错误不得用
// Permanent 包装。函数返回后 Event 可能继续用于写回与回调，不允许修改。
type PublishFunc func(ctx context.Context, event *Event) error

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return e.err.Error()
}

func (e *permanentError) Unwrap() error {
	return e.err
}

// Permanent 将确定性且不可重试的错误标记为永久错误。
//
// 确定性配置或数据错误可以使用；超时、断连、写入结果不确定的网络错误不能使用。
// err 为 nil 时返回 nil。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent 判断 err 或其包装链中是否包含 Permanent 标记。
func IsPermanent(err error) bool {
	var target *permanentError
	return errors.As(err, &target)
}

// RelayHooks 提供投递与写回各阶段的轻量回调，所有字段均可选。
//
// 回调在投递循环内串行执行，必须非阻塞，不能执行慢网络请求或长时间持锁。
type RelayHooks struct {
	// OnPublishSuccess 在发布器返回 nil 后触发，此时业务状态尚未写回。
	OnPublishSuccess func(ctx context.Context, event *Event)
	// OnPublishError 在发布器返回错误后触发，不代表失败已经成功写回。
	OnPublishError func(ctx context.Context, event *Event, err error)
	// OnWriteBackError 在 MarkSent 或 MarkFailed 返回非租约错误后触发。
	OnWriteBackError func(ctx context.Context, event *Event, err error)
	// OnLeaseLost 在写回返回 ErrLeaseLost 时触发。
	OnLeaseLost func(ctx context.Context, event *Event)
	// OnDead 仅在 MarkFailed 成功写入 Dead 状态后触发。
	OnDead func(ctx context.Context, event *Event, err error)
}

// RelayOption 配置 Relay。
type RelayOption func(*Relay)

// WithWake 设置业务事务提交后使用的唤醒信号；w 为 nil 时退化为纯轮询。
func WithWake(w *Waker) RelayOption {
	return func(r *Relay) {
		if w == nil {
			r.wake = nil
			return
		}
		r.wake = w.C()
	}
}

// WithPollInterval 设置兜底轮询间隔；非正值保持默认的 30s。
func WithPollInterval(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// WithLease 设置事件认领租约时长；非正值保持默认的 30s。
func WithLease(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.lease = d
		}
	}
}

// WithPublishTimeout 设置单条事件发布超时；非正值保持默认的 5s。
func WithPublishTimeout(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.publishTimeout = d
		}
	}
}

// WithWriteBackTimeout 设置单条事件状态写回及回调超时；非正值保持默认的 2s。
func WithWriteBackTimeout(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.writeBackTimeout = d
		}
	}
}

// WithBatchSize 设置单次 RunOnce 最多处理的条数；非正值保持默认的 50。
func WithBatchSize(n int) RelayOption {
	return func(r *Relay) {
		if n > 0 {
			r.batchSize = n
		}
	}
}

// WithMaxAttempts 设置普通错误的最大总尝试次数；非正值保持默认的 5。
func WithMaxAttempts(n int32) RelayOption {
	return func(r *Relay) {
		if n > 0 {
			r.maxAttempts = n
		}
	}
}

// WithClock 设置投递、认领和写回使用的时钟；nil 保持 time.Now。
func WithClock(now func() time.Time) RelayOption {
	return func(r *Relay) {
		if now != nil {
			r.now = now
		}
	}
}

// WithHooks 替换 Relay 的回调集合。
func WithHooks(hooks RelayHooks) RelayOption {
	return func(r *Relay) {
		r.hooks = hooks
	}
}

// Relay 将 Store 的认领、写回能力与业务 PublishFunc 组合成标准投递循环。
//
// Relay 提供至少一次投递语义。发布方与消费方不能依赖本库获得 exactly-once：
// 发布成功但写回失败、租约过期或进程退出时，同一事件可能再次投递。
type Relay struct {
	store            Store
	publish          PublishFunc
	wake             <-chan struct{}
	pollInterval     time.Duration
	lease            time.Duration
	publishTimeout   time.Duration
	writeBackTimeout time.Duration
	batchSize        int
	maxAttempts      int32
	now              func() time.Time
	hooks            RelayHooks
	scheduler        *Scheduler
}

// NewRelay 创建标准投递器。
//
// store 和 publish 不能为 nil；lease 必须严格大于 publishTimeout 与
// writeBackTimeout 之和，否则构造时直接 panic。
func NewRelay(store Store, publish PublishFunc, opts ...RelayOption) *Relay {
	r := &Relay{
		store:            store,
		publish:          publish,
		pollInterval:     defaultRelayPollInterval,
		lease:            defaultRelayLease,
		publishTimeout:   defaultRelayPublishTTL,
		writeBackTimeout: defaultRelayWriteBackTTL,
		batchSize:        defaultRelayBatchSize,
		maxAttempts:      defaultRelayMaxAttempts,
		now:              time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.store == nil {
		panic("outbox: relay store must not be nil")
	}
	if r.publish == nil {
		panic("outbox: relay publish func must not be nil")
	}
	if r.lease <= r.publishTimeout || r.lease-r.publishTimeout <= r.writeBackTimeout {
		panic(fmt.Errorf(
			"outbox: relay lease %s must exceed publish timeout %s plus write-back timeout %s",
			r.lease, r.publishTimeout, r.writeBackTimeout,
		))
	}
	r.scheduler = NewScheduler(r.RunOnce, r.wake, WithInterval(r.pollInterval))
	return r
}

// Start 启动 Relay 的调度循环并立即返回。
func (r *Relay) Start(ctx context.Context) {
	r.scheduler.Start(ctx)
}

// Stop 停止 Relay 的调度循环并等待本轮退出。
func (r *Relay) Stop(ctx context.Context) error {
	return r.scheduler.Stop(ctx)
}

// RunOnce 最多认领并处理 batchSize 条事件。
//
// 认领失败直接返回。发布失败会尝试写回 MarkFailed；写回得到非租约错误时停止
// 本轮并返回错误。ErrLeaseLost 表示其他实例已接管，本条放弃后继续。
func (r *Relay) RunOnce(ctx context.Context) error {
	processed := 0
	for processed < r.batchSize {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		event, err := r.store.Claim(ctx, r.now(), r.lease)
		if err != nil {
			return err
		}
		if event == nil {
			return nil
		}
		processed++
		if err := r.deliver(ctx, event); err != nil {
			return err
		}
	}
	if processed == r.batchSize && ctx.Err() == nil {
		r.scheduler.requestRun()
	}
	return nil
}

func (r *Relay) deliver(ctx context.Context, event *Event) error {
	publishCtx, publishCancel := context.WithTimeout(ctx, r.publishTimeout)
	publishErr := r.publish(publishCtx, event)
	publishCancel()

	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), r.writeBackTimeout)
	defer writeCancel()

	if publishErr == nil {
		if r.hooks.OnPublishSuccess != nil {
			r.hooks.OnPublishSuccess(writeCtx, event)
		}
		markErr := r.store.MarkSent(writeCtx, event.ID, event.LeaseUntil, r.now())
		if markErr == nil {
			return nil
		}
		if errors.Is(markErr, ErrLeaseLost) {
			logx.CtxWarnf(writeCtx, "[outbox] lease lost while marking event sent: id=%d", event.ID)
			if r.hooks.OnLeaseLost != nil {
				r.hooks.OnLeaseLost(writeCtx, event)
			}
			return nil
		}
		logx.CtxErrorf(writeCtx, "[outbox] mark event sent failed: id=%d err=%v", event.ID, markErr)
		if r.hooks.OnWriteBackError != nil {
			r.hooks.OnWriteBackError(writeCtx, event, markErr)
		}
		return markErr
	}

	if r.hooks.OnPublishError != nil {
		r.hooks.OnPublishError(writeCtx, event, publishErr)
	}
	permanent := IsPermanent(publishErr)
	effectiveMaxAttempts := r.maxAttempts
	if permanent {
		effectiveMaxAttempts = 1
	}
	markErr := r.store.MarkFailed(
		writeCtx, event.ID, event.LeaseUntil, r.now(), publishErr, effectiveMaxAttempts,
	)
	if markErr != nil {
		if errors.Is(markErr, ErrLeaseLost) {
			logx.CtxWarnf(writeCtx, "[outbox] lease lost while marking event failed: id=%d", event.ID)
			if r.hooks.OnLeaseLost != nil {
				r.hooks.OnLeaseLost(writeCtx, event)
			}
			return nil
		}
		logx.CtxErrorf(writeCtx, "[outbox] mark event failed write-back failed: id=%d err=%v", event.ID, markErr)
		if r.hooks.OnWriteBackError != nil {
			r.hooks.OnWriteBackError(writeCtx, event, markErr)
		}
		return markErr
	}

	attempts := event.Attempts + 1
	logx.CtxWarnf(
		writeCtx, "[outbox] publish failed: id=%d attempts=%d extras=%v err=%v",
		event.ID, attempts, event.Extras, publishErr,
	)
	if permanent || attempts >= r.maxAttempts {
		logx.CtxErrorf(
			writeCtx, "[outbox] event moved to dead: id=%d attempts=%d extras=%v err=%v",
			event.ID, attempts, event.Extras, publishErr,
		)
		if r.hooks.OnDead != nil {
			r.hooks.OnDead(writeCtx, event, publishErr)
		}
	}
	return nil
}
