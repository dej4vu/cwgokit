package outbox

import (
	"context"
	"errors"
	"time"
)

// ErrLeaseLost 表示认领租约已失效（被其他实例接管、已被标记完成或事件不存在），
// 本次不得再改写该行。
var ErrLeaseLost = errors.New("outbox lease lost")

// Event 是一次认领得到的事件。Payload 原样返回，库不反序列化业务结构。
//
// LeaseUntil 是本次认领的租约到期时间，必须原样传回 MarkSent / MarkFailed。
// Extras 是实现方按业务声明带出的附加列（如 topic、分区键），key 为列名；
// 未声明时为 nil。
type Event struct {
	ID         int64
	Payload    []byte
	Attempts   int32
	LeaseUntil time.Time
	Extras     map[string]string
}

// Store 是 outbox 事件的认领与写回契约，由业务侧实现；本包的 MySQLStore 是
// 基于 GORM / MySQL 8 的默认实现。
//
// 多实例并发认领由实现方保证互斥（MySQLStore 用 FOR UPDATE SKIP LOCKED）；
// 实例崩溃后租约过期的发送中行应能被重新认领。库只定义单条认领与写回，
// Relay 负责标准投递循环，业务也可以自行驱动。
type Store interface {
	// Claim 认领一条到期事件并置为发送中。没有到期事件时返回 (nil, nil)。
	// lease 是本次租约时长；实现方应把到期时间写入 Event.LeaseUntil。
	Claim(ctx context.Context, now time.Time, lease time.Duration) (*Event, error)

	// MarkSent 将当前租约认领的事件标记为已发送。租约已失效时返回 ErrLeaseLost，
	// 不覆盖其他实例的状态。
	MarkSent(ctx context.Context, id int64, leaseUntil, now time.Time) error

	// MarkFailed 记录一次投递失败；达到 maxAttempts 后进入死信，否则回到待发并按
	// 实现方的退避策略重试。仅当前租约持有者能改写，否则返回 ErrLeaseLost。
	MarkFailed(ctx context.Context, id int64, leaseUntil, now time.Time, cause error, maxAttempts int32) error
}

// BackoffFunc 根据已尝试次数返回下一次重试的等待时长。
type BackoffFunc func(attempts int32) time.Duration

// Status 是业务侧的状态枚举值，由业务定义，库不预设具体数值。
// Pending / Sending / Sent / Dead 分别对应待发、发送中、已发送、死信。
type Status struct {
	Pending int8
	Sending int8
	Sent    int8
	Dead    int8
}
