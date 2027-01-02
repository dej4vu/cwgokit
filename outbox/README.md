# outbox

`outbox` 是事务性 outbox（Transactional Outbox）的通用调度与认领封装。它只负责
「什么时候去投递」和「怎么安全地认领一行」，不定义 topic、消息结构、状态枚举值
与表 DDL，这些全部由业务侧提供。

## 结构

由外到内，每层可以单独使用：

| 层 | 类型 | 依赖 | 职责 |
|---|---|---|---|
| 信号 | `Waker` | 无 | 容量 1 的非阻塞唤醒，多次合并为一次 |
| 调度 | `Scheduler` | 无（不依赖 GORM） | 唤醒 + 兜底轮询驱动 drain，不重入且不丢唤醒 |
| 投递 | `Relay` | `Store`、业务 `PublishFunc` | 标准认领、发布、写回、死信判定与可观测回调 |
| 契约 | `Store` | 无 | 认领 / 写回接口，业务可实现，也可直接用 `MySQLStore` |
| 存储 | `MySQLStore` | GORM / MySQL 8 | `Store` 的默认实现：`FOR UPDATE SKIP LOCKED` 认领、租约写回 |

## 快速开始

```go
waker := outbox.NewWaker()
store := outbox.NewMySQLStore(db, "billing_event_outbox", outbox.Status{
    Pending: 0, Sending: 1, Sent: 2, Dead: 3,
}, outbox.WithExtraColumns("topic", "aggregate_id"))

relay := outbox.NewRelay(
    store,
    func(ctx context.Context, event *outbox.Event) error {
        // topic 与分区键直接从表列读取，不要靠解析 payload 推断。
        if err := publish(
            ctx,
            event.Extras["topic"],
            event.Extras["aggregate_id"],
            event.Payload,
        ); err != nil {
            return err
        }
        return nil
    },
    outbox.WithWake(waker),
    outbox.WithHooks(outbox.RelayHooks{
        OnDead: func(ctx context.Context, event *outbox.Event, err error) {
            logx.CtxErrorf(ctx, "outbox dead: id=%d err=%v", event.ID, err)
        },
    }),
)
relay.Start(ctx)
```

业务在**同一个数据库事务**里写业务行与 outbox 行，提交后调用 `waker.Wake()`：

```go
err := db.Transaction(func(tx *gorm.DB) error {
    if err := tx.Create(&order).Error; err != nil {
        return err
    }
    return tx.Create(&OutboxRow{Topic: "order.created", Payload: payload, Status: 0}).Error
})
if err == nil {
    waker.Wake() // 事务提交后再唤醒
}
```

### 附加列

一张 outbox 表通常对应多个 topic，投递时需要 `topic` 和分区键。用
`WithExtraColumns("topic", "aggregate_id")` 声明后，`Claim` 会把这些列原样放进
`Event.Extras`（key 为列名，`NULL` 读作空串）。列名同样受标识符白名单校验。
未声明时 `Event.Extras` 为 `nil`。

## 为什么 ticker 不能去掉

唤醒信号只覆盖「进程活着且信号没丢」的情况。下面这些场景**只能靠 ticker 兜底**：

- 进程崩溃或被 kill，重启后没有人会再发唤醒；
- 事务提交成功但 `Wake()` 之前进程退出；
- `Claim` / `MarkSent` / `MarkFailed` 失败后事件被放回待发，没有新信号；
- 唤醒落在进程不存在的时段（重启、发布、OOM 被杀）。

**ticker 是崩溃恢复与信号丢失的兜底，不能去掉。** 间隔决定的是最坏情况下的补发
延迟，不是正常路径的投递延迟——正常路径靠唤醒，是毫秒级。

drain 执行期间到达的唤醒**不会丢**：`Scheduler` 会把它记为待处理，当前这轮
结束后立即补跑一轮，所以慢 drain（例如 Kafka publish 卡住几秒）期间写入的
事件不必等到下一个 ticker。同一时刻永远只有一轮 drain 在执行。

### Relay 的失败处理

`Relay` 自动执行以下约束：

- 发布使用 `publishTimeout` 派生的 context；`MarkSent`、`MarkFailed`、日志和回调
  使用 `context.WithoutCancel` 加 `writeBackTimeout`，父 context 取消不会中断状态写回；
- `store`、`publish` 不能为空，且 `lease` 必须严格大于
  `publishTimeout + writeBackTimeout`，不满足时构造阶段直接 `panic`；
- `MarkSent` / `MarkFailed` 的 `ErrLeaseLost` 只触发租约丢失回调；其他写回错误会
  触发 `OnWriteBackError` 并返回给 `Scheduler`；
- 调用 `MarkFailed` 成功后才判断是否进入 `Dead`，`OnDead` 不会在写回失败或租约
  丢失时误触发；
- 单轮达到 `batchSize` 且 context 未取消时，通过内部非阻塞信号立即续跑下一批，
  不绕过 Scheduler 互斥，也不会压过停机取消。

确定性且不可重试的错误可用 `outbox.Permanent(err)` 包装，使第一次失败写回成功
后直接进入 `Dead`。超时、断连、写入结果不确定的网络错误不能标记为永久错误。

默认退避保持不变。需要错峰重试时可通过
构造 `MySQLStore` 时的
`WithBackoff(outbox.ExponentialBackoffWithJitter(base, max))` 显式启用等量 jitter。

## 与业务侧的分工

| 谁 | 负责 |
|---|---|
| 业务 | 表结构、事件契约、稳定业务幂等键、`PublishFunc`、错误是否永久的判断 |
| `Relay` | 标准投递循环、超时隔离、结果分类、死信判定、续跑与回调 |
| `Scheduler` | 何时 drain、防重入、不丢唤醒、停机 |
| `MySQLStore` | `Store` 的默认实现：认领、租约写回、退避、死信状态 |
| `Waker` | 把「事务已提交」变成一次调度 |

一次完整投递：

1. 业务事务内写 outbox 行，提交后 `Wake()`；
2. `Scheduler` 立即触发 drain（或被 ticker 兜底触发）；
3. drain 循环里 `Claim`，拿到 `Event` 与 `LeaseUntil`；
4. `Relay` 调业务 `Publish`，成功调 `MarkSent`，失败调 `MarkFailed`；
5. 租约失效（被接管 / 已完成）时写回返回 `ErrLeaseLost`，本条放弃即可。

## 表结构要求

`MySQLStore` 使用以下列（列名可用 `WithColumns` 覆盖，但 `payload` / `last_error` /
`sent_at` 固定同名）。表名与列名会直接拼进 SQL，因此只允许
`^[A-Za-z_][A-Za-z0-9_]*$` 的标识符，不合法时 `NewMySQLStore` 直接 `panic`——
不支持带 schema 前缀的表名（由 DSN 决定库），也不为保留字自动加反引号：

| 列 | 类型建议 | 说明 |
|---|---|---|
| `id` | `BIGINT UNSIGNED` PK | |
| `payload` | `LONGBLOB` / `LONGTEXT` | 原样返回，库不反序列化 |
| `status` | `TINYINT` | 四个状态值由业务传入 |
| `attempts` | `INT` | 已尝试次数 |
| `next_retry_at` | `DATETIME` NULL | 待发时为下次重试时间；发送中时为租约到期时间 |
| `last_error` | `VARCHAR(1024)` | 最近一次失败原因，按 rune 截断 |
| `sent_at` | `DATETIME` NULL | |
| `updated_at` | `DATETIME` | |

索引（认领查询按 `next_retry_at, id` 排序，走索引且无 filesort）：

```sql
KEY `idx_status_next_retry` (`status`, `next_retry_at`, `id`)
```

`next_retry_at` 在「发送中」状态下同时充当租约到期时间，这是 `MarkSent` /
`MarkFailed` 判断租约是否仍然有效的依据。`DATETIME` 不带小数精度，`Claim` 会
把 `now` 与租约时间截断到秒。

## 并发与隔离级别

- `NewMySQLStore` 要求 `db != nil`，否则构造时直接 `panic`；`Claim` 要求租约
  不少于 `1s`，避免 `DATETIME` 秒级截断后签发即过期；
- `Claim` 在 `READ COMMITTED` 事务内执行。默认的 `REPEATABLE READ` 下，范围
  条件的 `FOR UPDATE` 会在待发区间加间隙锁，阻塞业务事务里的 outbox 插入；
  `READ COMMITTED` 下只锁已选中的行。
- 多实例并发认领由 `FOR UPDATE SKIP LOCKED` 互斥，同一行同一时刻只有一个实例
  能认领；被锁住的行直接跳过，不会阻塞。
- 租约过期的「发送中」行（实例崩溃或处理超时）可被重新认领。
- 默认每次优先查 `Pending`，每 16 次 `Claim` 优先检查一次过期 `Sending`，首选
  状态没有事件时再查另一状态。可用 `WithReclaimEvery(n)` 调整周期，`n` 必须
  大于 1，保证持续积压时两种状态都不会被永久饿死。

## 投递语义

**至少一次**：`Publish` 成功但 `MarkSent` 前进程退出，租约过期后会被再次投递。
发布超时、进程暂停超过租约或写回失败也可能造成重复。消费端必须按 topic 范围内
稳定的业务幂等键去重，并辅以数据库唯一约束；不能依赖本库提供 exactly-once。

## 自己实现 Store

`Scheduler` 只依赖 `Store` 接口，不依赖 GORM。换数据库、加缓存层、或在测试里
用内存实现，都只需要实现三个方法：

```go
type Store interface {
    Claim(ctx context.Context, now time.Time, lease time.Duration) (*Event, error)
    MarkSent(ctx context.Context, id int64, leaseUntil, now time.Time) error
    MarkFailed(ctx context.Context, id int64, leaseUntil, now time.Time, cause error, maxAttempts int32) error
}
```

约束只有两条：`Claim` 没有到期事件时返回 `(nil, nil)`；`LeaseUntil` 必须原样传回
`MarkSent` / `MarkFailed`，租约失效时二者返回 `ErrLeaseLost`。多实例互斥由实现
自行保证（`MySQLStore` 用 `FOR UPDATE SKIP LOCKED`）。

## 拿不到 MySQL 时

`MySQLStore` 通过 GORM Dialector 识别 SQLite 并去掉行锁子句。SQLite 的写事务是库级
串行，状态机语义仍然成立，**仅用于单元测试**；行锁语义请以 MySQL 集成测试为准：

```bash
CWGOKIT_MYSQL_DSN='root:root@tcp(127.0.0.1:3306)/cwgokit_test?parseTime=true&loc=Local' \
  go test -tags=integration ./outbox/
```
