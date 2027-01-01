# outbox

`outbox` 是事务性 outbox（Transactional Outbox）的通用调度与认领封装。它只负责
「什么时候去投递」和「怎么安全地认领一行」，不定义 topic、消息结构、状态枚举值
与表 DDL，这些全部由业务侧提供。

## 三层结构

由外到内，每层可以单独使用：

| 层 | 类型 | 依赖 | 职责 |
|---|---|---|---|
| 信号 | `Waker` | 无 | 容量 1 的非阻塞唤醒，多次合并为一次 |
| 调度 | `Scheduler` | 无（不依赖 GORM） | 唤醒 + 兜底轮询驱动 drain，不重入且不丢唤醒 |
| 契约 | `Store` | 无 | 认领 / 写回接口，业务可实现，也可直接用 `MySQLStore` |
| 存储 | `MySQLStore` | GORM / MySQL 8 | `Store` 的默认实现：`FOR UPDATE SKIP LOCKED` 认领、租约写回 |

## 快速开始

```go
import "errors"

waker := outbox.NewWaker()
store := outbox.NewMySQLStore(db, "billing_event_outbox", outbox.Status{
    Pending: 0, Sending: 1, Sent: 2, Dead: 3,
}, outbox.WithExtraColumns("topic", "aggregate_id"))
const (
    leaseDuration = 30 * time.Second
    maxAttempts   = int32(5)
)

scheduler := outbox.NewScheduler(func(ctx context.Context) error {
    for {
        event, err := store.Claim(ctx, time.Now(), leaseDuration)
        if err != nil {
            return err
        }
        if event == nil {
            return nil
        }
        // topic 与分区键直接从表列读取，不要靠解析 payload 推断。
        if err := publish(ctx, event.Extras["topic"], event.Extras["aggregate_id"], event.Payload); err != nil {
            // 写回失败原因；ErrLeaseLost 说明已被其他实例接管，放弃本条即可。
            if markErr := store.MarkFailed(ctx, event.ID, event.LeaseUntil, time.Now(), err, maxAttempts); markErr != nil &&
                !errors.Is(markErr, outbox.ErrLeaseLost) {
                return markErr
            }
            continue
        }
        if markErr := store.MarkSent(ctx, event.ID, event.LeaseUntil, time.Now()); markErr != nil &&
            !errors.Is(markErr, outbox.ErrLeaseLost) {
            return markErr
        }
    }
}, waker.C(), outbox.WithInterval(30*time.Second))
scheduler.Start(ctx)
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

## 与业务侧的分工

| 谁 | 负责 |
|---|---|
| 业务 | 表结构（含 `idx_status_next_retry`）、事件契约、Publish 实现、`maxAttempts` |
| `MySQLStore` | `Store` 的默认实现：认领、租约写回、退避、死信状态 |
| `Scheduler` | 何时 drain、防重入、不丢唤醒、停机 |
| `Waker` | 把「事务已提交」变成一次调度 |

一次完整投递：

1. 业务事务内写 outbox 行，提交后 `Wake()`；
2. `Scheduler` 立即触发 drain（或被 ticker 兜底触发）；
3. drain 循环里 `Claim`，拿到 `Event` 与 `LeaseUntil`；
4. 业务 `Publish`，成功调 `MarkSent`，失败调 `MarkFailed`；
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

- `Claim` 在 `READ COMMITTED` 事务内执行。默认的 `REPEATABLE READ` 下，范围
  条件的 `FOR UPDATE` 会在待发区间加间隙锁，阻塞业务事务里的 outbox 插入；
  `READ COMMITTED` 下只锁已选中的行。
- 多实例并发认领由 `FOR UPDATE SKIP LOCKED` 互斥，同一行同一时刻只有一个实例
  能认领；被锁住的行直接跳过，不会阻塞。
- 租约过期的「发送中」行（实例崩溃或处理超时）可被重新认领。

## 投递语义

**至少一次**：`Publish` 成功但 `MarkSent` 前进程退出，租约过期后会被再次投递。
消费端必须按事件 ID 幂等。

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
