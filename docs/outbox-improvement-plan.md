# outbox 架构评估与最终改造方案

评估日期：2027-01-02  
基线版本：`cwgokit v0.6.0`（commit `7e84da2`，同步 tag `hertz/v0.6.0`）  
业务对照：`/Users/dejavu/workspace/github.com/dej4vu/qulive`（`app/billing`、`app/gift`、`app/queue`）  
文档状态：**已结合业务实现与独立评审完成收口（最终执行版）**

---

## 一、评估总结与设计定调

### 1. 保持稳定的核心设计
结合 `qulive` 中 `billing`、`gift` 两个服务的真实接入情况，`outbox` 现有的底层机制合理且应保持兼容：
- **事务外置与 schema 自由**：业务自建 outbox 表并通过 `WithExtraColumns("topic", "aggregate_id")` 带出路由字段，库不绑定具体表 DDL 与 MQ 客户端；
- **信号 + 兜底调度**：`Waker` 非阻塞合并唤醒 + `Scheduler` 防重入与显式 `pending` 补跑 + `ticker` 崩溃兜底；
- **MySQL 并发模型**：`Claim` 使用 `READ COMMITTED` 避开间隙锁、`FOR UPDATE SKIP LOCKED` 多实例互斥、拆分 `Pending` 与过期 `Sending` 查询以命中 `(status, next_retry_at, id)` 索引。

### 2. 对照 `qulive` 现场排除的“非必要改动”
- **不拆分 GORM 子包 / 不泛化 `int64` 主键**：`qulive` 全仓统一使用 GORM + MySQL 8 + 自增 `BIGINT UNSIGNED` 主键，当前无非 SQL 存储需求；
- **不强改表结构加 `event_id` 列或改 Kafka header**：经核查 [dedup_keys.go](file:///Users/dejavu/workspace/github.com/dej4vu/qulive/app/queue/biz/handler/dedup_keys.go#L11-L158) 与 [handler.go](file:///Users/dejavu/workspace/github.com/dej4vu/qulive/app/queue/biz/handler/handler.go#L120-L153)，`qulive/app/queue` 已按 topic 从 payload 提取稳定业务幂等键（`OrderNo`、`WithdrawalId:Status` 等）并通过 `newDedupHandler` 做去重，下游也有 DB 唯一键兜底；
- **不破坏 `Store` 的 `now` 可测性契约**：`mysql_test.go` 与业务单测均依赖外部注入 `now` 推进退避与租约过期；
- **暂不捆绑修改 `NewMySQLStore` 返回值或引入 `ClaimBatch`**：留待后续独立评估。

### 3. 本次需要解决的核心问题
1. **缺少 `Relay` 层**：`billing` 与 `gift` 的 `outbox_relay.go` 复制粘贴了 144 行同构代码，且单测实际 mock 的是 `OutboxPublisher` 与时钟 `now`，而不是 `Store`；
2. **满批截断滞留**：业务 `RunOnce` 限 `batchSize=50` 后返回 `nil`，若表中仍有积压，第 51 条及之后的消息需干等最多 30s 下一个 `ticker`；
3. **写回错误吞没与死信静默**：`deliver` 吞掉了 `MarkSent`/`MarkFailed` 的非租约错误；进入 `Dead` 时缺少 `Errorf` 日志和告警回调，且没有 `Permanent` 语义区分确定性配置/数据错误；
4. **`Scheduler` 生命周期与 panic 隐患**：`Stop` 在等 `<-done` 前即清空 `cancel`/`done`（超时后重调 `Start` 可并存双协程）；`drainOnce` 未对业务 panic 做 `recover`；
5. **`MySQLStore` 边界与防饿死**：未校验 `db != nil`；未拦截 `lease < 1s`（秒级截断后立即过期）；`Claim` 固定先查 `Pending` 导致持续写入时过期 `Sending` 可能饿死；
6. **仓库双模块发版失步（独立事项）**：`v0.6.0` 下 `hertz/go.mod`、`go.work`、`README.md` 仍停留在 `v0.3.0`，且 `hertz` 无代码改动却空打同步 tag。

---

## 二、关键设计决策定案

| 议题 | 最终决策 | 决策依据 |
|---|---|---|
| **1. 稳定事件 ID 来源** | 沿用现有业务幂等键，**不新增 `event_id` 列** | `qulive/app/queue` 的 `dedup_keys.go` 已覆盖全量业务 topic，下游 DB 表亦有唯一键；仅补充重复投递故障注入测试 |
| **2. 退避与重试职责** | **维持默认退避（4 次等待共 15s）不变**；新增 `Permanent` 语义与可选 jitter | 此前微信购买事件 15s 进死信的根因是 `billingTopics` 漏配置 + 缺死信告警，而非退避过短；全局改慢会延迟暴露故障 |
| **3. Hooks 与结果颗粒度** | **按结果拆分回调**，且不吞写回错误 | 区分发布失败、写回失败、租约丢失、确认进入 `Dead`；`OnDead` 必须以 `MarkFailed` 返回 `nil` 为前提 |
| **4. 租约时钟与续期** | 接受“至少一次 + 消费幂等”，**不做租约续期**；强制 `Relay` 组合超时校验 | 续期不能带来端到端 exactly-once；优先保证 `lease > publishTimeout + writeBackTimeout`；DB 时钟列为可选增强 |
| **5. `cwgokit` 发版机制** | **允许核心库与 `hertz` 独立发版** | `hertz` 无改动时不再空打 `hertz/vX.Y.Z`，`hertz` 发版时再同步其 `go.mod` 依赖版本 |

---

## 三、详细改造方案

### 3.1 `cwgokit/outbox` 新增 `Relay` 层（`outbox/relay.go`）

在保持现有 `Waker`、`Scheduler`、`Store`、`MySQLStore` 公开签名兼容的前提下，提供开箱即用的 `Relay`：

```go
// PublishFunc 定义单条事件的投递逻辑。
type PublishFunc func(ctx context.Context, event *Event) error

// Permanent 将错误标记为不可重试的永久错误。
// 仅用于确定性错误（如未配置 topic、payload 结构非法）；严禁用于超时或网络抖动。
func Permanent(err error) error
func IsPermanent(err error) bool

// RelayHooks 提供细分的可观测性与告警回调，所有字段均可选；
// 回调内应保持轻量非阻塞，避免拖慢投递循环。
type RelayHooks struct {
	OnPublishSuccess func(ctx context.Context, event *Event)
	OnPublishError   func(ctx context.Context, event *Event, err error)
	OnWriteBackError func(ctx context.Context, event *Event, err error)
	OnLeaseLost      func(ctx context.Context, event *Event)
	OnDead           func(ctx context.Context, event *Event, err error)
}

type RelayOption func(*Relay)
// - WithWake(w *Waker)
// - WithPollInterval(d time.Duration)     // 默认 30s
// - WithLease(d time.Duration)            // 默认 30s
// - WithPublishTimeout(d time.Duration)   // 默认 5s
// - WithWriteBackTimeout(d time.Duration) // 默认 2s
// - WithBatchSize(n int)                  // 默认 50
// - WithMaxAttempts(n int32)              // 默认 5
// - WithClock(now func() time.Time)       // 默认 time.Now
// - WithHooks(hooks RelayHooks)

func NewRelay(store Store, publish PublishFunc, opts ...RelayOption) *Relay
func (r *Relay) Start(ctx context.Context)
func (r *Relay) Stop(ctx context.Context) error
func (r *Relay) RunOnce(ctx context.Context) error
```

`Relay` 必须满足的 5 项行为契约：
1. **组合超时校验**：`NewRelay` 校验 `store != nil`、`publish != nil`，且 **`lease > publishTimeout + writeBackTimeout`**（预留足够写回余量，不满足直接 fail-fast `panic`）。
2. **上下文隔离**：
   - `publish` 使用 `WithPublishTimeout` 派生的子 context；
   - `MarkSent` / `MarkFailed` 固定使用 `context.WithoutCancel(ctx)` + `WithWriteBackTimeout`，日志与回调同样使用未取消的写回 context，避免停机或超时中断写回。
3. **写回错误不静默吞没**：
   - `MarkSent` / `MarkFailed` 返回 `ErrLeaseLost` 时记 `CtxWarnf` 并触发 `OnLeaseLost`；
   - 返回其他 DB 错误时记 `CtxErrorf`、触发 `OnWriteBackError`，并向 `Scheduler` 返回错误（便于感知 DB 故障）。
4. **精确死信判定**：
   - 若 `IsPermanent(err)` 为 true，调用 `MarkFailed` 时传 `maxAttempts = 1`；
   - **仅当 `MarkFailed` 返回 `nil`** 且 `(IsPermanent(err) || event.Attempts+1 >= maxAttempts)` 时，才确认事件已落库为 `Dead`，打印 `logx.CtxErrorf`（含 `id`、`attempts`、`extras`、`err`）并触发 `OnDead`。
5. **满批自动续跑**：
   - 当 `RunOnce` 处理满 `batchSize` 条（说明表中可能仍有积压）且 `ctx.Err() == nil` 时，通过内部非阻塞信号通知 `Scheduler` 立即再跑一轮；
   - 不额外起 goroutine，不绕过 `Scheduler` 互斥，且优先级低于停机取消（`ctx.Err() != nil` 时停止续跑）。

### 3.2 `Scheduler` 生命周期与 panic 容错（`outbox/scheduler.go`）

1. **显式生命周期状态机 + `generation`**：
   - 状态枚举：`idle` → `running` → `stopping` → `idle`；
   - `Start` 仅在 `idle` 态生效，递增 `generation` 并启动协程；`running` / `stopping` 期间调用 `Start` 一律忽略；
   - 后台协程退出时在 `defer` 中比对自身 `generation` 再清理 `cancel`/`done` 并切回 `idle`；
   - 并发 `Stop` 共享同一个 `done` 通道等待；`Stop(ctx)` 超时仅表示本次等待超时，不清除仍在运行中的循环句柄，防止再次 `Start` 拉起双协程。
2. **内部续跑接口**：提供包内可见的 `requestRun()`（复用既有 `pending` 原子标记语义），供 `Relay` 在满批后触发立即补跑，无需 `Relay` 暴露或污染业务 `Waker`。
3. **`drain` panic 恢复**：在 `drainOnce` 内增加 `defer recover()`，捕获 panic 时打印包含调用栈的 `logx.CtxErrorf`，并将本轮按错误处理，保障调度协程不因单条脏数据而静默死亡（该条消息将在租约过期后被重新认领）。

### 3.3 `MySQLStore` 校验与防饿死（`outbox/mysql.go`）

1. **构造与参数校验**：
   - `NewMySQLStore` 校验 `db != nil`，为空直接 `panic`（与非法表名/列名行为一致）；
   - `Claim` 检查 `lease < time.Second` 时返回明确错误（防止截断到秒后 `leaseUntil == now` 导致租约签发即过期）。
2. **过期 `Sending` 防饿死**：
   - 保留默认优先认领 `Pending`，但引入轮转/计数机制（如每连续认领 N 次 `Pending` 后优先检查一次租约过期的 `Sending`，可通过 option 配置），并用多 worker 集成测试证明既不饿死过期 `Sending`、也不反向饿死 `Pending`。
3. **可选重试退避与 jitter（按需使用）**：
   - 保持现有 `defaultBackoff` 默认行为不变；提供带 jitter 的指数退避辅助构造器（如 `ExponentialBackoffWithJitter(base, max)`），供需要错峰重试的业务通过 `WithBackoff` 注入。

### 3.4 `qulive` 业务侧迁移与防线补齐

1. **清理重复 Relay 代码**：
   - 删除 `app/billing/biz/service/outbox_relay.go` 与 `app/gift/biz/service/outbox_relay.go`（约 288 行重复实现）；
   - 两服务的 `StartOutboxRelay` 改用 `outbox.NewRelay(...)`，接入 `OnDead` 与 `OnWriteBackError` 的 `klog.CtxErrorf` 告警；
   - `app/gift/biz/service/mark_paid_test.go` 改用 `outbox.WithClock(...)`，去除业务结构体上的自定义 `now` 字段。
2. **补齐配置校验与永久错误分类**：
   - `app/billing/biz/producer/producer.go` 与 `app/gift/biz/producer/producer.go` 在 `Init()` 阶段核对 topic 配置，运行期遇到未注册 topic 返回 `outbox.Permanent(...)`；超时与网络错误保持可重试。
3. **保持写入风格现状**：
   - 不强行合并 `billing`（`OnConflict DoNothing`）与 `gift`（普通 `Create`）的事务写表实现，待后续第 3 个服务接入时再考虑沉淀到 `qulive/pkg`。
4. **补充重复投递故障注入测试**：
   - 在集成/服务测试中覆盖“broker 实际写入成功但 `MarkSent` 失败/超时”的场景，验证同一消息再次投递后，经 `app/queue` 消费端幂等去重，最终业务状态与流水只产生一次效果。

---

## 四、分批实施计划与验收标准

### Batch 1：`cwgokit` 核心改造（建议发布 `v0.7.0`）

| 任务 | 范围 | 验收标准 |
|---|---|---|
| **B1.1 `Relay` 封装** | `outbox/relay.go` | 覆盖单测：1) 组合超时校验（`lease <= publish+writeBack` 失败）；2) `publish` 超时取消时 `MarkSent`/`MarkFailed` 仍以未取消 context 落库；3) 写回非租约错误触发 `OnWriteBackError` 且返回 error；4) 满 50 条后立即续跑第 51 条且不压过 `Stop` |
| **B1.2 死信与永久错误** | `outbox/relay.go`、`outbox/store.go` | 1) `Permanent` 错误 1 次失败且 `MarkFailed == nil` 后入 `Dead` 并触发 `OnDead` + `CtxErrorf`；2) `MarkFailed` 返回 `ErrLeaseLost` 或 DB 错误时不误报 `OnDead` |
| **B1.3 `Scheduler` 状态机** | `outbox/scheduler.go` | `-race` 下验证：1) `Stop` 超时期间调 `Start` 不会起双协程；2) 并发 `Stop` 安全等待同一周期；3) `drain` panic 后打印堆栈并继续响应后续唤醒 |
| **B1.4 `MySQLStore` 加固** | `outbox/mysql.go` | 1) `db == nil` 构造 fail-fast；2) `lease < 1s` 返回 error；3) 集成/单测验证持续写入 `Pending` 时过期 `Sending` 可被定期重领 |

### Batch 2：`qulive` 迁移与端到端验收

| 任务 | 范围 | 验收标准 |
|---|---|---|
| **B2.1 替换 Relay** | `app/billing`、`app/gift` | 升级 `cwgokit` 版本，删除两份 `outbox_relay.go`，`StartOutboxRelay` 接入 `OnDead` / `OnWriteBackError` 告警；两服务全量测试通过 |
| **B2.2 分类错误与幂等验收** | `producer`、`mark_paid_test.go`、联调测试 | `producer` 未配置 topic 返回 `Permanent`；测试覆盖“publish 成功但 `MarkSent` 失败”重复投递下 `app/queue` 幂等生效 |

### Batch 3：延后独立事项（不阻塞 Batch 1–2）

| 任务 | 范围 | 触发条件 |
|---|---|---|
| **B3.1 独立发版规范** | `README.md`、`hertz/go.mod`、`Makefile` | 确定核心库与 `hertz` 改为按改动独立发版后修订文档与校验脚本 |
| **B3.2 可选增强项** | `outbox/mysql.go` | 有多机极端时钟漂移证据时评估可选 `WithDBClock`；有明确单表压测瓶颈数据时再评估 `ClaimBatch` |
