# kq

`kq` 是 Kafka 消费与生产的最小封装，建立在 `segmentio/kafka-go` 之上。它只负责
消费循环、重试、DLQ、停机与生产者生命周期，不定义任何业务消息结构。

## 快速开始

```go
q, err := kq.NewQueue(kq.ConsumerConfig{
    Brokers: []string{"127.0.0.1:9092"},
    Group:   "order-consumer",
    Topic:   "order.created",
}, handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
    return handle(ctx, msg.Value())
}))
if err != nil {
    return err
}
defer q.Stop()
go q.Start()
```

`NewQueue` 只做配置校验与资源初始化；真正的消费在 `Start` 中阻塞运行。`Stop`
幂等，可重复调用。

## 投递语义

- **至少一次（at-least-once）**：先处理成功、再提交 offset。进程崩溃或停机超时
  时，未提交的消息会在下次启动后重新消费，业务 handler 必须幂等。
- `Processors = 0`（默认）：inline 模式，取一条、处理、提交、再取下一条，分区内
  严格有序。
- `Processors > 0`：固定数量 worker 并发处理，按取出顺序提交。多分区 topic 才有
  吞吐收益；单分区下 fetch 本身串行，只会引入乱序和停机复杂度。

## 停机

`Stop` 会停止拉取并等待在途消息，最多等待 `ShutdownTimeout`（默认 8s）。超时后
直接关闭 reader 和 DLQ writer，未处理完的消息**不提交**，下次启动重新消费。
如果业务需要“停机不丢正在处理的消息”，请使用默认的 inline 模式并设置足够的
`ShutdownTimeout`。

## 重试与永久错误

handler 返回错误后，`kq` 在进程内按指数退避重试 `MaxRetries` 次：

- `RetryBackoff`：初始间隔，默认 500ms。
- `RetryMultiplier`：退避倍数，默认 2。
- `RetryMaxBackoff`：单次等待上限，默认 30s。
- `RetryJitter`：抖动比例，默认 0.2；负数关闭抖动。

重试耗尽后：

1. 配置了 `DlqTopic`：先把消息写入 DLQ，成功后再提交原 offset。
2. 未配置 DLQ：调用 `errorHandler`，然后提交 offset（消息被跳过）。

不可恢复错误用 `kq.Permanent(err)` 标记，跳过进程内重试直接进入失败分支。适用于
JSON 解析失败、字段非法、缺少幂等键、没有注册 handler 等场景。

```go
if err := json.Unmarshal(msg.Value(), &event); err != nil {
    return kq.Permanent(err)
}
```

## DLQ 信封 v2

`DlqVersion = 2`。信封保留原消息全部元数据，便于审查和重放：

```json
{
  "version": 2,
  "topic": "order.created",
  "partition": 3,
  "offset": 1024,
  "group": "order-consumer",
  "key": "b3JkZXItMQ==",
  "value": "eyJpZCI6MX0=",
  "headers": [{"key": "trace-id", "value": "YWJj"}],
  "timestamp": "2026-11-28T10:00:00Z",
  "retries": 3,
  "error": "invalid status",
  "dlq_time": "2026-11-28T10:00:05Z"
}
```

`Key`、`Value`、header value 在 JSON 中按 base64 编码，可承载任意二进制。除信封外，
DLQ 消息还带以下 headers，不反序列化就能初筛：

| Header | 含义 |
|---|---|
| `x-kq-dlq` | 固定为 `true` |
| `x-kq-dlq-version` | 信封版本，当前 `2` |
| `x-kq-src-topic` | 原 topic |
| `x-kq-src-group` | 消费组 |
| `x-kq-error` | 最后一次错误文案 |
| `x-kq-retries` | 进程内重试次数 |

v1 信封没有 `version`/`group`/`headers` 字段，读取时按 `version == 0` 兼容处理。

## 错误落库

`kq.WithErrorHandler(kq.PersistErrorHandler(store))` 可以把跳过或进入 DLQ 的错误
写入业务存储。`ErrorStore` 由业务实现；它抛出的错误只记录日志，不影响 offset
提交。

## 生产者

```go
p, err := kq.NewPusher(kq.ProducerConfig{
    Brokers: []string{"127.0.0.1:9092"},
    Topic:   "order.created",
})
if err != nil {
    return err
}
defer p.Close()

err = p.PushRaw(ctx, []byte("order-1"), payload)
```

- `Balancer`：`hash`（默认，同 key 同分区）、`least_bytes`、`round_robin`。
- `RequiredAcks`：`all`（默认）、`one`、`none`。
- `Push` / `PushWithKey` / `PushWithHeaders` / `PushRaw` 是同步写；`PushBatch`
  一次写多条。
- 需要异步攒批时用 `kq.WithAsyncPush(handler)` 构造 Pusher，失败通过
  `PushErrorHandler` 回调。异步模式没有“发送成功”的返回值，可靠投递链路不要使用。
- `ChunkSize` / `BatchLinger` 控制单批消息数与最长攒批等待。

## 认证

消费端与生产端共用同一套 SASL/PLAIN + TLS 语义：用户名和密码同时非空才启用 SASL；
配置 CA 文件才启用 TLS。`SkipTLSVerify` 仅用于开发/自签环境，且必须同时配置 CA
文件，否则启动失败。
