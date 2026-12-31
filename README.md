# cwgokit

CloudWeGo 服务端运行时组件库：Kitex RPC 与 Hertz 网关共用的缓存、GORM、KQ、
分布式锁、限流、IP、日志、错误码与响应信封等基础设施代码。

命名沿用 CloudWeGo 的 `cw` 前缀（同 `cwgo`）：`cwgo` 负责生成工程骨架，`cwgokit`
提供运行时组件。本仓库只放与具体产品无关的通用能力，不包含任何业务服务名、
事件契约或业务错误码。

## 模块划分

仓库包含两个 Go module，用 `go.work` 串联：

| 模块 | 路径 | 依赖约束 |
|---|---|---|
| 核心库 | `github.com/dej4vu/cwgokit` | 面向 Kitex RPC，**禁止引入 Hertz** |
| 网关库 | `github.com/dej4vu/cwgokit/hertz` | 仅 Hertz 网关使用，可依赖核心库 |

拆成两个模块是为了让纯 RPC 服务不通过 MVS 继承 Hertz 及其传递依赖的版本约束。

## 包列表

核心库：

| 包 | 内容 |
|---|---|
| `cachex` | GORM + Redis 的缓存仓库抽象、计数缓存、单飞与批量失效 |
| `clientsuite` | Kitex 客户端公共套件（etcd 解析、gRPC、超时、tracing） |
| `cryptox` | AES-GCM 加解密 |
| `bizerr` | 通用业务错误码与 Kitex BizStatusError 辅助函数 |
| `gormx` | GORM 连接池、基于 klog 的 SQL 日志与 not-found 语义转换 |
| `iplocator` | 基于 ip2region 离线库的 IP 归属地解析 |
| `ipx` | 客户端 IP 解析与规范化（X-Forwarded-For / X-Real-IP） |
| `logx` | 日志接口与结构化 payload 脱敏 |
| `outbox` | 事务性 outbox 的唤醒、兜底轮询调度与 `FOR UPDATE SKIP LOCKED` 租约认领 |
| `queue/kq` | Kafka 消费者/生产者封装（重试、退避、DLQ、幂等、错误落库） |
| `ratelimit` | 基于 Redis 的限流 |
| `redislock` | 基于 Redis 的分布式锁 |
| `serversuite` | Kitex 服务端公共套件（注册中心、配置中心、tracing、日志中间件） |

`queue/kq` 的停机语义、DLQ 信封 v2 与 `Permanent` 用法见
[queue/kq/README.md](queue/kq/README.md)。

`outbox` 的三层结构、与业务侧的分工以及表结构要求见
[outbox/README.md](outbox/README.md)。

网关库：

| 包 | 内容 |
|---|---|
| `hertz/pbjson` | protobuf JSON 编解码、响应信封与 SSE 事件编码 |
| `hertz/responsex` | 统一响应信封、protojson 请求绑定配置、错误分类 |
| `hertz/mw` | 客户端 IP、请求 ID、访问日志、CORS 中间件 |

## 未纳入的包

业务仓库自己的 `consts`（服务名注册表）与 `mq`（事件 topic / 消息结构体）属于
产品契约，保留在各业务仓库，不进入本库。

## 错误码

`bizerr` 只定义跨服务通用的错误码（参数错误、服务内部错误、记录不存在等），
业务错误码继续留在业务仓库的 IDL 中。任何以 `int32` 为底层类型、并实现
`kerrors.BizStatusErrorIface` 的枚举都可以直接与 `bizerr` 协作：

`Code` 与 `New` 对应两种形态：前者以值类型实现 `kerrors.BizStatusErrorIface`，
可以直接作为 `error` 返回；后者返回 Kitex 的 `*kerrors.GRPCBizStatusError`，
额外实现 `GRPCStatusIface`，可自定义 gRPC status 与 `status.Details`。
接口清单、gRPC 传输链路与常见陷阱见 `bizerr/README.md`。

```go
// 通用码
return nil, bizerr.New(bizerr.Params)
return nil, bizerr.New(bizerr.Params, "手机号格式不正确")

// 业务枚举（来自项目自己的 IDL 生成代码）
return nil, bizerr.New(pb.ErrCode_UserTokenInvalid, "登录状态无效")

// 判断错误码：按数值比较，可以跨类型
if bizerr.Is(err, bizerr.RecordNotFound) { ... }

// 提取业务错误码与文案
code, msg, ok := bizerr.From(err)
```

`gormx.WrapNotFound` 返回 `bizerr.RecordNotFound`，网关可直接透传该业务错误。
判断错误请统一用 `bizerr.Is`：`New` 返回的是 `*GRPCBizStatusError`，与 `Code`
不相等，`errors.Is` 只对裸 `Code` 成立。

## 使用

核心库：

```go
require github.com/dej4vu/cwgokit v0.3.0
```

网关工程额外引入：

```go
require github.com/dej4vu/cwgokit/hertz v0.3.0
```

两个 module 版本保持同步：核心库打 `vX.Y.Z`，网关库打 `hertz/vX.Y.Z`，两个 tag
指向同一个提交，网关库的 `require github.com/dej4vu/cwgokit` 指向同版本的 `vX.Y.Z`。
本地联调由 `go.work` 的 workspace `replace` 指回当前工作树，`hertz/go.mod` 本身
不保留 `replace`。

## 使用约束

### gormx

`NewLogger` 提供基于 `klog` 的 GORM logger：

```go
db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
    Logger: gormx.NewLogger(
        gormx.WithLogLevel(logger.Info),
        gormx.WithSlowThreshold(200*time.Millisecond),
        gormx.WithIgnoreRecordNotFoundError(true),
    ),
})
```

- 默认值与 GORM 默认 logger 对齐：`SlowThreshold=200ms`、`LogLevel=logger.Warn`、
  `IgnoreRecordNotFoundError=false`、`ParameterizedQueries=false`。
- `Trace` 与 GORM 默认 logger 语义一致：Silent 不输出；错误走 `klog.CtxErrorf`，
  慢 SQL（耗时超过 `SlowThreshold` 且阈值非 0）走 `klog.CtxWarnf`，`LogLevel=Info`
  时普通 SQL 走 `klog.CtxInfof`；`fc()` 仅在确实需要输出日志时调用。日志为单行：
  普通 `[1.234ms] [rows:1] SELECT ...`，慢 SQL 前缀 `SLOW SQL >= 200ms `，
  错误为 `<err> ` 前缀；`rows` 为 `-1` 时显示 `-`。
- `Info` / `Warn` / `Error` 同样按 `LogLevel` 过滤并调用 `klog` 的 Ctx 接口，
  GORM 传入的 `ctx` 会透传；使用 `kitexzap` 时日志自动携带 `trace_id` / `span_id`。
- caller 语义：当 `klog` 直接注册 `kitexzap.Logger` 且按项目约定配置
  `zap.AddCaller()` + `zap.AddCallerSkip(3)` 时，logger 会克隆一份并追加 GORM
  内部帧偏移，日志 `caller` 指向发起 SQL 的 DAO 调用行。若 `klog` 被其他日志实现
  或自定义包装层接管，`ctx` 仍会透传，caller 由该实现自身的栈深处理决定。
- `ParameterizedQueries=true` 时实现 `gorm.ParamsFilter`，SQL 保留 `?` 占位符、
  不展开参数。
- `LogMode(level)` 返回独立副本，不修改原 logger。

### cachex

- `QueryCond.Where` / `Args` 由调用方负责参数化，库不会改写 SQL；`Order` 只接受
  `字段 [ASC|DESC]`，字段名必须匹配 `^[A-Za-z_][A-Za-z0-9_]*$`，多字段用切片传入。
- `Update` 是**全量覆盖**：实体零值也会写库；只需要改部分列时用
  `UpdateFields(ctx, id, map[string]any)`。
- 配置了 `Namespace` 时，实体缓存 key 为 `{namespace}:{keyFunc(id)}`。不同实体
  共用同一 `keyFunc` 也不会互相覆盖；修改 `Namespace` 会让旧 key 只能等待 TTL 过期。
- 条件查询缓存带版本号（`{namespace}:query:{version}:{hash}`）。`Create` /
  `Update` / `UpdateFields` / `Delete` 会 `INCR` 版本号，写入后条件查询立即可见。
- `CountCache` 的 TTL 与 key 前缀在构造时确定，不提供运行时修改方法。

### responsex

| 函数 | 使用场景 | 错误码 |
|---|---|---|
| `SendSuccessResponse` | 成功响应 | `0` |
| `SendBindErrorResponse` | 请求绑定失败（JSON 非法、字段类型不符、缺参等） | `10000` + “请求参数不合法” |
| `SendErrResponse` | 业务分支错误 | 业务错误原样透传；RPC/内部错误统一 `10004` + “服务繁忙” |

`BindConfig()` 作为 `server.New` 的 option 传入，让 proto 请求体走 protojson，
64 位整数同时接受字符串和数字。`mw.BearerToken` 从 `Authorization` 头提取令牌，
兼容 `Bearer ` 前缀与裸令牌。

### ipx

默认拓扑是“客户端 → CDN/SLB → nginx → 网关”，nginx 在 `X-Forwarded-For` 末尾
追加一跳，因此 `ipx.Resolve` 取倒数第二项，忽略客户端伪造的前缀。拓扑不同（例如
多一层代理）时用 `ipx.ResolveWithHops(..., trustedProxyHops)` 显式指定可信跳数。

### logx

默认实现直接转发给 `klog.DefaultLogger()`，日志里的 `file:line` 与直接调用
`klog.Infof` 一致。切换日志实现时优先配置 klog（`klog.SetLogger` /
`klog.SetOutput`）；`logx.SetDefault` 用于整体替换为自定义 `Logger`，该实现
需要自行处理包装层带来的调用栈深度差异。

### hertz/mw

- `NewCORS(allowOrigins)`：传空切片等价于 `["*"]`；通配来源时自动关闭
  `AllowCredentials`，避免浏览器的非法组合。来源白名单明确时才允许携带凭证。
- `NewAccessLog()` 默认记录 `platform` / `deviceId` / `appVersion`；
  `NewAccessLogWithOptions([]string{...}, ...)` 可替换为任意请求头。
  两个构造函数都支持 `WithMaxResponseBodyLogSize(size)` 调整响应体日志上限
  （默认 512 字节，非正值保持默认值）。
- 访问日志与 `mw.ClientIP` 共用 `ipx` 的解析结果，业务层拿到的 IP 与日志一致。

## 开发

```bash
make test          # 两个模块的单元测试
make test-race     # 竞态检测
make vet           # go vet
make lint          # golangci-lint（固定版本，两个模块）
make check-boundary # 校验核心库未引入 Hertz
make tidy          # 同步核心库 go.mod；hertz 待核心库发版后单独 tidy
```

`hertz/go.mod` 按发布版本 `v0.3.0` 引用核心库，不含 `replace`。本地开发由
`go.work` 的 workspace `replace` 指回当前工作树，因此构建与测试不依赖已发布
版本；但 `go mod tidy` 不做 workspace 替换，需等 `v0.3.0` tag 推送后在
`hertz/` 目录单独执行 `go mod tidy`。

Kafka 集成测试在本地 broker 不可达时自动跳过；IP 归属地测试需要设置
`CWGOKIT_IP2REGION_DB` 指向 `ip2region_v4.xdb`；outbox 的 MySQL 行锁用例需要
`-tags=integration` 并设置 `CWGOKIT_MYSQL_DSN`。
