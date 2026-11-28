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
| `errno` | 通用业务错误码与 Kitex BizStatusError 辅助函数 |
| `gormx` | GORM 连接池与 not-found 语义转换 |
| `iplocator` | 基于 ip2region 离线库的 IP 归属地解析 |
| `ipx` | 客户端 IP 解析与规范化（X-Forwarded-For / X-Real-IP） |
| `logx` | 日志接口与结构化 payload 脱敏 |
| `queue/kq` | Kafka 消费者/生产者封装（重试、退避、DLQ、幂等、错误落库） |
| `ratelimit` | 基于 Redis 的限流 |
| `redislock` | 基于 Redis 的分布式锁 |
| `serversuite` | Kitex 服务端公共套件（注册中心、配置中心、tracing、日志中间件） |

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

`errno` 只定义跨服务通用的错误码（参数错误、服务内部错误、记录不存在等），
业务错误码继续留在业务仓库的 IDL 中。任何以 `int32` 为底层类型、并实现
`kerrors.BizStatusErrorIface` 的枚举都可以直接与 `errno` 协作：

```go
// 通用码
return nil, errno.New(errno.Params)
return nil, errno.New(errno.Params, "手机号格式不正确")

// 业务枚举（来自项目自己的 IDL 生成代码）
return nil, errno.New(errno.Err_UserTokenInvalid, "登录状态无效")

// 判断错误码：按数值比较，可以跨类型
if errno.Is(err, errno.RecordNotFound) { ... }

// 提取业务错误码与文案
code, msg, ok := errno.From(err)
```

`gormx.WrapNotFound` 返回 `errno.RecordNotFound`，网关可直接透传该业务错误。

## 使用

仓库发布前，业务工程用 `replace` 指向本地路径：

```go
require github.com/dej4vu/cwgokit v0.0.0-00010101000000-000000000000

replace github.com/dej4vu/cwgokit => ../cwgokit
```

网关工程额外引入 `github.com/dej4vu/cwgokit/hertz`，并把它 replace 到
`../cwgokit/hertz`。

## 开发

```bash
make test          # 两个模块的单元测试
make test-race     # 竞态检测
make vet           # go vet
make check-boundary # 校验核心库未引入 Hertz
make tidy          # 同步两个模块的 go.mod
```

Kafka 集成测试在本地 broker 不可达时自动跳过；IP 归属地测试需要设置
`CWGOKIT_IP2REGION_DB` 指向 `ip2region_v4.xdb`。
