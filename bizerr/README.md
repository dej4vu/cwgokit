# bizerr

跨服务通用的业务错误码，以及把错误码搬到 Kitex 链路上的适配层。

本包不定义业务错误码：业务码留在各业务仓库的 IDL 里。只要底层类型是 `int32`
（即 `~int32`），就能作为 `New`、`NewWithExtra`、`Is` 的码值参数；如果这个
枚举还要直接作为 `error` 返回并被 Kitex 识别为业务错误，则需实现
`kerrors.BizStatusErrorIface`。

## 职责边界

| 放在本包 | 不放在本包 |
|---|---|
| 跨服务通用的码：参数错误、限流、服务内部错误、超时、记录不存在/已存在 | 业务语义的错误码（各业务仓库的 IDL） |
| 把错误码包装成 Kitex 业务错误的构造器 | HTTP 状态码与响应信封（`hertz/responsex`） |
| 从错误链里提取错误码的辅助函数 | 日志级别与告警策略（由业务或网关决定） |

依赖只有 `github.com/cloudwego/kitex/pkg/kerrors`，不引入任何业务代码。

## 两种角色

`bizerr` 里有两个容易混淆的概念，先分清楚再谈接口：

| 角色 | 具体类型 | 用途 |
|---|---|---|
| 码值 | `bizerr.Code`（`int32` 底层） | 进程内比较、作为常量使用、直接 `return` |
| 线上错误 | `*kerrors.GRPCBizStatusError` | 跨进程传输，携带 code / message / extra |

`Code` 是"错误码本身"，`New` 构造的是"可传输的错误对象"。两者实现了不同的
接口集合，这是下面所有差异的根源。

## 实现了 Kitex 哪些接口

| 类型 | `error` | `kerrors.BizStatusErrorIface` | `kerrors.GRPCStatusIface` |
|---|---|---|---|
| `bizerr.Code` | ✅ | ✅ | ❌ |
| `*kerrors.GRPCBizStatusError`（`New` / `NewWithExtra` 的返回值） | ✅ | ✅ | ✅ |
| `*kerrors.BizStatusError`（Kitex 的 `NewBizStatusError`） | ✅ | ✅ | ❌ |

两个 Kitex 接口的方法集：

```go
// kerrors.BizStatusErrorIface：业务码的载体
type BizStatusErrorIface interface {
	BizStatusCode() int32
	BizMessage() string
	BizExtra() map[string]string
	Error() string
}

// kerrors.GRPCStatusIface：可选增强，用于自定义 gRPC status 与 Details
type GRPCStatusIface interface {
	GRPCStatus() *status.Status
	SetGRPCStatus(*status.Status)
}
```

这里的 `status` 与 `codes` 均指 Kitex 自带的
`pkg/remote/trans/nphttp2/status` 与 `.../codes`，**不是**
`google.golang.org/grpc/status`：两者类型不同，混用无法编译。

对应到本包：

- `Code` 的 `BizExtra()` 固定返回 `nil`；`Error()` 返回默认文案。
- `New` / `NewWithExtra` 返回的是 `kerrors.NewGRPCBizStatusError` /
  `...WithExtra` 构造的 `*GRPCBizStatusError`，因此**两个接口都实现**。
- `New` 的返回类型是 `error`，想调用 `SetGRPCStatus` 需要先做类型断言。
- 传输层实际只断言 `GRPCStatus() *status.Status`（`nphttp2/status.Iface`），
  `GRPCStatusIface` 是它的超集，实现了后者即可被 Kitex 识别。

## 跨进程时发生了什么

以 gRPC 传输为例（`clientsuite` 默认 `transport.GRPC`，`serversuite` 配置了
HTTP2 meta handler，服务端按连接前缀自动识别协议）：

1. handler 返回 `error`。
2. Kitex 服务端用 `kerrors.FromBizStatusError`（内部 `errors.As`）判断它是否
   实现 `BizStatusErrorIface`；是则记录到 `RPCInfo.Invocation()` 并返回 `nil`，
   不再当作普通错误。
3. 传输层决定 `grpc-status`：实现 `GRPCStatusIface` 就取它的 `GRPCStatus()`，
   否则用 `codes.Internal` + `BizMessage()`。
4. 写 trailer：`grpc-status`、`grpc-message`、`biz-status`，以及 `BizExtra()`
   非空时的 `biz-extra`（JSON）；`GRPCStatus().Proto().Details` 非空时再写
   `grpc-status-details-bin`。
5. 客户端读到 `biz-status` 后还原成 `*GRPCBizStatusError`，业务码与 extra 都能取回。

三条结论：

- **业务码过线靠 `biz-status`，不靠 `grpc-status`。** 所以裸 `Code` 直接返回也能
  被下游识别，只是 gRPC 层状态固定为 `Internal`、且没有 extra。
- 跨进程后类型信息不保留：客户端拿到的永远是 `*GRPCBizStatusError`。判断错误
  必须按**码值**，不要按具体类型断言。
- 走 TTHeader 时是另一套（`biz-status` / `biz-message` / `biz-extra` 元信息），
  需要配置对应的 TTHeader meta handler；本库默认路径不需要额外处理。

## 用法

### 服务端

```go
// 通用码：默认文案
return nil, bizerr.New(bizerr.Params)

// 通用码：自定义文案
return nil, bizerr.New(bizerr.Params, "手机号格式不正确")

// 业务枚举（来自项目自己的 IDL）：不传 message 时取枚举自己的 BizMessage()
return nil, bizerr.New(pb.ErrCode_UserTokenInvalid)

// 业务枚举：自定义文案
return nil, bizerr.New(pb.ErrCode_UserTokenInvalid, "登录状态无效")

// 需要携带结构化信息
return nil, bizerr.NewWithExtra(bizerr.TooManyRequest,
	map[string]string{"retry_after_seconds": "3"})

// 没有任何附加信息时，也可以直接返回码值
return nil, bizerr.RecordNotFound
```

### 客户端

```go
// 按数值判断，可跨类型、可穿透 %w 包装
if bizerr.Is(err, bizerr.RecordNotFound) { ... }
if bizerr.Is(err, pb.ErrCode_UserTokenInvalid) { ... }

// 取出码值与文案
code, msg, ok := bizerr.From(err)
if !ok {
	// 不是业务错误：超时、连接失败、服务内部错误等
}
```

### 网关

`hertz/responsex.SendErrResponse` 用同一套判断：业务错误原样透传 `code` 与
`msg`，其余错误统一返回 `ServiceErr` + "服务繁忙"。

### 自定义 gRPC status

默认 status 是 `codes.Internal`。需要改 gRPC 状态码或附加 `status.Details` 时：

```go
import (
	"github.com/cloudwego/kitex/pkg/kerrors"
	kcodes "github.com/cloudwego/kitex/pkg/remote/trans/nphttp2/codes"
	kstatus "github.com/cloudwego/kitex/pkg/remote/trans/nphttp2/status"
)

err := bizerr.New(bizerr.Params, "bad request")
if gs, ok := err.(kerrors.GRPCStatusIface); ok {
	st := kstatus.New(kcodes.InvalidArgument, "bad request")
	st, _ = st.WithDetails(detailMsg)
	gs.SetGRPCStatus(st)
}
return nil, err
```

只有 `New` / `NewWithExtra` 的返回值支持这么做；裸 `Code` 不支持。

## 常见陷阱

1. **`errors.Is` 不能用来比较 `New` 的返回值。** `New` 返回的是
   `*GRPCBizStatusError`，与 `Code` 不相等；应统一使用 `bizerr.Is`。
   `errors.Is` 只对裸 `Code`（含 `Code` 的 `%w` 包装）成立。
2. **业务枚举省略 message 时需要实现 `BizMessage()`。** `New` 先对原始码值做
   `interface{ BizMessage() string }` 断言；未实现时才回退本包文案，未知码会
   得到 `Code(<n>)`。RPC 侧 `errno.Err` 的 `BizMessage()` 返回枚举名；需要
   用户可读的默认文案时，应在该枚举的实现里补上映射。
3. **不要用 `New(bizerr.Success)` 表示成功。** 它会构造一个 code=0 的真实错误，
   下游 `From` 返回 `ok=true`，但调用链已经把它当失败处理。
4. **包装必须用 `%w`。** `fmt.Errorf("dao: %v", err)` 会切断错误链，
   `Is` 与 `From` 都会失败。
5. **`Code` 没有 extra。** 需要 extra 就必须走 `NewWithExtra`。
6. **extra 目前不过网关。** `responsex` 只透传 code 与 message，网关要回传
   extra 需要扩展信封。
7. **gRPC 状态默认是 `Internal`。** 想在 gRPC 层区分 `InvalidArgument` 等，
   必须显式 `SetGRPCStatus`。
8. **`status` / `codes` 不能从 grpc-go 导入。** Kitex 的
   `nphttp2/status.Status` 与 `google.golang.org/grpc/status.Status` 是不同类型，
   `SetGRPCStatus` 只接受前者。

## 与其它包的关系

| 包 | 关系 |
|---|---|
| `gormx` | `WrapNotFound` 把 `gorm.ErrRecordNotFound` 转成 `bizerr.RecordNotFound` |
| `hertz/responsex` | 把业务错误转成统一响应信封（code + msg） |
| `serversuite` | 日志中间件通过 `logx.FormatRPCPayload` 记录响应，不改变错误本身 |
