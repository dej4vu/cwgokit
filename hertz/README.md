# cwgokit/hertz

Hertz 网关公共包，与核心库 `github.com/dej4vu/cwgokit` 分属两个 module：
核心库服务于 Kitex RPC 且禁止引入 Hertz，凡是依赖 Hertz 或 HTTP wire 语义的
公共代码都放在这里。

| 包 | 内容 |
|---|---|
| `pbjson` | protobuf JSON 编解码、响应信封拼接、SSE 事件编码 |
| `responsex` | 统一响应信封、请求绑定配置（protojson）、错误分类 |
| `mw` | 客户端 IP、请求 ID、访问日志、CORS 中间件 |

网关自己的 `conf` 包保留在各网关工程：`hz` 生成的 `main.go` 模板依赖
`<project>/app/<gw>/conf` 路径，抽到公共库会导致重新生成代码失败。
