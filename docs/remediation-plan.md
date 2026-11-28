# cwgokit 整改计划

创建日期：2026-11-28
基线：仓库首次提交前的工作树；`go test ./...`（含 `-race`）、`go vet`、`gofmt`、`make check-boundary` 全部通过。
范围：核心库 `github.com/dej4vu/cwgokit` 与网关库 `github.com/dej4vu/cwgokit/hertz`。
定位约束：本库不绑定具体业务，由 tuban 抽取而来；整改方向是**去掉业务形状残留、补齐通用库应有的安全边界**，不新增业务能力。

## 阅读方式

- 编号 `T01–T25`，括号内 `#n` 对应评估报告中的问题编号。
- 路径相对仓库根目录。
- 每项包含：位置、改动、验收标准。验收标准可直接转成测试或 PR 检查项。
- 优先级：
  - **P0** 正确性 / 安全，发布阻塞
  - **P1** 设计隐患，v0.1.0 前完成
  - **P2** 工程化与文档，发布前完成
  - **P3** 小修，可并入相邻 commit

## 总览

| 编号 | 优先级 | 包 | 任务 | 类型 |
|---|---|---|---|---|
| T00 | 准备 | — | 建立基线提交 | 流程 |
| T01 | P0 | cachex | `Order` 注入防护 | 安全 |
| T02 | P0 | logx | list / map 敏感字段脱敏 | 安全 |
| T03 | P0 | serversuite | 配置中心节点接入，去环境变量硬编码 | 正确性 |
| T04 | P0 | logx | UTF-8 安全截断 | 正确性 |
| T05 | P0 | cachex | `Update` 零值语义 | 正确性 |
| T06 | P0 | hertz/responsex | 非业务错误码与文案矛盾 | 正确性 |
| T07 | P1 | ratelimit, redislock | 去全局单例 | 设计 |
| T08 | P1 | hertz/mw | 访问日志 IP 与 `ipx` 对齐 | 设计 |
| T09 | P1 | ipx | 可信代理跳数可配 | 设计 |
| T10 | P1 | hertz/mw | CORS 收紧 | 安全 |
| T11 | P1 | cachex | 实体缓存 key 纳入 Namespace | 设计 |
| T12 | P1 | cachex | `CountCache` 并发安全 | 正确性 |
| T13 | P1 | cachex | 条件查询缓存一致性 | 设计 |
| T14 | P1 | serversuite | 清理注释代码、修正命名 | 清理 |
| T15 | P2 | serversuite, clientsuite | 补零覆盖包测试 | 测试 |
| T16 | P2 | logx 及各包 | 日志接口解耦 | 重构 |
| T17 | P2 | cachex | 拆分大文件、抽重复代码 | 重构 |
| T18 | P2 | — | Lint 接入 | 工程化 |
| T19 | P2 | — | 发布准备：tag、去 replace | 发布 |
| T20 | P2 | — | 文档补全 | 文档 |
| T21–T25 | P3 | 多处 | 小修 | 清理 |

## 准备

### T00 建立基线提交

仓库当前 0 次提交。先把现有代码原样提交作为基线，之后每组整改独立 commit，不混入无关改动，方便 diff 与回滚。

验收：`git log` 有一个仅含现有文件的基线提交；后续每个 T 项都能单独 `git revert`。

## P0 正确性与安全

预计工作量：约 1 天。全部为发布阻塞项。

### T01 `Order` 注入防护（#1）

- 位置：`cachex/cachex.go:366`（`buildQueryKey`）、`cachex/cachex.go:314-321`（`FindByCondition` 拼 SQL）
- 问题：`QueryCond.Where` 与 `Order` 原样拼进 SQL，`Order` 完全无校验。调用方一旦把用户输入映射进排序字段（常见需求），就是 SQL 注入。
- 复现：`Order: "id; DROP TABLE probe_users--"` 返回 `err=nil`，表被清空。
- 改动：
  - `Order` 只接受 `字段 [ASC|DESC]`，字段名须匹配 `^[A-Za-z_][A-Za-z0-9_]*$`；多字段改为 `[]string`。
  - 或在 `CacheConfig` 增加 `OrderFields []string` 白名单，`FindByCondition` 校验字段在白名单内。
  - `Where` 保持调用方负责参数化，README 明示。
- 验收：
  - `Order: "id; DROP TABLE x--"` 返回错误且表完好。
  - 新增 `TestFindByCondition_RejectsUnsafeOrder`。
  - 现有通过合法 `Order` 的测试不受影响。

### T02 list / map 敏感字段脱敏（#2）

- 位置：`logx/payload.go:85-114`（`redactProtoFields`）
- 问题：只处理 `StringKind` 的 singular 字段。`repeated string tokens` / `map<string,string>` 类型的敏感字段不 panic、不脱敏，明文落日志。
- 复现：`repeated string tokens` 输出 `{"tokens":["secret-token-1","secret-token-2"]}`。
- 改动：
  - `IsList()` 且 `StringKind` 的字段：整列置 `***`。
  - `IsMap()` 且 value 为 string 的字段：所有 value 置 `***`。
  - 保留"不修改原消息"的语义（已在 clone 上操作）。
- 验收：
  - `repeated string tokens` 输出 `["***","***"]`。
  - 新增 `TestFormatRPCPayloadRedactsRepeatedAndMapFields`，覆盖 list 与 map 两种。
  - 原消息字段值不变。

### T03 配置中心节点接入，去环境变量硬编码（#3、#7）

- 位置：`serversuite/server.go:67-76`
- 问题：读取了 `CONFIG_CENTER_NODES` 却从未使用，`etcd.NewClient(etcd.Options{})` 落到上游硬编码的默认节点。非默认环境下静默连错节点；`klog.Error` 后继续启动，服务带着"没有配置中心"的状态运行。另外，读环境变量是 tuban 的部署约定，不该固化在通用库里。
- 改动：
  - `CommonServerSuite` 新增 `ConfigCenterNodes []string`。
  - `Options()` 改为 `([]server.Option, error)`；`etcd.NewClient` 传入节点，失败返回 error。
  - 删除库内 `os.Getenv`；README 说明由业务决定从哪读配置。
  - `clientsuite` 如有类似模式一并处理。
- 验收：
  - 无节点时不启用配置中心，`Options()` 不报错。
  - 有节点时 `etcd.NewClient` 收到正确 `Node`（可用接口打桩或集成测试验证）。
  - `go vet` 干净，`serversuite` 不再 import `os`。

### T04 UTF-8 安全截断（#4）

- 位置：`logx/payload.go:131-137`（`truncateRPCPayload`）
- 问题：按 `len` 硬切字节，不处理 UTF-8 边界；中文 payload 截断后产生非法字节，日志收集器会拒收或乱码。`logx/json.go:81` 的 `truncateJSONLog` 做对了，两处不一致。
- 改动：抽 `truncateUTF8(s string, n int) string`，复用 `utf8.RuneStart` 逻辑，`truncateRPCPayload` 与 `truncateJSONLog` 共用。
- 验收：`strings.Repeat("中", 2000)` 截断后 `utf8.ValidString` 为 true；两处截断行为一致。

### T05 `Update` 零值语义（#5）

- 位置：`cachex/cachex.go:591-610`
- 问题：用 `Updates(entity)`，零值字段不更新（GORM 语义）。对"通用缓存仓库"来说调用方一定会踩。
- 复现：`Update(ctx, 1, &User{Name: ""})` 后 DB 仍是 `"original"`。
- 改动：
  - `Update` 改用 `Save`（全量覆盖，符合"entity 即真相"）。
  - 新增 `UpdateFields(ctx, id, map[string]any)` 供局部更新。
  - `RefCachedRepository.Update` 同步修改。
- 验收：`Update(Name: "")` 后 DB 为 `""`；更新后实体缓存失效。

### T06 非业务错误码与文案矛盾

- 位置：`hertz/responsex/response.go:44`
- 问题：非 biz 错误统一回 `bizerr.Params`（参数错误码）配"服务繁忙"文案。前端按码判断会被误导。
- 改动：非 biz 错误改用 `bizerr.ServiceErr` + `busyMessage`；`Params` 只用于绑定失败（`SendBindErrorResponse`）。
- 验收：`SendErrResponse(errors.New("timeout"))` 输出 `code:10004`；更新 `response_test.go`。

## P1 设计隐患

预计工作量：约 2–3 天。

### T07 去全局单例（#6）

- 位置：`ratelimit/ratelimit.go:12-19`、`redislock/redislock.go:13-22`
- 问题：`ratelimit.Limiter`、`redislock.Locker` 是包级变量，`Init*` 用 `sync.Once` 只生效一次。无法在测试里换 client、无法多 Redis 实例、未初始化时直接 panic。两包零测试。
- 改动：
  - 改为 `ratelimit.NewLimiter(rdb) *Limiter`、`redislock.NewLocker(rdb) *Locker`，方法挂实例。
  - 未发布，可直接删除 `InitLimiter` / `Limiter` / `InitLocker` / `Locker`。
- 验收：两包新增单测（`miniredis` 已是依赖），覆盖率 >70%；nil 解引用不再可能。

### T08 访问日志 IP 与 `ipx` 对齐（#8）

- 位置：`hertz/mw/accesslog.go:69`
- 问题：`accessLog()` 用 `c.ClientIP()`（Hertz 默认实现），而本库专门写了 `ipx.Resolve`。`mw.ClientIP` 存在但没有任何地方把它接到 `SetClientIPFunc`，访问日志与业务层拿到的 IP 可能不一致，`ipLocation` 也会跟着错。
- 改动：`accessLog()` 用 `ClientIP(c)` 替换 `c.ClientIP()`。
- 验收：`accesslog_test` 增加伪造 XFF 前缀用例，日志 `ip=` 为倒数第二跳。

### T09 `ipx` 可信跳数可配（#9）

- 位置：`ipx/clientip.go:16`
- 问题：`edgeAppendedHops = 1` 是"nginx 追加一跳"的部署拓扑假设，换拓扑必须改库。
- 改动：新增 `ResolveWithHops(forwardedFor, realIP, remoteAddr string, trustedProxyHops int) string`，`Resolve` 调它传 1。
- 验收：表驱动用例覆盖 hops = 0 / 1 / 2。

### T10 CORS 收紧（#10）

- 位置：`hertz/mw/cors.go:11`
- 问题：`AllowOrigins: *` + `AllowCredentials: true` 是 CORS 反模式，浏览器会拒绝带凭证的通配来源。`cors.go` 是 `mw` 里唯一没有测试的文件。
- 改动：`NewCORS(allowOrigins []string)`，有凭证时禁用通配；或保留无参版本但去掉 `AllowCredentials`。
- 验收：新增 `cors_test.go` 断言预检响应头。

### T11 实体缓存 key 纳入 Namespace（#11）

- 位置：`cachex/cachex.go:114`
- 问题：`Namespace` 只用于 `query:` 前缀，实体 key 完全由调用方的 `keyFunc` 决定。两个实体 `keyFunc` 写得一样就互相覆盖。
- 改动：构造时 `keyFunc = Namespace + ":" + rawKeyFunc`；query key 已有 ns。
- 验收：同 `keyFunc`、不同 Namespace 的仓库互不命中。
- 注意：缓存 key 的 breaking 变更，旧 key 靠 TTL（10m）自然过期；需在 README 说明。

### T12 `CountCache` 并发安全（#12）

- 位置：`cachex/count_cache.go:168-180`
- 问题：`SetTTL` / `SetKeyPrefix` 无锁写字段，`GetOrCompute` 在 singleflight 里读，并发调用是 data race。
- 改动：删除 `SetTTL` / `SetKeyPrefix`（构造时定死），或改 `atomic`。
- 验收：`-race` 下并发 Get + Set 不报 race。

### T13 条件查询缓存一致性（#13）

- 位置：`cachex/cachex.go:296-341`
- 问题：`FindByCondition` 缓存 ID 列表，但 `Create/Update/Delete` 只失效实体 key，不失效 `query:*`。新写入记录在条件查询里 10 分钟不可见，且没有文档提示。
- 改动：query key 加版本号 `ns:query:{ver}:hash`；写操作后 `INCR ns:query:ver`，一次 INCR 让全部条件缓存失效。
- 验收：`FindByCondition` → `Create` → `FindByCondition` 能看到新记录。

### T14 `serversuite` 清理

- 位置：`serversuite/server.go:33, 54-55, 86, 93, 99`
- 改动：
  - `LogginMiddleware` → `LoggingMiddleware`（导出名，趁未发布改）。
  - 删除第 33、86、93 行注释代码（`provider`、`prometheus`）。
  - 核对 `retry.WithMaxAttemptTimes(0)` 的真实语义，修正注释或参数。
- 验收：编译通过，`go vet` 干净。

## P2 工程化

预计工作量：约 3–4 天，v0.1.0 前完成。

### T15 补零覆盖包测试（#14）

- 范围：`serversuite`（unary / stream recv / send 三个日志中间件，可用 `endpoint.Endpoint` 直接测，不需要真 Kitex server）；`clientsuite`（Options 非空与超时值）。
- 验收：`go test -cover` 中不再有 0% 的包（`handler` / `message` 这类纯类型包除外）。

### T16 日志接口解耦（#15）

- 问题：核心库 13 个文件依赖 `cloudwego/kitex/pkg/klog`，连 `cachex`、`ratelimit`、`redislock` 这种与 RPC 无关的包也拉 Kitex。
- 改动：`logx` 定义 `Logger` 接口 + `SetDefault`，默认实现桥接 `klog`；`cachex` / `ratelimit` / `redislock` / `kq` 改走 `logx`。
- 验收：核心库直接 import `kitex/pkg/klog` 的文件从 13 个降到 ≤4（`clientsuite` / `serversuite` / `bizerr` / `kq/logger.go` 桥接层）。

### T17 `cachex` 拆分（#16）

- 问题：`cachex.go` 1189 行，MGET 分批 + 反序列化 + 回填的循环在 `loadSingleBatch`、`getChildrenByIDs`、`FindListByRefIDs` 写了三遍；`RefCachedRepository.Create/Update/Delete` 是 `BaseCachedRepository` 的复制粘贴再加一段。
- 改动：拆为 `repo.go` / `loader.go` / `ref.go` / `query.go`；抽 `mgetAndDecode` 复用三处 MGET 循环。纯重构，测试不动。
- 验收：`go test ./cachex/` 全绿且覆盖率不下降；`gofmt` 无差异。

### T18 Lint 接入（#17）

- 改动：`make lint` 用 `go run` 固定版本的 golangci-lint，启用 `errcheck / govet / staticcheck / gosec / revive`；CI 同步。
- 验收：`make lint` 在当前代码上报出 T01（G201）；T01 修复后 lint 通过。
- 备注：本机 staticcheck 版本过旧不兼容 Go 1.27，必须用 `go run` 固定版本。

### T19 发布准备（#18）

- 改动：
  - 打 `v0.1.0` tag。
  - `hertz/go.mod` 去掉 `replace`，`require` 指向核心库真实 tag。
  - README 更新引用方式，说明两 module 版本同步规则。
- 验收：在干净环境下 `go get github.com/dej4vu/cwgokit@v0.1.0` 与 `github.com/dej4vu/cwgokit/hertz@v0.1.0` 均可拉取并编译。

### T20 文档补全（#19）

- 新增 `queue/kq/README.md`：停机语义、DLQ 信封 v2 格式、`Permanent` 用法、`Processors` 取舍。
- 根 README 补：
  - `responsex` 三个 `Send*Response` 的对应场景（绑定失败 / RPC 失败 / 成功）。
  - `BearerToken`。
  - `ipx` 的拓扑假设（T09 完成后改为说明 `ResolveWithHops`）。
  - `cachex` 的 `Where` 参数化责任与 `Update` 全量覆盖语义（T05 完成后）。
- 验收：README 包列表与实际导出符号一一对应。

## P3 小修

可并入相邻 P0 / P1 的 commit。

### T21 包注释名称不一致

- `bizerr/bizerr.go:1`：包注释 `cwkit` → `cwgokit`。

### T22 注释事实错误

- `gormx/pool.go:37`：MySQL 默认 `wait_timeout` 是 28800s（8 小时），不是 10 分钟；10 分钟是业务经验值。修正注释。

### T23 `searchers` 可配

- `iplocator/iplocator.go:20`：`searchers = 20` 是按 tuban 网关并发拍的数字。改为 `Init(dbPath string, searchers int)` 或 option，默认 20。

### T24 访问日志扩展头可配

- `hertz/mw/accesslog.go:86-88`：硬编码 `platform` / `deviceId` / `appVersion` 是 App 客户端约定，纯 Web 或 B 端网关日志里永远为空。改为 `NewAccessLogWithOptions(ExtraHeaders []string)`，无参版本保持现有行为。

### T25 kq 配置类型与日志级别

- `queue/kq/config.go:100`：`MaxWait int`（秒）→ `time.Duration`，与其他时间字段一致（breaking，趁未发布改）。
- `queue/kq/pusher.go:242`：每次 `write` 成功都 `klog.Infof`，高吞吐下是日志放大器，降为 `Debugf`。

## 执行顺序

1. **T00** 基线提交。
2. **P0**（T01–T06）：每项一个 commit，约半天可完成并自测。
3. **P1**（T07–T14）。
4. **P3**（T21–T25）并入相邻 commit。
5. **P2**（T15–T20），最后 T19 打 tag。

总量约 1 周。T11、T14、T25 涉及重命名或类型变更，是 breaking change，全部在打 tag 前做掉成本最低。

## 进度

| 编号 | 状态 | 备注 |
|---|---|---|
| T00 | 已完成 | 基线提交 `4ea0aab` |
| T01 | 已完成 | `Order` 改为 `[]string` 并做字段/方向校验；新增注入用例 |
| T02 | 已完成 | repeated string 与 map<string,string> 脱敏；兼容复数敏感字段名 |
| T03 | 已完成 | `ConfigCenterNodes` 显式传入；`Options()` 返回 error；删除库内 `os.Getenv` |
| T04 | 已完成 | `truncateUTF8` 统一两处截断；新增 UTF-8 用例 |
| T05 | 已完成 | `Update` 全量覆盖（`Select("*")` + `Omit("id")`）；新增 `UpdateFields` |
| T06 | 已完成 | 非业务错误改为 `ServiceErr`（10004） |
| T07 | 已完成 | 改为 `NewLimiter` / `NewLocker` 实例 API；两包覆盖率 100% |
| T08 | 已完成 | 访问日志改用 `mw.ClientIP`；新增伪造 XFF 用例 |
| T09 | 已完成 | 新增 `ResolveWithHops`；覆盖 hops 0/1/2 |
| T10 | 已完成 | `NewCORS(allowOrigins)`；通配来源关闭凭证；新增 CORS 测试 |
| T11 | 已完成 | 实体 key 加 `Namespace` 前缀；新增隔离用例 |
| T12 | 已完成 | 删除运行时 setter；`-race` 通过 |
| T13 | 已完成 | 条件查询加版本号，写操作 `INCR`；新增写入后可见性用例 |
| T14 | 已完成 | `LoggingMiddleware` 重命名；清理注释代码；确认 0=无限重试 |
| T15 | 已完成 | serversuite 94.1%、clientsuite 75.0% |
| T16 | 已完成 | core 仅 `logx/logger.go`、`serversuite/server.go` 直接依赖 klog |
| T17 | 已完成 | 拆为 `cachex.go` / `repo.go` / `loader.go` / `query.go` / `ref.go`，抽出 `mgetValues` |
| T18 | 已完成 | `make lint`（golangci-lint v2.15.0）+ GitHub Actions |
| T19 | 部分完成 | 已去 `hertz/go.mod` replace、README 改为 tag 引用；本地用 `go.work` 定向，`make tidy` 只同步核心库；打 tag 与远端拉取验证待发布 |
| T20 | 已完成 | 新增 `queue/kq/README.md`；根 README 补 responsex / BearerToken / ipx / cachex |
| T21 | 已完成 | 包注释 `cwkit` → `cwgokit` |
| T22 | 已完成 | 修正 MySQL `wait_timeout` 注释 |
| T23 | 已完成 | 新增 `InitWithSearchers`，`Init` 保持默认 20 |
| T24 | 已完成 | 新增 `NewAccessLogWithOptions`，无参版本行为不变 |
| T25 | 已完成 | `MaxWait` 改为 `time.Duration`；写入成功日志降为 Debug |

## 终验记录

验收日期：2026-11-28
验收提交：`17449af`（基线 `4ea0aab`）

### 门禁

| 检查项 | 结果 |
|---|---|
| `make test-race`（两个 module） | 通过 |
| `make vet` | 通过 |
| `make check-boundary` | 通过 |
| `make lint`（golangci-lint v2.15.0，errcheck/govet/staticcheck/gosec/revive） | 两模块均 0 issues |
| `gofmt -l .` | 无差异 |
| `git diff --check` | 通过 |
| 工作树 | 干净 |

### 覆盖率变化

| 包 | 整改前 | 整改后 |
|---|---|---|
| ratelimit | 0% | 100% |
| redislock | 0% | 100% |
| serversuite | 0% | 94.1% |
| clientsuite | 0% | 75.0% |
| hertz/mw | 84.2% | 90.0% |
| cachex | 84.7% | 84.4%（拆分后统计口径变化） |

核心库直接依赖 `kitex/pkg/klog` 的非测试文件：13 → 2（`logx/logger.go`、`serversuite/server.go`）。

### 行为级复核（独立探针，`-race`）

- T01：`Order` 为 `id; DROP TABLE ...`、`id, name`、`id DESC --`、`(select 1)` 均返回错误，表与数据完好。
- T13：`FindByCondition` → `Create` → `FindByCondition` 立即可见新记录；仓库内 `TestFindByCondition_InvalidatedByWrites` 覆盖 Create / Update / Delete 三条路径。
- 额外修复：`FindByID` 预热 not-found 哨兵后 `Create` 同 ID，再次 `FindByID` 能读到新记录。

### 遗留

- T19 发布步骤未执行：仓库当前无 remote。待添加远端后依次：推送 `main` → 打 `v0.1.0` 与 `hertz/v0.1.0`（同一提交）→ 推送 tag → 在 `hertz/` 执行 `go mod tidy` → 干净环境 `go get` 两个 module 并编译验证。
