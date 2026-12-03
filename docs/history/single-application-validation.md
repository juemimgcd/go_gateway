# Go Gateway 验证记录

## 发布状态

2026-12-03。基线 `0fef9e1cf2e95ba9e4925e3afc0d96e58d19762b`，开始时工作区干净。以下结果来自基线上未提交的整改工作区。使用本机回环 HTTP、模拟凭证及独立的 PostgreSQL 17.11。T14 真实供应商验收为 **BLOCKED / NOT RUN**，尚未发布 v1.0。

## 审查后的六项回归（2026-12-03）

| 行为 | 本轮验证 |
| --- | --- |
| Theta 工具执行 | 隔离副本通过 `bun run check` 和 19 项 Bun 测试。流中多出或缺少调用、重复 ID、名称或参数与终态不一致都会被拒绝。只改变 JSON 字段顺序仍可正常返回。交付补丁在原 Theta 基线通过 `git apply --check`。 |
| OAuth 刷新 | 模拟令牌轮换后使原子保存失败。两个并发请求合计只刷新一次，重建 Server 后，共用该凭据的两个渠道产生零次模型尝试，独立凭据的备用渠道仍可完成请求。模拟设备登录后原渠道恢复。成功状态码但令牌内容缺失也会保留恢复标记。 |
| 上游与下游错误 | 模拟先收到 401、403、429 或 503，再取消客户端或触发下游写超时。调用记录保留下游结果、上游错误分类和原始状态码；渠道分别停用、冷却或增加失败计数。 |
| Chat 普通响应 | 通过真实 HTTP 转发路径验证缺失 message、缺失工具调用和残缺参数返回 502。正常工具、文本、拒答和内容过滤按各自终态返回。 |
| 只读数据库查询 | 请求详情、用量和 run 汇总分别验证取消、查询超时、查询故障、表结构错误和恢复。成功读取可解除查询故障，仍保留已有的写入故障。 |
| 渠道告警 | 采集指标覆盖配置停用、凭据拒绝、熔断、限流和可用状态。本机 `promtool test rules` 输入两个持续不可用的渠道，六分钟时只有配置启用的渠道触发告警。 |

网关全量 race 测试连接独立 PostgreSQL 17，29 个顶层测试通过，数据库用例实际执行。四项时序与指标测试重复 20 次通过。`go vet`、本机及 Docker 构建、示例配置检查通过。验收范围为本机和模拟供应商。

## 自动化核验

| 范围 | 实际运行与结果 |
| --- | --- |
| Go 工程 | macOS arm64 Go 1.27.4。`gofmt -l cmd internal migrations` 无输出，`go vet ./...`、`go build -o /tmp/gg-remediation ./cmd/gateway`、示例配置 check 通过。 |
| 网关 | `go test -count=1 ./...`、`go test -v -race -count=1 ./...` 通过。25 个顶层网关测试，另有表驱动子用例；本轮设置专用 GATEWAY_TEST_DATABASE_URL，无跳过的网关测试。cmd 与 migrations 由构建和跨包测试覆盖。 |
| 并发 | `go test -race -count=20 ./internal/gateway -run 'Test.*(Circuit\|Concurrent\|Cancel\|Deadline)'` 通过。真实 socket 验证写超时与客户端取消的分类，HTTP/1.1 和 HTTP/2 验证两批输出间距大于单次写期限。 |
| Theta | 基线 `4f145a7a22b87b41fd47506195b8ba83e4bea612` 的隔离副本，Bun 1.4.5，LangChain OpenAI 1.6.2。`bun run check` 与 `bun test` 通过，共 19 项。最终补丁在原 checkout 通过 `git apply --check`。 |
| 构建与交付 | Docker Go 1.26 镜像构建、容器运行及 `docker compose config -q` 通过。另外在 Linux arm64 Go 1.26.11 容器运行完整 race 测试通过。CI 新增 PostgreSQL 17、核心测试存在性检查、具名 race 测试和重复并发检查。远端 workflow 尚未执行本轮改动。 |

## 整改项与回归依据

| 任务 | 变更及证据 |
| --- | --- |
| T01 | `internal/gateway/*_test.go` 与 `.github/workflows/ci.yml`。修复前 TestStreamTermination 的 missing_finish、provider_error 都错误得到 completed，修复后通过。 |
| T02、T03 | `request.go`、`proxy.go`、`routing.go`、`server.go`。TestSlowUploadReservesOnlyIngress、TestPersistBlocksOnlyIngress、TestRoutingAttempts、TestAdmissionLimitsAndAuth 覆盖慢上传、容量拒绝、凭证跳过、dial 失败、响应后禁止重放和持久化收尾。明确未发送保存 not_sent，后备凭证失败或满载保留首次 attempt。 |
| T04 | `breaker.go`、`routing.go`。TestCircuitEpochAndProbe 检查三次故障、迟到响应、429 冷却、半开唯一探测和中性结果；TestStaleCredentialRejectionRequiresRestart 固定迟到凭证拒绝的人工恢复策略。 |
| T05、T06 | `proxy.go`、`response.go`、`stream.go`、`usage.go`。TestStreamWriteDeadline、TestSlowDownstreamWriteDeadline、TestUpstreamIdleAndTotalTimeout、TestCancelAndDrain、TestStreamTermination、TestCodexTerminalAndSize、TestCodexRequestAndResponse、TestJSONRelayAndBounds。实测慢写曾被记为调用方取消，修复后记录 downstream_write。Theta 还验证了缺终态和工具参数 JSON 残缺的流被拒绝。 |
| T07 | `config.go`、`usage.go`。TestPricing、TestRoundedPriceOverflow 验证缓存分档 0.025200000、统一输入价 0.036000000、订阅 NULL、真实零及舍入后的 NUMERIC 边界。 |
| T08 | `config.go`、`oauth.go`、`request.go`、`response.go`。TestConfigBoundary、TestAPIConfigAndLegacyPricing、TestCapabilityBoundary、TestConcurrentOAuthRefreshAndCancel、TestRefreshRejectionAndRedirect、TestRotatedCredentialSaveFailure 验证目标约束、工具与媒体检查、并发刷新一次、锁取消、拒绝、重定向和刷新后保存失败。模型 mock 检查了实际收到的凭证和请求头。 |
| T09 | `store.go`、`002_execution.sql`。TestPostgresSnapshotAndRollback 从 001 的旧行升级并重复执行迁移，覆盖重复键时父子回滚、订阅及多币种分组、零 attempts、跨日 run 和并发插入时汇总一致性。 |
| T10 | `metrics.go`、`server.go`、`cmd/gateway/main.go`、`docs/alerts.yaml`。TestSlowMetricsDoesNotBlockAccounting、TestFailoverStreamMetricsAndCapacity 验证慢 metrics 输出不持有统计锁，失败候选不计首输出。数据库降级、恢复与进程排空另见下方实测。 |
| T11 | `integrations/theta.patch`。普通、流式两个任务并发，各执行两轮写临时文件工具与一次最终回答。每个任务三个 HTTP 调用共享一个 UUID，两个任务 ID 不同，工具结果与加密 reasoning 均回传。另验证摘要沿用调用上下文、500 只请求一次。 |
| T12、T13 | `request.go` 处理请求，`routing.go` 管理渠道/attempt，`response.go` 管理上游响应，`proxy.go` 编排。Docker、Compose、配置、迁移与运维规程对齐，见下方回滚演练。 |
| T14 | 尚未授权登录或真实模型请求。未验证真实设备码授权、刷新、模型权限、真实工具闭环、实际账单或 API Key 供应商兼容性。 |

## 隔离环境联调

- **Theta → Go → HTTP mock → PostgreSQL**。使用补丁后的实际 AgentSession、LangChain 和网关 Responses API 渠道。普通和 SSE 两个 run 共有 6 个独立 request_id。按 run 查询得到各 3 个请求、3 个 attempts。脱敏示例 run 前缀为 `1264138b`、`e6b9d09b`。Codex 请求适配另由使用临时凭证的 Go HTTP 测试覆盖。
- **停止**。进程 shutdown 配置为 350 ms。120 ms 流收到 SIGTERM 后完整结束，进程约 0.29 秒退出；1.5 秒流在排空到期时截断，记录 gateway_shutdown，进程约 0.39 秒退出，两次退出码均为 0。
- **Docker 与回滚**。从基线源码建立本地镜像，使用独立 Compose 项目、回环端口、mock Key、独立卷和数据库，依次运行基线 → 整改 → 基线。三次 healthz、鉴权 readyz 和模拟模型调用均成功，同一 run 依次查到 1、2、3 条记录。上一版 YAML 随旧镜像一起恢复，卷内标记文件跨三次启动保留。该演练使用本地镜像 ID，基线 `sha256:fe68894ee3753e2937cdce2848ea2ac5b2460bbb979639b0282393a3ce08735a`，整改 `sha256:c3ae4ac482e67d632eb12723d6bd9eefe7c9c4a7f77ed36b698887c82c36c3ca`。
- **数据库中断**。暂停专用 PostgreSQL，16 次模拟 SSE 均收到完整终态。readyz 同时报告 accepting_requests=true、statistics_status=write_failed。数据库恢复并完成一次成功写入后状态变回 ok。

## 本机负载样本

mock 每次先发送有效增量，约 35 ms 后发送终态。模型及渠道并发均设为 8，RPM=6000，入口槽位 16。延迟按成功请求取样；req/s 包含快速拒绝。峰值为间隔约 12 ms 抓取的 Go HeapAlloc，未采集操作系统 RSS。

| 客户端并发 | 请求 / 完成 / 429 | 首输出 p50 / p95 (ms) | 总时长 p50 / p95 (ms) | req/s | 采样峰值堆 (bytes) / goroutines |
| --- | --- | --- | --- | --- | --- |
| 1 | 12 / 12 / 0 | 1.4 / 3.4 | 45.9 / 74.6 | 19.6 | 2202360 / 11 |
| 4 | 48 / 48 / 0 | 1.9 / 8.2 | 54.4 / 95.0 | 63.4 | 3355776 / 23 |
| 8 | 96 / 96 / 0 | 2.3 / 5.6 | 56.1 / 92.5 | 130.4 | 3153584 / 39 |
| 16 | 192 / 61 / 131 | 5.1 / 20.2 | 80.8 / 211.7 | 402.7 | 3332200 / 55 |
| 4，数据库暂停 | 16 / 16 / 0 | 2.0 / 3.7 | 221.5 / 226.0 | 17.7 | 2826288 / 31 |

恢复并排空后入口与模型在途数均为 0，goroutines 回到启动时的 7。一次早期试跑在并发 8 时有 1 次 mock 回环建连被重置；表内为增大 mock 监听积压队列后的一轮。真实供应商时延、长时间稳定性及生产容量仍需按部署环境测量。

## 2026-12-02 基线历史记录

以下为上轮在旧代码上的验证范围；接口状态、测试数量及回滚结论以本页上方 12 月 3 日记录为准。

### 当时已运行

| 检查 | 实际结果与范围 |
| --- | --- |
| `gofmt` / `go vet ./...` / `go build ./...` | 通过；本机 Go 1.27.4，模块最低 Go 1.26。 |
| `gateway check -config config.example.yaml` | 通过，输出内容 SHA-256；未验证模型权限或网络连通性。 |
| `go test -race ./...` | 命令成功，但三个包均为 `[no test files]`，不代表完成了功能或并发测试。 |
| Docker build | 使用 Go 1.26 / Alpine 3.23 构建成功；镜像标签 `go-gateway:local`。 |
| 容器预检查 / Compose | 最终镜像内 `gateway check`、`docker compose config -q` 和 login 帮助入口通过；未启动正式 Compose 服务。 |
| PostgreSQL 17 临时实例 | 创建两张表，重复执行迁移成功；实例使用临时容器，结束后停止删除。没有改动已有数据库。 |
| 本地 HTTP | healthz=200；未授权 models=401；授权 models=200；未登录 readyz=503；不支持的 Codex max_output_tokens=400。 |
| 凭据缺失的请求 | 返回 502，生成 X-Request-ID；最终实现保存一个逻辑失败请求、零 attempts；run 汇总 requests=1，currencies=[]，不虚构模型用量。 |
| 查询与指标 | 请求详情、run 汇总、Prometheus 输出可读；请求后在途计数回到 0。 |
| 数据库停止后的行为 | 请求结束时输出 usage_persist_failed 完整统计记录；readyz 显示 statistics_degraded=true；查询返回 503。没有真实成功模型回复，因此未验证“写库失败不影响成功回复”的完整场景。 |
| race 二进制手工运行 | 上述本地失败路径与查询未报告 race。没有覆盖持续流、并发刷新和并发模型调用。 |
| SIGTERM | 本地空闲服务完成 gateway_stopped 并退出。未覆盖在途长流排空。 |
| Theta 接入补丁 | 隔离副本执行 `bun run check`、`bun test`、`bun examples/session-flow.ts`；18 个已有测试通过；`git apply --check` 对原目录通过，原目录未修改。 |

环境曾拒绝包含 `rm -rf` 的组合命令；其余验证随后单独执行成功。隔离副本改用检查固定路径和符号链接后的文件 API 清理完成，没有移除 Theta 原目录或依赖。临时网关进程和 PostgreSQL 容器也已停止清理。

### 当时的审查修复验证（2026-12-02）

使用 race 构建的网关、隔离目录中应用补丁的 Theta 和回环 HTTP 连接，手工发送协议数据并观察客户端、指标与调用记录。统计记录读取自写库失败日志，本轮未连接 PostgreSQL 或真实供应商。

| 检查 | 观察到的行为 |
| --- | --- |
| 上游在文本增量后提前结束 | 网关记录 `interrupted`，Theta 的流读取返回 ECONNRESET。 |
| Theta 收到合法工具参数后遇到正常 EOF，但没有终态 | Theta 报“缺少终态”，没有返回工具调用。补全终态后，Theta 返回原调用 ID 和解析后的参数；参数 JSON 残缺时仍拒绝提交。 |
| Codex 以 response.done 结束 | 普通模式返回最终 response 对象；SSE 的事件名和 JSON type 同步转为标准终态，保留序号及 usage。省略 status 的成功 done 也经补丁后的 Theta 接收。 |
| 等待 OAuth 文件锁时取消 | 记录 cancelled、零次上游尝试；取消之后 readyz 仍就绪。凭据文件缺失后补齐也能恢复就绪。 |
| 两个同时在途的请求 | 一个先收到 429 和 Retry-After，另一个较晚返回 200，随后检查指标仍处于冷却；到期后渠道可用。 |
| API Responses 连续三次达到输出上限 | 普通和 SSE 回复均记录 incomplete、max_output_tokens、供应商用量及已确认费用，渠道仍可用。 |

真实 OAuth 续期和真实供应商工具闭环仍待验证。上述结果是本机手工检查，没有新增自动化测试用例。
