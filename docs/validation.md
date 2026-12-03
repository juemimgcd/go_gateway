# 通用网关验证记录

2026-12-03，预览工作区。起始分支 main，HEAD 为 `0fef9e1cf2e95ba9e4925e3afc0d96e58d19762b`，开始时已有未提交的转发、OAuth、迁移、测试和文档改动。本轮基线在这些改动之上构建成功，原有测试连接独立 PostgreSQL 通过。历史单应用记录保存在 [history/single-application-validation.md](history/single-application-validation.md)。

**本地验收 PASS，真实供应商和远端 CI 为 NOT RUN，通用 v1.0 尚未正式验收。** 使用假凭证和替代模型名。未修改外部 Agent，未发布服务。当前会话的 .git 只读，交付位置是工作区，没有阶段提交。

## 环境和可复现命令

macOS arm64 Go 1.27.4，模块声明 Go 1.26.0。Linux arm64 Go 1.26.11 容器也通过 go vet 和连接临时 PostgreSQL 的 integration race 测试。pgx v5.9.2，yaml/v3 v3.0.5，PostgreSQL 17.11。SDK 使用 Python 3.13.14、Node 22.23.5 及 examples 下的两个 lockfile。

先提供指向**独立临时数据库**的 TEST_DATABASE_URL。数据库测试创建、清理自己的 schema。SDK 验收脚本会在该临时库应用迁移。

```sh
test -z "$(gofmt -l cmd internal migrations)"
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
go test -tags=integration -race -count=1 -v ./internal/gateway
go test -race -count=10 ./internal/gateway -run 'Test(CircuitEpochAndProbe|CancelAndDrain|StreamWriteDeadline|ConcurrentOAuthRefreshAndCancel|ApplicationsShareOnlyOwnCapacity)$'
go build -o bin/gateway ./cmd/gateway
bin/gateway check -config config.example.yaml
bin/gateway check -config config.container.yaml
uv sync --project examples/python --locked --python 3.13
npm ci --prefix examples/typescript
examples/python/.venv/bin/python examples/contracts/run.py bin/gateway
docker build -t go-gateway:universal-local .
DEMO_GATEWAY_KEY=demo GATEWAY_ADMIN_READ_KEY=ops GATEWAY_DATABASE_URL=mock docker compose config -q
```

本机 Go 缓存和实验二进制使用可写临时目录。系统默认 Go 缓存、Buildx 的默认活动记录目录在本次沙箱中不可写，分别用 GOCACHE 和 BUILDX_CONFIG 指向临时目录后通过。两个示例均通过 check。使用假凭证和迁移后的临时数据库执行 check -env 通过。promtool 成功检查五条告警规则。

## §16 正式发布门槛

| 项目 | 状态 | 本次观察 |
| --- | --- | --- |
| 1. 版本基线、工程任务及复核 | PASS（本地范围） | 记录了起始 HEAD、未提交工作区、模块版本和最终本地镜像摘要。 |
| 2. 三协议 JSON/SSE、工具、错误、取消、用量 | PASS（回环） | native SDK 读取报文并回传工具结果。三个入口取消均关闭上游请求。Messages 保留缓存用量和累计输出。 |
| 3. 两种以上独立客户端实现 | PASS | OpenAI Python 1.109.1、OpenAI TypeScript 5.23.2、Anthropic Python 0.69.0 及 curl。 |
| 4. 应用、Key、权限、限额与查询隔离 | PASS | 轮换 Key 共用配额，空白名单不获权限。两应用同名 run 分别查到一行，交叉详情 404。 |
| 5. 能力预检与内联历史 | PASS（已列矩阵） | 重复 JSON 键、远程引用、托管工具、未知格式与版本被预检拦截。Responses SDK 把第一轮返回的加密 reasoning item 与函数 ID 一起回传。 |
| 6. 流、超时和资源回收 | PASS（本地故障样本） | 真实慢上传、慢下游、HTTP/1.1 与 HTTP/2 长流，观察超限、传输中断与停机排空通过。 |
| 7. 请求、attempt 与网络次数 | PASS | 区分缺凭证、拨号失败及上游已收到请求。SDK 验收实际收到 20 次生成，包括一次已取消的流。 |
| 8. 渠道价目与固定计价向量 | PASS | 覆盖 flat、OpenAI 缓存、Messages 双 TTL、订阅、未定价、零、部分未知、舍入、溢出及适用条件。 |
| 9. 存储、快照、历史归属、降级 | PASS | 真实 PostgreSQL 验证事务回滚、并发快照、跨日 run、保留归属和缺列拒绝启动。丢弃 COMMIT 回包后核对到已提交记录，重复写入被主键拒绝。 |
| 10. 分币种、未知成本与口径 | PASS | 汇总只加 attempt 金额，保留 basis、币种和未知计数。订阅或全部未知的组可返回空金额。 |
| 11. 每个协议的实际供应商渠道 | NOT RUN | 本会话未提供 OPENAI_UPSTREAM_KEY、ANTHROPIC_UPSTREAM_KEY 或已验收模型名。没有调用付费模型。 |
| 12. CI 核心与 DB 测试 | PASS（本地执行），NOT RUN（GitHub Actions） | 核心测试与显式 integration 测试均实际执行。CI 配置包含临时 PostgreSQL、SDK 契约、构建与 race。工作区未推送。 |
| 13. 凭证和适配器隔离 | PASS（模拟环境） | mock 捕获上游认证和允许的 Header。容器以 UID 10001 运行，/app 仅含空 data 目录，标准渠道无需 OAuth 卷。 |
| 14. 容器、DB 降级、排空与回滚 | PASS（本地容器） | 兼容预览镜像 → 本轮镜像 → 同一兼容预览镜像。每阶段检查正常调用、run 读取及跨应用拒绝。 |
| 15. 配置、示例和文档 | PASS（本地交付） | 新旧配置转换、核心 CLI、两份配置、独立 SDK 示例、Compose 与告警规则已检查。 |

## 回归依据

带 integration 标签的本机 race 运行包含 **44 个顶层测试**，另有表驱动子用例。数据库用例实际执行。下表按最终方案场景索引定位代码与运行证据。

| 场景 | 可复核入口 |
| --- | --- |
| V01–V08 身份、scope、无 run、隔离和伪造身份 | internal/gateway/universal_test.go 的 TestApplicationLimitsScopesAndCatalog、TestApplicationsShareOnlyOwnCapacity，以及 examples/contracts/run.py 的双应用数据库查询 |
| V09–V13 JSON/SSE、工具和推理历史 | examples/contracts/run.py、TestReasoningAndFormatContracts、TestSignedMessagesHistory、TestMessagesCumulativeUsage |
| V14–V17 协议边界、目录、错误和版本 | TestCapabilityBoundary、TestUniversalAccessAndRouting、TestMessagesErrorAndVersion、TestExplicitOutputCapability |
| V18–V24 终态、累计用量及观察和传输限制 | TestStreamTermination、TestJSONRelayAndBounds、TestNativeHTTPObservation、TestMessagesCumulativeUsage、TestPricing |
| V25–V32 候选、限制、慢连接、取消及熔断 | TestRoutingAttempts、TestCircuitEpochAndProbe、TestApplicationsShareOnlyOwnCapacity、TestSlowUploadReservesOnlyIngress、TestUniversalProtocolCancellation、TestStreamWriteDeadline |
| V33–V35 计价和适用条件 | TestCandidateBindingsAtWire、TestPricing、TestChannelPriceApplicability、TestRoundedPriceOverflow |
| V36–V40 持久化、一致视图、恢复与迁移 | TestPostgresSnapshotAndRollback、TestReadQueryHealth、TestExplicitConfigMigration、下方数据库降级与备份演练 |
| V41–V46 Header、安全、指标和部署 | TestSlowMetricsDoesNotBlockAccounting、TestProviderErrorSurvivesDeliveryFailure、TestRefreshRejectionAndRedirect、容器与重复 race 结果 |
| O01–O05 可选适配器模拟行为 | oauth_test.go、TestCodexTerminalAndSize、TestCodexRequestAndResponse、TestOAuthLateCredentialRejection |
| O06 可选 Codex 真实登录、续期和工具闭环 | NOT APPLICABLE 于默认部署。未认证该适配器的真实账号支持。 |

## SDK 联调

SDK 实际连接本机网关进程，网关连接可计数的 HTTP 模拟上游，统计写入独立 PostgreSQL。一次完整验收包括 17 次 SDK 或 curl 正常生成、1 次 TypeScript 中途取消和 2 次不同应用使用同名 run 的生成。取消抵达模拟上游 socket。脚本检查凭证替换、模型映射、store:false、函数关联 ID、多个 Messages 工具的结果、应用隔离与详情字段。此结果针对固定 SDK 版本与 Messages 2023-06-01。

## 容器、停止与数据库故障

- 本轮本地镜像 `go-gateway:universal-20261203` 的摘要为 `sha256:2ac0c39b8b4a0f039c37d843ca36a4b8a972e6e881c3bc1bbca58b3579e9ff95`。用于回滚的同架构镜像 `go-gateway:universal-preview-7834` 的摘要为 `sha256:650a214caa49f18226b80cea31cee796a98a371e794c9d165315df84443cc77b`。回滚使用已升级 schema，权限检查在三个阶段都通过。
- 在 500 ms 测试排空期限下，120 ms 流完整结束，停止及容器移除约 0.27 秒。1.8 秒流超出期限时，客户端观察到响应中断，停止及移除约 0.64 秒。中断发生在 HTTP 200 已提交之后。
- 暂停本轮专用 PostgreSQL 时，16 次流式请求全部收到完整终态，记录 16 次统计写失败。readyz 显示统计降级，查询显式失败。恢复数据库并成功保存新请求后，降级清除。已缺失的 16 行不会自动补写。
- 对独立库执行 pg_dump 和 pg_restore，恢复到独立空 schema。原库与恢复库的两应用父请求数分别同为 722、7。这是备份时点的记录数。

## 短时负载样本

模拟上游在首段输出后等待约 35 ms。全局、应用及渠道的模型并发设为 8。测试 persist 为 200 ms。延迟取成功调用，吞吐包含快速 429。堆、goroutine 和连接列为离散采样最大值。连接统计覆盖本地模型入口与模拟上游的 ESTABLISHED socket。

| 客户端并发 | 请求 / 完成 / 429 | 首输出 p50 / p95 ms | 总时长 p50 / p95 ms | 请求/秒 | Go 堆 bytes | goroutines | 连接 |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| 1 | 12 / 12 / 0 | 3.3 / 7.5 | 40.8 / 44.5 | 23.5 | 2873488 | 11 | 2 |
| 4 | 48 / 48 / 0 | 3.1 / 6.0 | 41.1 / 45.1 | 95.2 | 3069696 | 23 | 8 |
| 8 | 96 / 96 / 0 | 4.5 / 8.1 | 43.0 / 48.0 | 182.1 | 2320312 | 39 | 16 |
| 16 | 192 / 24 / 168 | 7.2 / 10.9 | 46.9 / 53.2 | 1481.1 | 2606360 | 39 | 16 |
| 4，DB 暂停 | 16 / 16 / 0 | 3.7 / 4.4 | 240.5 / 241.8 | 16.6 | 2790096 | 31 | 8 |

恢复和排空后，Handler、模型在途数与实测连接均为 0，goroutine 为 7。生产模型延迟、长期稳定性、真实账单及外部代理配置均未实测。
