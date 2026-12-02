# 实际验证记录

日期：2026-12-02，macOS Apple Silicon。此文件区分“代码存在”和“行为已验证”。用户要求先实现登录代码，本次没有执行 OAuth 登录或真实模型调用。

## 已运行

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

## 审查修复后的本机验证（2026-12-02）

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

## 已实现但未通过完整功能验收

- OAuth 设备码申请、授权轮询、token exchange、自动刷新、文件锁与原子保存。
- Responses JSON/SSE、Codex SSE 终态聚合、工具参数片段原样传递、取消和五类超时。
- API Key 多渠道、模型别名、能力校验、并发、熔断半开、仅未发送请求的备用渠道尝试。
- 供应商 usage 解析、缓存拆分、定点费用计算、NULL 语义、价格快照和 attempt 汇总。
- Theta 新增的网关分支。已有 18 项测试是回归检查，未验证新分支的真实请求内容和工具闭环。
- Docker 容器内 OAuth 登录与卷持久化、真实部署与正式版本回滚。

## 未实现 / 未纳入当前代码

- 本地上下文 Token 上限判断、Theta 自动 X-Run-ID 注入、浏览器回调 OAuth 登录方式。
- 按渠道设置不同的同别名价格、按模型维度熔断；当前同别名候选共享价格并按渠道隔离故障。
- 历史 v0.1 表结构升级、真实监控面板、实际流量阈值校准。
- 热更新、Embeddings、Messages、图片/音频、WebSocket、多实例、Redis、资金账户或管理后台。

## 后续验收顺序

1. 在准备真实使用时完成 OAuth 登录，核对账号可用模型；不要求现在做。
2. 将接入补丁应用到 Theta，验证普通与流式工具调用完整闭环，以及 reasoning/tool call ID 的续传。
3. 经用户明确允许新增测试后，补充可重复的上游模拟、超时取消、慢客户端、计费和并发回归用例；当前工作约定禁止自行新增这些测试。
4. 验证渠道隔离、实际请求次数、数据库降级、长流停止、配置重启和镜像回滚。
5. 完成主线验收后才标记 v1.0；当前不宣称文档全部完成。
