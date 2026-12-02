# Go Agent Gateway

供 Theta 使用的内部 Go 模型网关。首个接入方向是 **OpenAI Codex OAuth**：网关提供设备码登录和令牌续期，Theta 只持有网关服务 Key。另有配置化的 Responses / Chat Completions API Key 渠道。

这是按 `docs/design.md` 落地的开发实现，**尚未完成该计划的 v1.0 验收**。没有使用真实账号登录或产生模型调用；实际可用性、工具闭环、流异常与 OAuth 续期仍需验证。详细记录见 [validation.md](docs/validation.md)。本次按工作约定未新增测试文件，不把 `go test` 的“no test files”当成通过了功能测试。

## 本地启动

需要 Go 1.26+、PostgreSQL；配置路径以进程工作目录为基准。

```sh
cd /Users/jquery/go_files/go_gateway
cp config.example.yaml config.yaml
go build -o bin/gateway ./cmd/gateway
bin/gateway check -config config.yaml
```

示例别名 `codex` 指向 Theta 本地依赖目录中存在的 `gpt-6.1-sol`，它只是待核实的默认模型，不代表你的账号已开通。修改 `models.codex.model` 即可选择模型。`check` 只检查配置结构、路由和价格，不连接供应商，也不要求登录。

准备使用时，在本机交互终端执行：

```sh
bin/gateway login -config config.yaml -channel codex
```

命令输出官方设备验证地址和一次性码；用户在浏览器完成授权后，程序继续交换令牌并保存到 `data/codex.json`。Ctrl-C 取消，15 分钟自动超时。程序不会自动打开浏览器。本次交付没有执行这个命令，也无需现在登录。

OAuth access/refresh token 存在网关自己的 0600 文件中，目录默认 0700；不修改 `~/.theta/auth.json`。有效期不足一分钟时，模型调用前刷新，使用文件锁串行化并原子保存。不要让多个容器通过各自复制的凭据文件刷新同一组令牌；当前部署范围是一个网关实例。登录和服务进程使用同一个配置及工作目录。

设置两个不同的随机服务 Key 和数据库地址，例如在 shell 中生成新 Key，妥善保存后再提供给调用方：

```sh
export GATEWAY_API_KEY="$(openssl rand -hex 32)"
export GATEWAY_READ_KEY="$(openssl rand -hex 32)"
export DATABASE_URL='postgres://USER:PASSWORD@HOST:5432/gateway?sslmode=require'
bin/gateway migrate
bin/gateway serve -config config.yaml
```

迁移命令创建两张记录表和索引，不执行破坏性回滚；模型请求不持有数据库事务。数据库连接失败时服务可以启动，模型调用继续，统计保存失败则输出 `usage_persist_failed` 日志。

## Theta 接入

接入代码以 [integrations/theta.patch](integrations/theta.patch) 交付，**尚未应用到原 Theta 目录**。补丁基于 Theta `4f145a7a22b87b41fd47506195b8ba83e4bea612`，在隔离副本中通过类型检查和 18 项已有测试。

```sh
git -C /Users/jquery/ts_files/Theta apply --check /Users/jquery/go_files/go_gateway/integrations/theta.patch
git -C /Users/jquery/ts_files/Theta apply /Users/jquery/go_files/go_gateway/integrations/theta.patch
export THETA_GATEWAY_URL=http://127.0.0.1:8080/v1
export THETA_GATEWAY_KEY="$GATEWAY_API_KEY"
export THETA_GATEWAY_MODEL=codex
```

之后按 Theta 原来的方式启动。补丁启用独立的网关路径，优先于 Theta 已选择的目录模型；不需要 Theta 的 OAuth/API Key 登录。它使用已经安装的 LangChain Responses 客户端，关闭 SDK 和封装层重试，保留取消信号，超时 60 秒；示例网关总超时 55 秒。没有 WebSocket 自动切换。撤销配置时移除 `THETA_GATEWAY_URL` 和 `THETA_GATEWAY_KEY`。

Codex 不支持 `max_output_tokens`，补丁不会发送该参数；Theta 的输出预算在这条路径上只是本地上下文预留，不能限制供应商实际输出长度。普通模式由网关收集 Codex SSE 的最终 `response` 对象；流模式保留工具增量及其顺序，并将 Codex 的 `response.done` 按状态转换成标准 Responses 终态事件。上游在终态前关闭时，网关中断下游流。Theta 只在收到 completed 状态且工具参数完整后提交工具调用。客户端工具执行、会话和任务终止仍属于 Theta。

## 路由与协议边界

| 入口 | 渠道协议 | 上游 base_url 示例 | 凭据 |
| --- | --- | --- | --- |
| `POST /v1/responses` | `codex` | `https://chatgpt.com/backend-api` | 网关 OAuth 文件 |
| `POST /v1/responses` | `responses` | `https://api.openai.com/v1` | `api_key_env` 指定的环境变量 |
| `POST /v1/chat/completions` | `chat_completions` | 供应商的 API 前缀，例如 `https://api.example.com/v1` | 环境变量 |

base_url 不含最终接口路径。网关分别追加 `/codex/responses`、`/responses` 或 `/chat/completions`。一个别名只能指向相同协议的候选渠道；候选渠道使用同一真实模型和价格，只有经过兼容验证且价格相同的渠道才应放进同一候选列表。不在不同模型或订阅/API 计费之间自动降级。

除模型别名外，API 渠道保留 JSON 字段。Codex 另外强制 `store=false`、上游 `stream=true`，补齐缺失的 `instructions`，将字符串 input 转成消息，将 system role 转成 developer。禁止 `previous_response_id`、服务器存储、后台任务、输出上限等当前适配器未支持的参数，不进行静默丢弃。Responses API Key 渠道允许原生状态字段；携带 previous_response_id/conversation 时必须只有一个候选渠道，否则返回 400，避免将原账户的状态 ID 发送到另一个账户。更换该渠道的账户前，Agent 必须重建完整上下文。

只支持文本与客户端工具：Chat 的 function，Codex 的 function/custom。图片、音频、供应商内置收费工具、Embeddings、WebSocket、Redis、多实例和热更新未实现。结构化输出默认关闭，需完成供应商验证后显式打开。输入上下文容量由供应商校验，当前未实现本地 Token 计数与上下文上限校验。

API Key 渠道的配置形状：

```yaml
channels:
  - id: api
    protocol: chat_completions
    base_url: https://api.example.com/v1
    api_key_env: UPSTREAM_API_KEY
    enabled: true
    max_inflight: 4
models:
  fast:
    model: your-verified-model
    channels: [api]
    stream: true
    tools: true
    structured_output: false
    pricing:
      basis: api
      currency: USD
      input_per_million: "1.00"       # 仅展示语法，不是供应商报价
      output_per_million: "3.00"
      cached_input_per_million: "0.10"
```

每个服务 Key 共享进程内固定一分钟窗口和总并发限制，长流一直占用并发。渠道也有独立并发。按配置顺序选择健康候选；只在 `dial` 阶段连接失败、确认请求未发送时尝试下一个候选，最多两次模型尝试。5xx、响应头超时、429、取消、流中断均不重放。网关不转发客户端 Idempotency-Key，不给 Transport 提供可重放请求体。

渠道连续三个网络/服务/流中断错误后冷却 30 秒，之后只放行一个半开探测；客户端参数错误和取消不计供应商故障。429 单独冷却并读取 Retry-After（最多一小时），不增加熔断失败计数。模型端 401/403、令牌端点明确拒绝凭据（如 invalid_grant）会停用渠道，修复凭据后重启。等待 OAuth 锁时取消、临时网络或文件错误只影响当前请求。冷却前已放行的请求随后成功，也不会提前解除冷却。当前故障状态按渠道而非模型隔离，阈值为代码中的初始值，尚未按实际流量校准。

## 用量与费用

- Codex 的 `pricing.basis=subscription`，记录供应商 Token，用量缺失为 NULL；费用与币种始终为空，不把 API 标价当成订阅账单。
- API 费用用十进制定点计算并四舍五入到 9 位小数；缓存输入从总输入中扣除后分别计价，推理 Token 不与输出重复相加。
- 输入、输出或缓存明细缺失时不编造数值。当前 API 费用需要完整的这三项，缺失时费用为空，即使输入/输出两项已经确定。
- Responses 达到输出上限时，attempt 记录 `outcome=incomplete` 和供应商给出的 `incomplete_reason`，保留已确认用量，渠道继续接收请求。
- 每条 attempt 保存原始 usage、价格快照、供应商请求 ID、HTTP 状态和错误类型；逻辑请求保存配置内容的 SHA-256。请求没有调用到供应商时可以没有 attempt。
- 汇总仅加总 attempt 费用；父请求不再保存可重复相加的费用。不同币种分组，显示已确认费用、未知费用/用量项和订阅项。分组请求数不要跨币种相加，顶层 `requests` 才是去重后的逻辑请求数。
- 保存失败不撤销模型回复，使用独立短超时并输出包含完整统计记录的结构化日志。SIGKILL/OOM 可能在生成日志前退出，当前不承诺不丢统计。

## 内部接口

| 路径 | 鉴权 | 用途 |
| --- | --- | --- |
| `/healthz` | 无 | 进程存活 |
| `/readyz` | `GATEWAY_READ_KEY` | 本地配置、凭据存在性和渠道状态；不做供应商实时探测 |
| `/v1/models` | `GATEWAY_API_KEY` | 配置的模型别名与能力 |
| `/internal/usage` | `GATEWAY_READ_KEY` | 已保存记录汇总 |
| `/internal/requests/{request_id}` | `GATEWAY_READ_KEY` | 逻辑请求及 attempts |
| `/internal/runs/{run_id}/usage` | `GATEWAY_READ_KEY` | 任务汇总 |
| `/metrics` | `GATEWAY_READ_KEY` | Prometheus 指标 |

汇总支持 `from`、`to`（RFC3339，左闭右开，默认最近 24 小时，最长 366 日）、`model`（别名）、`channel`。调用可携带 `X-Run-ID`；网关始终生成新的 `X-Request-ID`。Theta 补丁尚未自动把会话 ID 注入 `X-Run-ID`。

数据库故障不使模型调用就绪状态失败；`statistics_degraded` 表示启动探测或最近一次写入的状态，不是实时数据库健康探针。每次模型调用、统计写入和 HTTP 状态分别观察。日志不记录提示词、工具参数或凭据，Prometheus 标签不含请求/任务 ID。告警示例见 [docs/alerts.yaml](docs/alerts.yaml)。

## 部署和更新

参见 [部署与故障处理](docs/operations.md)。默认内网单实例，配置重启生效。支持 `GATEWAY_PREVIOUS_API_KEY` 作为短期旧 Key；迁移完客户端后移除并重启。代码中的超时由请求 Context、上游读计时器和每次下游写/刷新 deadline 分别控制，未将单次写超时设置成整个 HTTP Server 的 WriteTimeout。

## 验证与后续

```sh
gofmt -w cmd internal migrations
go vet ./...
go test -race ./...       # 当前没有 Go 测试用例，只验证可编译
go build ./cmd/gateway
docker build -t go-gateway:local .
```

下一阶段以 [实际验证记录](docs/validation.md) 中的未验收项为准。当前不发布 v1.0 标签，不把已经写入代码的能力当成经过真实供应商验收。
