# 第 6 步｜Token 计量与成本持久化

第 5 步里，writer 发一条 `general-chat`，A 拒绝连接，B 完成生成。现在要回答三个问题：writer 发了几条请求？网关尝试了几个渠道？应该按谁的价格计费？本章把一次请求记为一条父记录，把 A、B 记为两条子记录。A 能证明请求未发送；B 返回了 Token 数，本次费用取 B 的价目。最后用响应头里的 `X-Request-ID`，从另一个 HTTP 请求把这三行查回来。

## 请求怎么走，这一步改哪里

**先跟一条请求。** writer 请求 `general-chat`，准入成功后，`generate` 创建一个 `Record`，把 ID 放进 `X-Request-ID`。A 连不上，B 成功，这两次实际传输各留一条 attempt。B 的响应观察器读到 Token 用量，计价代码取 B 这个候选的价目。请求收尾时，`Store.Save` 在同一个事务中提交父记录和两条子记录。

**这次能用上熟悉的 Mapper 思路。** 生成入口负责“什么时候记”，`meter.go` 和 `pricing.go` 负责“怎么数、怎么算”，`ledger.go` 的 `Store` 负责“怎么存、怎么查”。Server 通过 `Ledger` 接口使用存储。查询走另一条链：带 `usage:read` 的应用请求详情或汇总 → `readUsage` 取调用者的应用 ID → `Detail` 或 `Summary` 按应用查库。

**动手时先确定记录属于谁。** 父记录在模型准入成功后建一次；子记录在实际尝试某个渠道时追加；数据库提交放在整次请求收尾处。这样即使第一个渠道失败，仍能从同一个请求 ID 看见两次尝试，按实际执行的候选解释费用。

## 按职责动手写

| 动手顺序与职责 | 要完成的功能 | 从哪里开始 |
| --- | --- | --- |
| 1. 候选价目与计价规则 | 为每个候选指定价目，手算第一笔费用 | [依赖](#f-1-1)、[配置示例](#f-1-2)、[配置结构](#f-1-3)、[计价](#f-1-4)、[路由](#f-1-5) |
| 2. 响应计量 | 从正常响应和流式事件里提取供应商报告的用量 | [计数口径](#f-2-1)、[观察器](#f-2-2)、[Chat 请求](#f-2-3)、[本机 Mock](#f-2-4) |
| 3. 表结构、Mapper 与查询入口 | 让一条请求和它的全部尝试一起提交，按应用查回 | [建表](#f-3-1)、[存储](#f-3-2)、[查询处理](#f-3-3) |
| 4. 生成流程接入存储 | 把记账挂到第 5 步的传输和清理路径上 | [Server](#f-4-1)、[入口](#f-4-2)、[一次传输](#f-4-3)、[逻辑请求](#f-4-4) |
| 5. 计量与事务验收 | 让旧练习继续运行，再验证回滚和真实 HTTP | [旧测试](#f-5-1)、[路由测试](#f-5-2)、[计量测试](#f-5-3)、[联调脚本](#f-5-4) |

## 本步完成后的项目文件树

在已经通过第 5 步的 `go-gateway-practice/` 里继续。需要 Go 1.26 或更高版本。联调用 Python 3 标准库、Docker 和镜像 `postgres:16.16`。以下 Go、Python、SQL 和 YAML 完整代码块分别写入标题中的文件。`diff` 块只列出对第 5 步的修改，行首 `-` 表示移除，`+` 表示加入。SQL 使用练习专用表名。

```text
go-gateway-practice/
├── go.mod、go.sum                 # 加入 PostgreSQL 驱动，go.sum 由 go mod tidy 生成
├── config.example.yaml           # 每个候选引用一份有版本的价目
├── cmd/gateway/main.go           # 连接数据库，再启动 HTTP 服务
├── migrations/001_practice_usage.sql
├── internal/gateway/
│   ├── config.go、routing.go      # 校验价目，将其编译到具体候选
│   ├── pricing.go、meter.go       # 新增，计价与 Token 归一化
│   ├── protocol.go、observation.go # 接受 Chat 用量选项，读取 JSON/SSE 的 usage
│   ├── ledger.go、usage_http.go   # 新增，事务、查询与应用鉴权
│   ├── server.go、proxy.go、attempt.go
│   ├── auth_test.go、routing_test.go
│   └── billing_test.go           # 新增，精度、备用传输、断开与事务测试
└── examples/
    ├── mock_native.py            # Chat Mock 返回可手算的用量
    └── check_usage.py            # 新增，验证三种协议并读回数据库结果
```

## 1. 先算清一笔，再写计价代码

模拟服务 A 返回 `prompt_tokens=100`、`cached_tokens=40`、`completion_tokens=10`。这 40 个缓存命中已经包含在 100 个输入 Token 内。假设每百万 Token 的普通输入、缓存读、输出单价分别为 2、0.50、8 美元，则本次费用为 `((100 − 40) × 2 + 40 × 0.50 + 10 × 8) / 1,000,000 = 0.000220000 USD`。练习中的全部单价都是虚构示例。

如果 A 连不上，B 用平价策略接单，输入、输出单价分别为 3 和 9，同样的计数会得到 `(100 × 3 + 10 × 9) / 1,000,000 = 0.000390000 USD`。因此需要在**实际执行的候选**上固定价格版本，只在 attempt 上保存和汇总费用。

<a id="f-1-1"></a>

### 1.01　修改 `go.mod`

沿用主项目使用的 pgx v5 版本。所有本章文件写完后运行 `go mod tidy`，它会更新 `go.sum`。首次运行需要本机模块缓存或可用的 Go 模块代理。

```go.mod
module go_gateway

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.9.2
	go.yaml.in/yaml/v3 v3.0.5
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/sync v0.17.0 // indirect
	golang.org/x/text v0.29.0 // indirect
)
```

<a id="f-1-2"></a>

### 1.02　修改 `config.example.yaml`

writer 和 observer 都增加第 2 步预留的 `usage:read`。两者都能读自己应用的数据，这样可以实际检查跨应用查询会得到什么。A 的 Chat 使用缓存价，B 的 Chat 使用平价；`code-chat` 显式引用 `unpriced`，用于演示“有 Token 数、金额未知”。

```yaml
server:
  listen: "127.0.0.1:8080"
admin:
  read_key_env: PRACTICE_ADMIN_KEY

limits: {max_active_handlers: 16, max_inflight: 8, requests_per_minute: 120}
timeouts:
  request_body: 10s
  connect: 2s
  response_headers: 5s
  stream_idle: 10s
  downstream_write: 5s
  json_total: 15s
  stream_total: 3m
retry: {max_attempts: 2, policy: only_proven_not_sent}
breaker:
  consecutive_failures: 3
  open_for: 5s
  rate_limit_default_cooldown: 2s
  rate_limit_max_cooldown: 30s

applications:
  - id: writer
    limits: {max_active_handlers: 8, max_inflight: 4, requests_per_minute: 60}
    allowed_models: [general-chat, code-chat, general-response, claude-text]
  - id: observer
    limits: {max_active_handlers: 8, max_inflight: 4, requests_per_minute: 60}
    allowed_models: [code-chat]
gateway_keys:
  - id: writer-main
    application_id: writer
    secret_env: PRACTICE_WRITER_KEY
    enabled: true
    scopes: ["inference:invoke", "usage:read"]
  - id: observer-main
    application_id: observer
    secret_env: PRACTICE_OBSERVER_KEY
    enabled: true
    scopes: ["inference:invoke", "usage:read"]

channels:
  - id: local-a
    max_inflight: 2
    provider: openai_compatible
    protocols: [chat_completions, responses]
    base_url: "http://127.0.0.1:18081/v1"
    credentials: {type: api_key, secret_env: PRACTICE_UPSTREAM_KEY}
    enabled: true
  - id: local-b
    max_inflight: 2
    provider: openai_compatible
    protocols: [chat_completions, responses]
    base_url: "http://127.0.0.1:18082/v1"
    credentials: {type: api_key, secret_env: PRACTICE_UPSTREAM_B_KEY}
    enabled: true

  - id: local-c
    max_inflight: 2
    provider: anthropic
    protocols: [anthropic_messages]
    base_url: "http://127.0.0.1:18083"
    protocol_options: {default_version: "2023-06-01"}
    credentials: {type: api_key, secret_env: PRACTICE_MESSAGES_KEY}
    enabled: true

routes:
  - protocol: chat_completions
    model: general-chat
    capabilities: [text, streaming, function_calling]
    candidates:
      - {channel: local-a, capabilities: [text, streaming, function_calling], upstream_model: mock-a-general, pricing_ref: openai-demo}
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-general, pricing_ref: flat-demo}
  - protocol: chat_completions
    model: code-chat
    capabilities: [text, function_calling]
    candidates:
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-code, pricing_ref: no-price}
  - protocol: responses
    model: general-response
    capabilities: [text, streaming, function_calling]
    candidates:
      - {channel: local-a, capabilities: [text, streaming, function_calling], upstream_model: mock-a-response, pricing_ref: flat-demo}
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-response, pricing_ref: flat-demo}
  - protocol: anthropic_messages
    model: claude-text
    capabilities: [text, streaming, function_calling]
    candidates:
      - {channel: local-c, capabilities: [text, streaming, function_calling], upstream_model: mock-c-message, pricing_ref: messages-demo}

# Unit prices below are fictional amounts per million tokens.
pricing_profiles:
  - {id: openai-demo, version: "v1", basis: token, strategy: openai_cache, currency: USD, input_per_million: "2", cache_read_per_million: "0.50", output_per_million: "8"}
  - {id: flat-demo, version: "v1", basis: token, strategy: flat, currency: USD, input_per_million: "3", output_per_million: "9"}
  - {id: no-price, version: "v1", basis: unpriced}
  - id: messages-demo
    version: "v1"
    basis: token
    strategy: anthropic_cache
    currency: USD
    input_per_million: "3"
    cache_read_per_million: "0.30"
    cache_write_5m_per_million: "3.75"
    cache_write_1h_per_million: "6"
    output_per_million: "15"
```

<a id="f-1-3"></a>

### 1.03　修改 `internal/gateway/config.go`

为原有严格 YAML 解码器增加 `pricing_profiles` 入口。

```diff
--- a/internal/gateway/config.go
+++ b/internal/gateway/config.go
@@ -13,6 +13,7 @@
 )
 
 type Config struct {
+	Prices   []Price       `yaml:"pricing_profiles"`
 	Limits   Limits        `yaml:"limits"`
 	Timeouts Timeouts      `yaml:"timeouts"`
 	Breaker  BreakerPolicy `yaml:"breaker"`
```

<a id="f-1-4"></a>

### 1.04　新增 `internal/gateway/pricing.go`

先检查 `execution`。确认未发送的按 Token 计费传输可确定费用为零。已收到响应但缺价格、缺计数或适用条件不明时，金额留空并记录原因。`subscription` 单列，显式配置零价仍可算出零。练习价目只覆盖默认服务层级，以及 Messages 的 `standard`。上游明确报告的模型与候选绑定不一致时，保留用量并标记 `model_mismatch`。

金额一路使用十进制字符串和 `big.Rat`。先对所有分项求和，再除以一百万，最后统一四舍五入到小数点后九位。`NUMERIC(20,9)` 最多容纳十一位整数，因此在舍入后检查金额范围。

```go
package gateway

import (
	"fmt"
	"math/big"
	"regexp"
	"strings"
)

type Price struct {
	ID       string `yaml:"id" json:"id"`
	Version  string `yaml:"version" json:"version"`
	Basis    string `yaml:"basis" json:"basis"`
	Strategy string `yaml:"strategy" json:"strategy,omitempty"`
	Currency string `yaml:"currency" json:"currency,omitempty"`
	Input    string `yaml:"input_per_million" json:"input_per_million,omitempty"`
	Output   string `yaml:"output_per_million" json:"output_per_million,omitempty"`
	Read     string `yaml:"cache_read_per_million" json:"cache_read_per_million,omitempty"`
	Write5   string `yaml:"cache_write_5m_per_million" json:"cache_write_5m_per_million,omitempty"`
	Write1   string `yaml:"cache_write_1h_per_million" json:"cache_write_1h_per_million,omitempty"`
}

var ratePattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,10})(\.[0-9]{1,9})?$`)
var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

func (p Price) valid() bool {
	if !identifier.MatchString(p.ID) || !identifier.MatchString(p.Version) {
		return false
	}
	if p.Basis == "unpriced" || p.Basis == "subscription" {
		return p.Currency+p.Strategy+p.Input+p.Output+p.Read+p.Write5+p.Write1 == ""
	}
	if p.Basis != "token" || !currencyPattern.MatchString(p.Currency) || !ratePattern.MatchString(p.Input) || !ratePattern.MatchString(p.Output) {
		return false
	}
	switch p.Strategy {
	case "flat":
		return p.Read+p.Write5+p.Write1 == ""
	case "openai_cache":
		return ratePattern.MatchString(p.Read) && p.Write5+p.Write1 == ""
	case "anthropic_cache":
		return ratePattern.MatchString(p.Read) &&
			(p.Write5 == "" || ratePattern.MatchString(p.Write5)) && (p.Write1 == "" || ratePattern.MatchString(p.Write1))
	default:
		return false
	}
}

func (cfg *Config) priceIndex() (map[string]Price, error) {
	prices := make(map[string]Price)
	for _, p := range cfg.Prices {
		if !p.valid() || prices[p.ID].ID != "" {
			return nil, fmt.Errorf("invalid or duplicate pricing profile %q", p.ID)
		}
		prices[p.ID] = p
	}
	return prices, nil
}

func (p Price) cost(m meter, protocol, model, execution string, skipped bool) (string, *string) {
	if execution == "not_sent" {
		if p.Basis == "token" {
			zero := "0.000000000"
			return "not_billable", &zero
		}
		return "not_billable", nil
	}
	if p.Basis == "subscription" {
		return "subscription", nil
	}
	if p.Basis == "unpriced" {
		return "unpriced", nil
	}
	if m.reported != "" && m.reported != model {
		return "model_mismatch", nil
	}
	if m.tier != "" && m.tier != "default" && !(protocol == messagesProtocol && m.tier == "standard") {
		return "service_tier", nil
	}
	u := m.tokens
	if u.Invalid {
		return "invalid_usage", nil
	}
	if skipped || u.Input == nil || u.Output == nil {
		return "unknown_usage", nil
	}
	sum := new(big.Rat)
	add := func(n int64, rate string) {
		r, _ := new(big.Rat).SetString(rate) // Validated at startup.
		sum.Add(sum, r.Mul(r, new(big.Rat).SetInt64(n)))
	}
	add(*u.Output, p.Output)
	switch p.Strategy {
	case "flat":
		add(*u.Input, p.Input)
	case "openai_cache", "anthropic_cache":
		if u.Uncached == nil || u.Read == nil {
			return "unknown_cache_breakdown", nil
		}
		add(*u.Uncached, p.Input)
		add(*u.Read, p.Read)
		if p.Strategy == "anthropic_cache" && *u.Write > 0 {
			if u.Write5 == nil || u.Write1 == nil {
				return "unknown_cache_breakdown", nil
			}
			for _, part := range []struct {
				n    int64
				rate string
			}{{*u.Write5, p.Write5}, {*u.Write1, p.Write1}} {
				if part.n == 0 {
					continue
				}
				if part.rate == "" {
					return "missing_ttl_price", nil
				}
				add(part.n, part.rate)
			}
		}
	}
	amount := sum.Quo(sum, big.NewRat(1_000_000, 1)).FloatString(9)
	if strings.IndexByte(amount, '.') > 11 {
		return "numeric_range", nil
	}
	return "calculated", &amount
}
```

<a id="f-1-5"></a>

### 1.05　修改 `internal/gateway/routing.go`

在启动时把 `pricing_ref` 解析成 `target.price`。未知引用、重复价目 ID、把 Messages 的缓存价绑到 Chat 等错误都在接第一条请求前暴露。稍后每个 attempt 复制自己的 `Price`，保存历史价格所需的版本、币种、计算策略和单价都在其中。

```diff
--- a/internal/gateway/routing.go
+++ b/internal/gateway/routing.go
@@ -42,6 +42,7 @@
 }
 
 type Candidate struct {
+	PriceRef     string   `yaml:"pricing_ref"`
 	Capabilities []string `yaml:"capabilities"`
 	Channel      string   `yaml:"channel"`
 	Model        string   `yaml:"upstream_model"`
@@ -50,6 +51,7 @@
 type routeKey struct{ protocol, alias string }
 
 type target struct {
+	price                        Price
 	channel, url, model, version string
 	enabled                      bool
 }
@@ -73,6 +75,10 @@
 }
 
 func (cfg *Config) compileRoutes() (routeIndex, error) {
+	prices, err := cfg.priceIndex()
+	if err != nil {
+		return nil, err
+	}
 	channels := make(map[string]Channel)
 	for _, ch := range cfg.Channels {
 		if !identifier.MatchString(ch.ID) || channels[ch.ID].ID != "" {
@@ -127,10 +133,15 @@
 					return nil, fmt.Errorf("route %s: channel %s lacks %s", r.Alias, ch.ID, c)
 				}
 			}
+			price, ok := prices[candidate.PriceRef]
+			if !ok || price.Strategy == "anthropic_cache" && r.Protocol != messagesProtocol ||
+				price.Strategy == "openai_cache" && r.Protocol == messagesProtocol {
+				return nil, fmt.Errorf("route %s channel %s: incompatible or missing pricing_ref %q", r.Alias, ch.ID, candidate.PriceRef)
+			}
 			seen[ch.ID] = true
 			route.targets = append(route.targets, target{
 				channel: ch.ID, url: ch.BaseURL + suffix[r.Protocol], version: ch.Options.DefaultVersion,
-				model: candidate.Model, enabled: ch.Enabled,
+				model: candidate.Model, enabled: ch.Enabled, price: price,
 			})
 			enabled = enabled || ch.Enabled
 		}
```

## 2. 从原始协议里读取用量

| 协议 | 普通 JSON | SSE 中的读取位置 | 缓存字段的口径 |
| --- | --- | --- | --- |
| Chat Completions | 顶层 `usage.prompt_tokens`、`completion_tokens` | `[DONE]` 前可以有一个 `choices: []` 的 usage 帧。普通增量可以带 `usage: null` | `prompt_tokens_details.cached_tokens` 是输入总数的子集 |
| Responses | 顶层 `usage.input_tokens`、`output_tokens` | 在 `response.completed` 等终态事件的 `response.usage` 内 | `input_tokens_details.cached_tokens` 是输入总数的子集 |
| Anthropic Messages | 顶层 `usage` | `message_start.message.usage` 提供输入项；带停止原因的 `message_delta.usage` 提供累计输出 | 普通输入、缓存读、缓存写互相独立。缓存写还可按 5 分钟和 1 小时拆分 |

Messages 的一个例子：普通输入 4、缓存读 2、缓存写 3，则总输入是 9。若 3 个缓存写又拆成 2 个 5 分钟和 1 个 1 小时，则按 2 和 1 各自计价。缓存写总数 3 仅用于校验。若首帧报告累计输出 1，终帧报告累计输出 3，最后的输出就是 3。客户端在首帧后断开时，仍可保留已知输入，最终输出留空。

<a id="f-2-1"></a>

### 2.01　新增 `internal/gateway/meter.go`

`*int64` 区分明确报告的零和缺失字段。`count` 拒绝负数、非整数和溢出值。OpenAI 的缓存数大于输入总数，或 Messages 的 TTL 子项与缓存写总数冲突，都会留下 `invalid`。这里只保留识别出的计数，不把供应商整段 JSON、提示词、工具参数或 API Key 写进用量表。

```go
package gateway

import (
	"encoding/json"
	"math"
)

// nil keeps "not reported" distinct from a provider's explicit zero.
type Tokens struct {
	Input    *int64 `json:"input_total"`
	Output   *int64 `json:"output_total"`
	Uncached *int64 `json:"input_uncached"`
	Read     *int64 `json:"cache_read"`
	Write    *int64 `json:"cache_write"`
	Write5   *int64 `json:"cache_write_5m"`
	Write1   *int64 `json:"cache_write_1h"`
	Invalid  bool   `json:"invalid,omitempty"`
}

type usageEnvelope struct {
	Model string
	Tier  string `json:"service_tier"`
	Usage json.RawMessage
}

type meter struct {
	tokens         Tokens
	reported, tier string
}

func (m *meter) metadata(e usageEnvelope) {
	if e.Model != "" {
		m.reported = e.Model
	}
	if e.Tier != "" {
		m.tier = e.Tier
	}
}

func (u *Tokens) count(raw json.RawMessage) *int64 {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var n int64
	if json.Unmarshal(raw, &n) != nil || n < 0 {
		u.Invalid = true
		return nil
	}
	return &n
}

func (u *Tokens) fields(raw json.RawMessage) object {
	var f object
	if len(raw) != 0 && json.Unmarshal(raw, &f) != nil {
		u.Invalid = true
	}
	return f
}

func (m *meter) openAI(e usageEnvelope, chat bool) {
	m.metadata(e)
	if len(e.Usage) == 0 || string(e.Usage) == "null" {
		return
	}
	var u Tokens
	f := u.fields(e.Usage)
	in, out, details := "input_tokens", "output_tokens", "input_tokens_details"
	if chat {
		in, out, details = "prompt_tokens", "completion_tokens", "prompt_tokens_details"
	}
	u.Input, u.Output = u.count(f[in]), u.count(f[out])
	u.Read = u.count(u.fields(f[details])["cached_tokens"])
	if u.Read != nil && u.Input != nil {
		if *u.Read > *u.Input {
			u.Invalid = true
		} else {
			n := *u.Input - *u.Read
			u.Uncached = &n
		}
	}
	m.tokens = u
}

func (m *meter) messages(e usageEnvelope, finalOutput bool) {
	m.metadata(e)
	u := &m.tokens
	f := u.fields(e.Usage)
	var tier string
	if json.Unmarshal(f["service_tier"], &tier) == nil && tier != "" {
		m.tier = tier
	}
	for _, field := range []struct {
		name string
		dst  **int64
	}{
		{"input_tokens", &u.Uncached}, {"cache_read_input_tokens", &u.Read}, {"cache_creation_input_tokens", &u.Write},
	} {
		if raw, present := f[field.name]; present {
			*field.dst = u.count(raw)
		}
	}
	if raw, present := f["cache_creation"]; present {
		ttl := u.fields(raw)
		u.Write5 = u.count(ttl["ephemeral_5m_input_tokens"])
		u.Write1 = u.count(ttl["ephemeral_1h_input_tokens"])
	}
	if finalOutput {
		u.Output = u.count(f["output_tokens"])
	}
	u.Input = nil
	if u.Uncached != nil && u.Read != nil && u.Write != nil {
		if *u.Read > math.MaxInt64-*u.Uncached || *u.Write > math.MaxInt64-*u.Uncached-*u.Read {
			u.Invalid = true
		} else {
			n := *u.Uncached + *u.Read + *u.Write
			u.Input = &n
		}
	}
	if u.Write != nil && (u.Write5 != nil && *u.Write5 > *u.Write || u.Write1 != nil && *u.Write1 > *u.Write ||
		u.Write5 != nil && u.Write1 != nil && *u.Write1 != *u.Write-*u.Write5) {
		u.Invalid = true
	}
}
```

<a id="f-2-2"></a>

### 2.02　修改 `internal/gateway/observation.go`

直接扩充第 4 步已经解码的响应结构。`relaySSE` 继续把原字节交给客户端，观察器另外读取完整事件里的数字。Chat 的 `choices: []` 也可能带来全程最重要的一帧。Messages 收到 `message_stop` 就结束了，最后的输出计数要在它前面的 `message_delta` 取。单个 SSE 事件超过第 4 步的观察预算时，练习会保留已取得的计数，对这一尝试保守地留空金额。

```diff
--- a/internal/gateway/observation.go
+++ b/internal/gateway/observation.go
@@ -11,6 +11,7 @@
 )
 
 type observation struct {
+	billing                         meter
 	protocol, outcome, finishReason string
 	skipped, started, blockOpen     bool
 	nextBlock                       int
@@ -43,6 +44,7 @@
 
 func (o *observation) responseEnd(raw json.RawMessage, event string) error {
 	var v struct {
+		usageEnvelope
 		Status string
 		Error  json.RawMessage
 	}
@@ -55,6 +57,7 @@
 	default:
 		return errors.New("missing Responses terminal status")
 	}
+	o.billing.openAI(v.usageEnvelope, false)
 	if len(v.Error) > 0 && string(v.Error) != "null" {
 		o.outcome = "failed"
 	}
@@ -67,6 +70,7 @@
 		return o.responseEnd(body, "")
 	case messagesProtocol:
 		var m struct {
+			usageEnvelope
 			Type, Role string
 			Content    []object
 			Stop       string `json:"stop_reason"`
@@ -74,9 +78,11 @@
 		if json.Unmarshal(body, &m) != nil || m.Type != "message" || m.Role != "assistant" || m.Content == nil {
 			return errors.New("invalid Messages reply")
 		}
+		o.billing.messages(m.usageEnvelope, true)
 		return o.finish(m.Stop)
 	default:
 		var v struct {
+			usageEnvelope
 			Choices []struct {
 				Index   int
 				Finish  string `json:"finish_reason"`
@@ -90,6 +96,7 @@
 		if c.Index != 0 || !c.Message.matchesFinish(c.Finish) {
 			return errors.New("invalid Chat message or finish_reason")
 		}
+		o.billing.openAI(v.usageEnvelope, true)
 		return o.finish(c.Finish)
 	}
 }
@@ -106,6 +113,8 @@
 		return o.finish(o.finishReason)
 	}
 	var v struct {
+		usageEnvelope
+		Message         usageEnvelope
 		Type            string
 		Error, Response json.RawMessage
 		Choices         []struct {
@@ -128,6 +137,7 @@
 	}
 	switch o.protocol {
 	case chatProtocol:
+		o.billing.openAI(v.usageEnvelope, true)
 		for _, c := range v.Choices {
 			if c.Index != 0 {
 				return errors.New("unexpected choice index")
@@ -154,6 +164,7 @@
 				return errors.New("duplicate message_start")
 			}
 			o.started = true
+			o.billing.messages(v.Message, false)
 		case "content_block_start":
 			if !o.skipped && (!o.started || o.blockOpen || v.Index == nil || *v.Index != o.nextBlock) {
 				return errors.New("invalid block start")
@@ -177,6 +188,7 @@
 			if json.Unmarshal(v.Delta, &delta) != nil {
 				return errors.New("invalid message delta")
 			}
+			o.billing.messages(v.usageEnvelope, delta.Stop != "")
 			if delta.Stop != "" {
 				o.finishReason = delta.Stop
 			}
```

<a id="f-2-3"></a>

### 2.03　修改 `internal/gateway/protocol.go`

让调用方可以在 Chat 流请求中显式发送 `"stream_options":{"include_usage":true}`。沿用第 4 步的字段白名单，仅接受布尔值。调用方省略时按原样转发，能否取得计数取决于上游实际发来的事件。

```diff
--- a/internal/gateway/protocol.go
+++ b/internal/gateway/protocol.go
@@ -13,7 +13,16 @@
 	allowed := "model stream tools tool_choice metadata"
 	switch protocol {
 	case chatProtocol:
-		allowed += " messages n max_tokens max_completion_tokens"
+		allowed += " messages n max_tokens max_completion_tokens stream_options"
+		if raw := f["stream_options"]; raw != nil {
+			var opts object
+			if string(f["stream"]) != "true" || json.Unmarshal(raw, &opts) != nil || opts == nil || !onlyKeys(opts, "include_usage") {
+				return fmt.Errorf("stream_options requires a Chat stream and accepts only include_usage")
+			}
+			if v := opts["include_usage"]; v != nil && string(v) != "true" && string(v) != "false" {
+				return fmt.Errorf("include_usage must be boolean")
+			}
+		}
 	case responsesProtocol:
 		allowed += " input instructions store background previous_response_id conversation max_output_tokens"
 	case messagesProtocol:
```

<a id="f-2-4"></a>

### 2.04　修改 `examples/mock_native.py`

给 Chat 的普通响应添加固定计数。流式模式下，把 usage 放在选择项的结束事件与 `[DONE]` 之间，并遵守调用方的 `include_usage`。第 4 步的 Responses 和 Messages Mock 已提供本章需要的用量。

```diff
--- a/examples/mock_native.py
+++ b/examples/mock_native.py
@@ -70,8 +70,9 @@
         finish = "tool_calls" if use_tool else "stop"
         base = {"id": "chat-id", "created": 1, "model": body["model"],
                 "object": "chat.completion.chunk" if stream else "chat.completion"}
+        usage = {"prompt_tokens": 100, "completion_tokens": 10, "prompt_tokens_details": {"cached_tokens": 40}}
         if not stream:
-            self.emit({**base, "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
+            self.emit({**base, "usage": usage, "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
             return
         if use_tool:
             message["tool_calls"][0]["index"] = 0
@@ -83,6 +84,8 @@
             self.emit({**base, "choices": [{"index": 0, "delta": tail, "finish_reason": None}]}, True)
         time.sleep(0.15)
         self.emit({**base, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]}, True)
+        if body.get("stream_options", {}).get("include_usage"):
+            self.emit({**base, "choices": [], "usage": usage}, True)
         self.wfile.write(b"data: [DONE]\n\n")
 
     def response_api(self, body, stream):
```

## 3. 让请求和所有渠道尝试一起提交

<a id="f-3-1"></a>

### 3.01　新增 `migrations/001_practice_usage.sql`

从练习根目录执行 `mkdir -p migrations`，再写入下面的 SQL。父表的一行表示一条已经通过模型准入的请求。成功选中 A 或 B 才准备传输，同一请求可以有 0、1、2 条传输记录。子表以 `(request_id, attempt_no)` 为主键，外键约束每次尝试都属于一条请求。

数字放在两处各有用途。`tokens` 和 `pricing` 保存计数及价目快照，新增供应商细项时容易扩展。`cost` 使用 PostgreSQL 的十进制数类型，可以直接聚合。`upstream_status` 记录供应商响应头中的状态，连接失败时留空。一个已经返回 200 的流仍可能以 `interrupted` 或 `cancelled` 收尾。

```sql
BEGIN;
CREATE TABLE IF NOT EXISTS practice_requests (
    request_id text PRIMARY KEY,
    application_id text NOT NULL,
    key_id text NOT NULL,
    protocol text NOT NULL,
    alias text NOT NULL,
    started_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS practice_app_time ON practice_requests(application_id, started_at);
CREATE TABLE IF NOT EXISTS practice_attempts (
    request_id text NOT NULL REFERENCES practice_requests,
    attempt_no integer NOT NULL CHECK (attempt_no > 0),
    channel text NOT NULL,
    upstream_model text NOT NULL,
    execution_state text NOT NULL CHECK (execution_state IN ('not_sent','possibly_sent','response_received')),
    upstream_status integer,
    outcome text NOT NULL,
    tokens jsonb NOT NULL,
    pricing jsonb NOT NULL,
    cost_status text NOT NULL,
    cost numeric(20,9),
    PRIMARY KEY (request_id, attempt_no)
);
COMMIT;
```

<a id="f-3-2"></a>

### 3.02　新增 `internal/gateway/ledger.go`

`Save` 在同一事务里先插父行，再插全部子行。即使第二个 attempt 才遇到主键冲突，父行和第一个 attempt 也会一起回滚。整条成功记录用相同请求 ID 重复提交时，会得到冲突并保留原记录。如果提交时网络断开，应先按原 ID 核对父子行再决定是否补录；换一个 ID 重写会重复统计。

`Detail` 的 SQL 同时匹配服务端身份中的 `application_id` 和 `request_id`。`Summary` 先选当前应用最近 24 小时的父记录，再按 attempt 的计费依据和币种分组。逻辑请求数从父表取得，否则一次备用传输会把请求数也加一。`SUM(cost)` 只加已知金额；整组均为未知时结果是 `NULL`。响应额外返回未知费用尝试数，便于解释合计覆盖了多少调用。

```go
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Attempt struct {
	Number                             int
	Channel, Model, Execution, Outcome string
	Status                             *int
	Tokens                             Tokens
	Price                              Price
	CostStatus                         string
	Cost                               *string
}

type Record struct {
	ID, App, Key, Protocol, Alias string
	Started                       time.Time
	Attempts                      []Attempt
}

type Ledger interface {
	Save(context.Context, Record) error
	Detail(context.Context, string, string) (json.RawMessage, error)
	Summary(context.Context, string) (json.RawMessage, error)
}

type Store struct{ pool *pgxpool.Pool }

func OpenStore(ctx context.Context, dsn string) (*Store, error) {
	if dsn == "" {
		return nil, errors.New("set PRACTICE_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PRACTICE_DATABASE_URL syntax")
	}
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open usage pool: %w", err)
	}
	_, err = pool.Exec(ctx, `SELECT r.request_id,r.application_id,r.key_id,r.protocol,r.alias,r.started_at,
		a.attempt_no,a.channel,a.upstream_model,a.execution_state,a.upstream_status,a.outcome,
		a.tokens,a.pricing,a.cost_status,a.cost
		FROM practice_requests r JOIN practice_attempts a USING(request_id) LIMIT 0`)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("check connection and practice migration: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Save(ctx context.Context, r Record) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO practice_requests
			(request_id,application_id,key_id,protocol,alias,started_at) VALUES($1,$2,$3,$4,$5,$6)`,
			r.ID, r.App, r.Key, r.Protocol, r.Alias, r.Started)
		if err != nil {
			return fmt.Errorf("insert request: %w", err)
		}
		for _, a := range r.Attempts {
			_, err := tx.Exec(ctx, `INSERT INTO practice_attempts
				(request_id,attempt_no,channel,upstream_model,execution_state,upstream_status,outcome,tokens,pricing,cost_status,cost)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::text::numeric)`,
				r.ID, a.Number, a.Channel, a.Model, a.Execution, a.Status, a.Outcome, a.Tokens, a.Price, a.CostStatus, a.Cost)
			if err != nil {
				return fmt.Errorf("insert attempt %d: %w", a.Number, err)
			}
		}
		return nil
	})
}

func (s *Store) Detail(ctx context.Context, app, id string) (json.RawMessage, error) {
	var result json.RawMessage
	err := s.pool.QueryRow(ctx, `SELECT to_jsonb(r) || jsonb_build_object('attempts', COALESCE(
		(SELECT jsonb_agg((to_jsonb(a) - 'request_id') || jsonb_build_object('cost', a.cost::text)
		ORDER BY a.attempt_no) FROM practice_attempts a WHERE a.request_id=r.request_id),'[]'::jsonb))
		FROM practice_requests r WHERE r.application_id=$1 AND r.request_id=$2`, app, id).Scan(&result)
	return result, err
}

func (s *Store) Summary(ctx context.Context, app string) (json.RawMessage, error) {
	var result json.RawMessage
	err := s.pool.QueryRow(ctx, `WITH selected AS (
		SELECT request_id FROM practice_requests WHERE application_id=$1
		  AND started_at >= now() - interval '24 hours' AND started_at < now()
	), groups AS (
		SELECT pricing->>'basis' AS basis, pricing->>'currency' AS currency, count(*) AS attempts,
		  sum(cost)::text AS known_cost,
		  count(*) FILTER (WHERE cost IS NULL AND cost_status NOT IN ('not_billable','subscription')) AS unknown_cost_attempts,
		  count(*) FILTER (WHERE cost_status='subscription') AS subscription_attempts,
		  count(*) FILTER (WHERE execution_state='not_sent') AS not_sent_attempts
		FROM practice_attempts JOIN selected USING(request_id) GROUP BY 1,2
	)
	SELECT jsonb_build_object('requests',(SELECT count(*) FROM selected),
		'attempts',COALESCE(sum(attempts),0),
		'groups',COALESCE(jsonb_agg(to_jsonb(groups) ORDER BY basis,currency),'[]'::jsonb)) FROM groups`, app).Scan(&result)
	return result, err
}
```

<a id="f-3-3"></a>

### 3.03　新增 `internal/gateway/usage_http.go`

新增两个 GET 入口。`/gateway/v1/requests/{id}` 返回单次请求和有序 attempts；`/gateway/v1/usage` 返回当前应用最近 24 小时的汇总。这个练习版的汇总固定为 24 小时。拿到其他应用的合法请求 ID，也只能得到与不存在记录相同的 404。

```go
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const requestPrefix = "/gateway/v1/requests/"

func (s *Server) readUsage(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	app := caller(r).appID
	var raw json.RawMessage
	var err error
	if r.URL.RawQuery != "" {
		writeError(w, 400, "invalid_request", "query parameters are not supported")
		return
	}
	if r.URL.Path == "/gateway/v1/usage" {
		raw, err = s.ledger.Summary(ctx, app)
	} else {
		id := strings.TrimPrefix(r.URL.Path, requestPrefix)
		raw, err = s.ledger.Detail(ctx, app, id)
	}
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, 404, "not_found", "request not found")
	case err != nil:
		log.Printf("usage query application=%s: %v", app, err)
		writeError(w, 503, "usage_unavailable", "usage data unavailable")
	default:
		writeJSON(w, 200, raw)
	}
}
```

## 4. 把记录写在正确的生命周期上

<a id="f-4-1"></a>

### 4.01　修改 `internal/gateway/server.go`

将存储作为 `NewServer` 的必需参数。在现有路由外层给两个读入口加 `usage:read`，从鉴权上下文取应用 ID。生成和模型目录继续使用 `inference:invoke`。

```diff
--- a/internal/gateway/server.go
+++ b/internal/gateway/server.go
@@ -1,14 +1,17 @@
 package gateway
 
 import (
+	"errors"
 	"maps"
 	"net/http"
 	"slices"
+	"strings"
 )
 
 const chatPath = "/v1/chat/completions"
 
 type Server struct {
+	ledger      Ledger
 	routes      routeIndex
 	admission   *admission
 	channels    map[string]*channelState
@@ -20,7 +23,10 @@
 	channelKeys map[string]string
 }
 
-func NewServer(cfg *Config) (*Server, error) {
+func NewServer(cfg *Config, ledger Ledger) (*Server, error) {
+	if ledger == nil {
+		return nil, errors.New("usage ledger is required")
+	}
 	routes, err := cfg.compileRoutes()
 	if err != nil {
 		return nil, err
@@ -37,6 +43,7 @@
 		channels[ch.ID] = &channelState{capacity: ch.MaxInflight, policy: cfg.Breaker}
 	}
 	return &Server{
+		ledger:      ledger,
 		routes:      routes,
 		credentials: credentials,
 		channelKeys: channelKeys,
@@ -51,10 +58,20 @@
 
 func (s *Server) Handler() http.Handler {
 	generate := s.requireScope("inference:invoke", http.HandlerFunc(s.generate))
+	usage := s.requireScope("usage:read", http.HandlerFunc(s.readUsage))
 	models := s.requireScope("inference:invoke", http.HandlerFunc(s.listModels))
 	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
 		if r.URL.Path == "/v1/messages" {
 			w = &messagesWriter{w}
+		}
+		if r.URL.Path == "/gateway/v1/usage" || strings.HasPrefix(r.URL.Path, requestPrefix) {
+			if r.Method != http.MethodGet {
+				w.Header().Set("Allow", http.MethodGet)
+				writeError(w, 405, "method_not_allowed", "use GET")
+				return
+			}
+			usage.ServeHTTP(w, r)
+			return
 		}
 		switch r.URL.Path {
 		case "/healthz":
```

<a id="f-4-2"></a>

### 4.02　修改 `cmd/gateway/main.go`

从环境变量读取数据库连接串。打开连接池时探测本章用到的表和列。练习版启动前需要先执行 3.01 的建表 SQL，运行中单次写入失败由生成 Handler 单独处理。

```diff
--- a/cmd/gateway/main.go
+++ b/cmd/gateway/main.go
@@ -1,9 +1,11 @@
 package main
 
 import (
+	"context"
 	"flag"
 	"log"
 	"net/http"
+	"os"
 	"time"
 
 	"go_gateway/internal/gateway"
@@ -16,7 +18,14 @@
 	if err != nil {
 		log.Fatal(err)
 	}
-	app, err := gateway.NewServer(cfg)
+	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
+	ledger, err := gateway.OpenStore(ctx, os.Getenv("PRACTICE_DATABASE_URL"))
+	cancel()
+	if err != nil {
+		log.Fatal(err)
+	}
+	defer ledger.Close()
+	app, err := gateway.NewServer(cfg, ledger)
 	if err != nil {
 		log.Fatal(err)
 	}
```

<a id="f-4-3"></a>

### 4.03　修改 `internal/gateway/attempt.go`

把新 attempt 的创建放在 `RoundTrip` 紧前面。因无凭证、熔断或满载而跳过的渠道没有发起传输。初始化时记 `possibly_sent`，只有连接证据充分时才改为 `not_sent`，一旦收到上游响应头就改为 `response_received`。收到错误码、JSON 解析失败或 SSE 被截断，都无法推导出零费用。`defer` 在离开本次传输时填上已经观察到的 Token 和对应价目下的金额。

```diff
--- a/internal/gateway/attempt.go
+++ b/internal/gateway/attempt.go
@@ -13,7 +13,7 @@
 // Only a proven pre-connection failure is returned to the candidate loop.
 // All other paths finish the current logical request here.
 func (s *Server) tryTarget(w http.ResponseWriter, r *http.Request, ctx context.Context,
-	input *generationRequest, chosen target, ch *channelState, epoch uint64) error {
+	input *generationRequest, chosen target, ch *channelState, epoch uint64, record *Record) error {
 	result := neutral
 	var delay time.Duration
 	defer func() { ch.release(epoch, result, delay, time.Now()) }()
@@ -55,17 +55,32 @@
 		out.Header.Set("Authorization", "Bearer "+key)
 	}
 
+	record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
+		Channel: chosen.channel, Model: chosen.model, Price: chosen.price, Execution: "possibly_sent", Outcome: "failed"})
+	a := &record.Attempts[len(record.Attempts)-1]
+	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
+	defer func() {
+		a.Tokens = obs.billing.tokens
+		a.CostStatus, a.Cost = a.Price.cost(obs.billing, input.protocol, a.Model, a.Execution, obs.skipped)
+	}()
 	resp, err := s.transport.RoundTrip(out)
 	if err != nil {
+		if requested.Load() && !acquired.Load() {
+			a.Execution = "not_sent"
+		}
+		if r.Context().Err() != nil {
+			a.Outcome = "cancelled"
+		}
 		if ctx.Err() == nil {
 			result = failed
-			if requested.Load() && !acquired.Load() {
+			if a.Execution == "not_sent" {
 				return err
 			}
 		}
 		writeTransportError(w, r, err)
 		return nil
 	}
+	a.Execution, a.Status = "response_received", &resp.StatusCode
 	defer resp.Body.Close()
 	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
 		result, delay = s.relayStatus(w, resp)
@@ -73,8 +88,17 @@
 	}
 	src := &idleReader{Reader: resp.Body, idle: s.timeouts.Idle, cancel: cancel}
 	var abort bool
-	result, abort = s.relayPayload(w, r, ctx, input, resp, src)
+	result, abort = s.relayPayload(w, r, ctx, input, resp, src, obs)
+	if obs.Outcome() != "" {
+		a.Outcome = obs.Outcome()
+	} else if r.Context().Err() != nil {
+		a.Outcome = "cancelled"
+	}
 	if abort {
+		a.Outcome = "interrupted"
+		if r.Context().Err() != nil {
+			a.Outcome = "cancelled"
+		}
 		panic(http.ErrAbortHandler)
 	}
 	return nil
```

<a id="f-4-4"></a>

### 4.04　修改 `internal/gateway/proxy.go`

从补丁里的 `rec := Record{...}` 开始，沿着变量 `rec` 读三处：在哪里新建、在哪里把它的地址传给 `tryTarget`、在哪里把它交给 `ledger.Save`。最后一处写在 `defer` 里，动手时要区分注册收尾动作的位置和真正执行它的时刻。

`begin` 成功后生成 `X-Request-ID`。这里是本章统计的起点：鉴权失败、格式错误和准入拒绝都发生在此前；已准入、但所有渠道都被跳过的请求会产生一条没有 attempt 的父记录。每次真正发起传输都向同一个 `Record` 追加，备用传输沿用这个 ID。

收尾顺序很重要。先释放模型槽，再用独立的 3 秒时限保存记录，最后由原有 `defer leave` 释放 Handler 槽。`context.WithoutCancel` 让客户端断开后仍有机会保存部分用量。网络响应可能先于事务提交抵达客户端，因此按 ID 立即查询可能短暂返回 404。运行中数据库写失败会记录 `usage_persist_failed` 和请求 ID，已返回的模型结果继续有效。本练习没有持久重试队列，进程崩溃或入库失败可能留下统计缺口。

```diff
--- a/internal/gateway/proxy.go
+++ b/internal/gateway/proxy.go
@@ -2,6 +2,7 @@
 
 import (
 	"context"
+	"crypto/rand"
 	"errors"
 	"io"
 	"log"
@@ -45,13 +46,22 @@
 		writeError(w, 429, reason, "model request limit reached")
 		return
 	}
-	defer s.admission.end(app)
+	who := caller(r)
+	rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
+	w.Header().Set("X-Request-ID", rec.ID)
+	defer func() {
+		s.admission.end(app)
+		persist, stop := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
+		defer stop()
+		if err := s.ledger.Save(persist, rec); err != nil {
+			log.Printf("usage_persist_failed request_id=%s application=%s attempts=%d: %v", rec.ID, rec.App, len(rec.Attempts), err)
+		}
+	}()
 
-	attempts := 0
 	capacity := false
 	var connectErr error
 	for _, chosen := range input.route.targets {
-		if ctx.Err() != nil || attempts == s.maxAttempts {
+		if ctx.Err() != nil || len(rec.Attempts) == s.maxAttempts {
 			break
 		}
 		if !chosen.enabled || s.channelKeys[chosen.channel] == "" ||
@@ -64,8 +74,7 @@
 			capacity = capacity || reason == "channel_capacity"
 			continue
 		}
-		attempts++
-		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch)
+		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch, &rec)
 		if connectErr == nil {
 			return
 		}
@@ -109,7 +118,7 @@
 
 // abort is true when a committed response has to be truncated.
 func (s *Server) relayPayload(w http.ResponseWriter, r *http.Request, ctx context.Context,
-	input *generationRequest, resp *http.Response, src io.Reader) (result healthResult, abort bool) {
+	input *generationRequest, resp *http.Response, src io.Reader, obs *observation) (result healthResult, abort bool) {
 	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
 	expected := "application/json"
 	if input.stream {
@@ -120,7 +129,6 @@
 		writeError(w, 502, "upstream_protocol", "unexpected upstream content type or encoding")
 		return failed, false
 	}
-	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
 	deadline, _ := ctx.Deadline()
 	out := &payloadWriter{ResponseWriter: w, timeout: s.timeouts.Write, total: deadline}
 	if input.stream {
```

## 5. 让测试区分“算对了”和“存进去了”

<a id="f-5-1"></a>

### 5.01　修改练习里的 `internal/gateway/auth_test.go`

旧的 HTTP 测试只关注网络与鉴权路径，使用 5.03 的内存 `testLedger`。只有专门的数据库验收连接 PostgreSQL。

```diff
--- a/internal/gateway/auth_test.go
+++ b/internal/gateway/auth_test.go
@@ -38,7 +38,7 @@
 			cfg.Channels[i].BaseURL += "/v1"
 		}
 	}
-	s, err := NewServer(cfg)
+	s, err := NewServer(cfg, &testLedger{})
 	if err != nil {
 		t.Fatal(err)
 	}
@@ -115,7 +115,7 @@
 
 func TestIdentityInContext(t *testing.T) {
 	cfg := testConfig(t)
-	s, err := NewServer(cfg)
+	s, err := NewServer(cfg, &testLedger{})
 	if err != nil {
 		t.Fatal(err)
 	}
@@ -154,7 +154,7 @@
 		t.Run(tc.name, func(t *testing.T) {
 			cfg := testConfig(t)
 			tc.change(t, cfg)
-			if _, err := NewServer(cfg); err == nil {
+			if _, err := NewServer(cfg, &testLedger{}); err == nil {
 				t.Fatal("expected startup to fail")
 			}
 		})
```

<a id="f-5-2"></a>

### 5.02　修改练习里的 `internal/gateway/routing_test.go`

路由配置的失败用例也传入测试存储，确保错误仍来自被测的路由配置。

```diff
--- a/internal/gateway/routing_test.go
+++ b/internal/gateway/routing_test.go
@@ -164,7 +164,7 @@
 		t.Run(name, func(t *testing.T) {
 			cfg := testConfig(t)
 			change(cfg)
-			if _, err := NewServer(cfg); err == nil {
+			if _, err := NewServer(cfg, &testLedger{}); err == nil {
 				t.Fatal("expected startup failure")
 			}
 		})
```

<a id="f-5-3"></a>

### 5.03　新增练习文件 `internal/gateway/billing_test.go`

| 用例 | 用什么证据判断 |
| --- | --- |
| `TestPriceEvidence` | 手算缓存价和平价，验证缺失、已知零、矛盾计数、累计输出、TTL 分项与金额溢出 |
| `TestMeteredFallback` | 关闭 A 并让 B 接单，按响应的请求 ID 找到一条父记录，A 费用明确为零，B 按自己的平价算出 0.000390000 |
| `TestPostgresLedger` | 在真实 PostgreSQL 制造第二个 attempt 的约束错误，确认没有半条记录；重复保存成功记录后仍只有一份，其他应用查不到详情 |
| `TestPersistAfterDisconnect` | 客户端收到首帧后关闭连接，存储收到仍有效且有截止时间的上下文，最终金额为空；模拟存储报错后，另一条正常 JSON 请求仍返回原响应 |

```go
package gateway

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// The earlier HTTP tests exercise forwarding without opening a database.
type testLedger struct {
	mu      sync.Mutex
	records []Record
}

func (l *testLedger) Save(_ context.Context, r Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r)
	return nil
}
func (l *testLedger) Detail(context.Context, string, string) (json.RawMessage, error) {
	return nil, pgx.ErrNoRows
}
func (l *testLedger) Summary(context.Context, string) (json.RawMessage, error) {
	return json.RawMessage(`{}`), nil
}

func TestPriceEvidence(t *testing.T) {
	cfg := testConfig(t)
	prices, err := cfg.priceIndex()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, profile, raw, state, amount string }{
		{"cached subset", "openai-demo", `{"prompt_tokens":100,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":40}}`, "calculated", "0.000220000"},
		{"missing cache", "openai-demo", `{"prompt_tokens":100,"completion_tokens":10}`, "unknown_cache_breakdown", ""},
		{"flat without cache", "flat-demo", `{"prompt_tokens":100,"completion_tokens":10}`, "calculated", "0.000390000"},
		{"zero", "flat-demo", `{"prompt_tokens":0,"completion_tokens":0}`, "calculated", "0.000000000"},
		{"contradiction", "openai-demo", `{"prompt_tokens":2,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":4}}`, "invalid_usage", ""},
		{"bad output", "flat-demo", `{"prompt_tokens":2,"completion_tokens":-1}`, "invalid_usage", ""},
		{"overflow", "flat-demo", `{"prompt_tokens":9223372036854775807,"completion_tokens":1}`, "numeric_range", ""},
		{"no tariff", "no-price", `{"prompt_tokens":1,"completion_tokens":1}`, "unpriced", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var m meter
			m.openAI(usageEnvelope{Usage: json.RawMessage(tc.raw)}, true)
			state, amount := prices[tc.profile].cost(m, chatProtocol, "m", "response_received", false)
			if state != tc.state || (amount == nil) != (tc.amount == "") || amount != nil && *amount != tc.amount {
				t.Fatalf("state=%s amount=%v", state, amount)
			}
		})
	}
	var m meter
	m.messages(usageEnvelope{Usage: json.RawMessage(`{"input_tokens":4,"cache_read_input_tokens":2,"cache_creation_input_tokens":3,"cache_creation":{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":1},"output_tokens":1}`)}, false)
	if m.tokens.Input == nil || *m.tokens.Input != 9 || m.tokens.Output != nil {
		t.Fatalf("partial usage: %+v", m.tokens)
	}
	m.messages(usageEnvelope{Usage: json.RawMessage(`{"output_tokens":3}`)}, true)
	state, cost := prices["messages-demo"].cost(m, messagesProtocol, "m", "response_received", false)
	if state != "calculated" || cost == nil || *cost != "0.000071100" {
		t.Fatalf("TTL cost: %s %v", state, cost)
	}
	m.reported = "different-model"
	if state, _ := prices["messages-demo"].cost(m, messagesProtocol, "m", "response_received", false); state != "model_mismatch" {
		t.Fatal(state)
	}
}

func TestMeteredFallback(t *testing.T) {
	cfg := testConfig(t)
	off := httptest.NewServer(http.NotFoundHandler())
	off.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"model":"mock-b-general","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":10}}`)
	}))
	defer b.Close()
	cfg.Channels[0].BaseURL, cfg.Channels[1].BaseURL = off.URL+"/v1", b.URL+"/v1"
	l := &testLedger{}
	s, err := NewServer(cfg, l)
	if err != nil {
		t.Fatal(err)
	}
	w := postChat(s.Handler())
	if w.Code != 200 || len(l.records) != 1 {
		t.Fatalf("response=%d records=%d", w.Code, len(l.records))
	}
	r := l.records[0]
	if w.Header().Get("X-Request-ID") != r.ID || r.App != "writer" || len(r.Attempts) != 2 {
		t.Fatalf("record: %+v", r)
	}
	a, backup := r.Attempts[0], r.Attempts[1]
	if a.Execution != "not_sent" || a.CostStatus != "not_billable" || a.Cost == nil || *a.Cost != "0.000000000" ||
		backup.Channel != "local-b" || backup.Execution != "response_received" || backup.Cost == nil || *backup.Cost != "0.000390000" {
		t.Fatalf("attempts: %+v", r.Attempts)
	}
}

func TestPostgresLedger(t *testing.T) {
	dsn := os.Getenv("PRACTICE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PRACTICE_TEST_DATABASE_URL to a migrated practice database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := OpenStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	app := rand.Text()
	r := Record{ID: rand.Text(), App: app, Key: "test-key", Protocol: chatProtocol, Alias: "general-chat", Started: time.Now()}
	amount := "0.000390000"
	in, out := int64(100), int64(10)
	a := Attempt{Tokens: Tokens{Input: &in, Output: &out}, Number: 1, Channel: "local-b", Model: "mock-b-general", Execution: "response_received", Outcome: "completed",
		Price: Price{ID: "flat-demo", Version: "v1", Basis: "token", Strategy: "flat", Currency: "USD", Input: "3", Output: "9"}, CostStatus: "calculated", Cost: &amount}
	r.Attempts = []Attempt{a, a} // Duplicate attempt_no makes the second INSERT fail.
	if err := s.Save(ctx, r); err == nil {
		t.Fatal("expected constraint error")
	}
	if _, err := s.Detail(ctx, app, r.ID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("partial transaction: %v", err)
	}
	r.Attempts = r.Attempts[:1]
	if err := s.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, r); err == nil {
		t.Fatal("same request_id was saved twice")
	}
	if _, err := s.Detail(ctx, "other-"+app, r.ID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("detail crossed applications")
	}
	raw, err := s.Detail(ctx, app, r.ID)
	if err != nil || !strings.Contains(string(raw), amount) || !strings.Contains(string(raw), "flat-demo") {
		t.Fatalf("detail: %s %v", raw, err)
	}
	raw, err = s.Summary(ctx, app)
	var totals struct{ Requests, Attempts int }
	if err != nil || json.Unmarshal(raw, &totals) != nil || totals.Requests != 1 || totals.Attempts != 1 {
		t.Fatalf("totals: %s %v", raw, err)
	}
}

type failingLedger struct {
	testLedger
	saved chan Record
}

func (l *failingLedger) Save(ctx context.Context, r Record) error {
	if ctx.Err() == nil {
		if _, bounded := ctx.Deadline(); bounded {
			l.saved <- r
		}
	}
	return errors.New("simulated store outage")
}

func TestPersistAfterDisconnect(t *testing.T) {
	cfg := testConfig(t)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Header.Get("Accept") == "application/json" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, okChat)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, ": first frame\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer up.Close()
	cfg.Channels[0].BaseURL = up.URL + "/v1"
	l := &failingLedger{saved: make(chan Record, 2)}
	s, err := NewServer(cfg, l)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(s.Handler())
	defer front.Close()
	req, err := http.NewRequest("POST", front.URL+chatPath, strings.NewReader(`{"model":"general-chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
	resp, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	select {
	case r := <-l.saved:
		if len(r.Attempts) != 1 || r.Attempts[0].Outcome != "cancelled" || r.Attempts[0].Cost != nil {
			t.Fatalf("cancelled record: %+v", r)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no save with a live, bounded context")
	}
	if w := postChat(s.Handler()); w.Code != 200 || w.Body.String() != okChat {
		t.Fatalf("store error changed output: %d %s", w.Code, w.Body)
	}
}
```

<a id="f-5-4"></a>

### 5.04　新增 `examples/check_usage.py`

逐一请求三个模型入口，每个协议跑普通 JSON 和 SSE。脚本从返回头取得 ID，再轮询详情直到事务可见。随后补两条未知费用场景：Chat 流没有请求 usage；`code-chat` 返回 Token 但没有配置价格。最后使用 observer 的 Key 读取 writer 的记录，核实 SQL 的隔离条件。

```python
"""Run against the isolated chapter-6 gateway and its three local mocks."""
import json
import os
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

origin = os.getenv("GATEWAY_ORIGIN", "http://127.0.0.1:8080")
writer = os.environ["PRACTICE_WRITER_KEY"]
observer = os.environ["PRACTICE_OBSERVER_KEY"]

def call(path, body=None, key=writer):
    data = None if body is None else json.dumps(body).encode()
    request = Request(origin + path, data=data, headers={
        "Authorization": "Bearer " + key, "Content-Type": "application/json",
    })
    try:
        with urlopen(request, timeout=6) as response:
            return response.status, response.headers, response.read()
    except HTTPError as error:
        with error:
            return error.code, error.headers, error.read()

def detail(request_id):
    path = "/gateway/v1/requests/" + request_id
    for _ in range(100):
        status, _, data = call(path)
        if status == 200:
            return json.loads(data)
        if status != 404:
            raise RuntimeError((status, data))
        time.sleep(0.05)
    raise RuntimeError("request not visible after five seconds: " + request_id)

def summary():
    status, _, data = call("/gateway/v1/usage")
    assert status == 200, (status, data)
    return json.loads(data)

before = summary()
chat = {"model": "general-chat", "messages": [{"role": "user", "content": "hi"}]}
cases = [
    ("/v1/chat/completions", chat, 100, 10, "0.000220000"),
    ("/v1/responses", {"model": "general-response", "input": "hi"}, 4, 2, "0.000030000"),
    ("/v1/messages", {**chat, "model": "claude-text", "max_tokens": 32}, 6, 3, "0.000057600"),
]
for path, base, input_total, output, amount in cases:
    for stream in (False, True):
        body = {**base, "stream": stream}
        if stream and path == "/v1/chat/completions":
            body["stream_options"] = {"include_usage": True}
        status, headers, data = call(path, body)
        assert status == 200 and (not stream or b"data:" in data), (path, status, data)
        request_id = headers["X-Request-ID"]
        record = detail(request_id)
        attempt, = record["attempts"]
        assert record["application_id"] == "writer" and record["request_id"] == request_id
        assert attempt["execution_state"] == "response_received" and attempt["outcome"] == "completed"
        assert (attempt["tokens"]["input_total"], attempt["tokens"]["output_total"]) == (input_total, output)
        assert (attempt["cost_status"], attempt["cost"]) == ("calculated", amount), attempt
        print(path, "SSE" if stream else "JSON", input_total, output, amount, request_id)

for body, expected in [({**chat, "stream": True}, "unknown_usage"),
                       ({**chat, "model": "code-chat"}, "unpriced")]:
    status, headers, _ = call("/v1/chat/completions", body)
    assert status == 200
    attempt, = detail(headers["X-Request-ID"])["attempts"]
    assert attempt["cost_status"] == expected and attempt["cost"] is None

status, _, _ = call("/gateway/v1/requests/" + request_id, key=observer)
assert status == 404, "a different application could read this request"
after = summary()
assert after["requests"] - before["requests"] == 8 and after["attempts"] - before["attempts"] == 8
print(json.dumps(after, ensure_ascii=False, indent=2))
```

## 本步代码里的对象与方法

| 对象 | 作用域 | 核对值 |
| --- | --- | --- |
| `Record` | 每个通过模型准入的 POST 一份 | `request_id`、已认证应用与 Key 的 ID、协议和公开别名 |
| `Attempt` | 每次真正发起的渠道传输一份 | 尝试序号、实际渠道与模型、执行状态、终态、计数与价格快照 |
| `meter` | 一个 attempt 内的观察状态 | 同一协议的 JSON 和 SSE 应得到相同口径的最终 Token 数 |
| `Price.cost` | 对该 attempt 收尾时调用 | 金额或未知原因，按计费依据决定能否求和 |
| `Store.Save / Detail / Summary` | 一次写事务或一次查询快照 | 事务整体成功，查询始终附带应用条件 |

## 本步核心原理

| 事实 | 用量与费用应该怎样记录 |
| --- | --- |
| A 拨号失败，已证明未发送，A 绑定 Token 价目 | `execution_state=not_sent`，费用 `0.000000000`，Token 计数仍可为空 |
| A 收到请求后连接断开，未取得 usage | `possibly_sent` 或已收到响应头的 `response_received`，金额为空 |
| 供应商明确报告输入 0、输出 0，适用普通平价 | 金额可以算出零，`cost_status=calculated` |
| 有完整输入与输出，但缓存价缺失命中数 | 保留输入、输出，金额为空，记录 `unknown_cache_breakdown` |
| 有 Token 数但候选为 `unpriced`，或采用订阅计费 | 保留计数，金额为空。订阅尝试单列，未知费用计数排除订阅 |
| 网关回包成功、存储失败 | HTTP 成功与统计缺口可以同时出现。以保存成功的记录作为查询范围 |

本章读取供应商报告的用量。请求或响应文本的字节数不能推导出供应商最终采用的 Token 数。金额是应用价目快照的计算结果，真实供应商账单另有其适用条款。

## 写完怎么验证

**准备独立练习库。** 在练习根目录、同一个终端依次运行。Docker 会随机分配一个仅监听回环地址的端口，下面的 `practice_db` 只指向这次新建的容器。

```sh
go mod tidy
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
practice_db="$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:16.16)"
for n in $(seq 1 40); do
  if docker exec "$practice_db" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
  sleep 0.5
done
practice_port="$(docker port "$practice_db" 5432/tcp | cut -d: -f2)"
export PRACTICE_DATABASE_URL="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$practice_port/postgres?sslmode=disable"
export PRACTICE_TEST_DATABASE_URL="$PRACTICE_DATABASE_URL"
docker exec -i "$practice_db" psql -X -v ON_ERROR_STOP=1 -U postgres < migrations/001_practice_usage.sql
```

**运行 Go 验收。** 第三条运行前五步与本步的全部测试。最后一条应明确显示 `PASS: TestPostgresLedger`；缺少测试库连接变量时，该用例会显示 `SKIP`。

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
go test -v -count=1 ./internal/gateway -run '^Test(PriceEvidence|MeteredFallback|PostgresLedger|PersistAfterDisconnect)$'
```

**用真正的 HTTP 请求和数据库核对。** 确认端口 8080、18081、18082 和 18083 空闲。复制整段执行，结束时只关闭本段启动的网关和 Mock，数据库留给下一段 SQL 复查。

```sh
(
  set -eu
  run_dir="$(mktemp -d)"
  export PRACTICE_ADMIN_KEY="$(openssl rand -hex 32)"
  export PRACTICE_WRITER_KEY="$(openssl rand -hex 32)"
  export PRACTICE_OBSERVER_KEY="$(openssl rand -hex 32)"
  export PRACTICE_UPSTREAM_KEY="$(openssl rand -hex 32)"
  export PRACTICE_UPSTREAM_B_KEY="$(openssl rand -hex 32)"
  export PRACTICE_MESSAGES_KEY="$(openssl rand -hex 32)"
  export GATEWAY_ORIGIN=http://127.0.0.1:8080
  go build -o "$run_dir/gateway" ./cmd/gateway
  python3 -u examples/mock_native.py >"$run_dir/mock.log" 2>&1 &
  mock_pid=$!
  "$run_dir/gateway" -config config.example.yaml >"$run_dir/gateway.log" 2>&1 &
  gw_pid=$!
  trap 'kill "$gw_pid" "$mock_pid" 2>/dev/null || true; wait 2>/dev/null || true' EXIT
  for n in $(seq 1 50); do
    if grep -q 'mock listeners ready' "$run_dir/mock.log" && curl -fs "$GATEWAY_ORIGIN/healthz" >/dev/null; then break; fi
    sleep 0.1
  done
  grep -q 'mock listeners ready' "$run_dir/mock.log"
  curl -fs "$GATEWAY_ORIGIN/healthz" >/dev/null
  python3 examples/check_usage.py
)
```

在新的练习库中，writer 应有 **8 条请求、8 次传输**。Chat、Responses、Messages 的 JSON 与 SSE 各重复一次，六条有价记录的金额依次为 `0.000220000`、`0.000030000`、`0.000057600`，每种金额出现两次。Token/USD 组共有 7 次尝试，6 次有已知金额，合计 **0.000615200 USD**，另一次缺 usage。`unpriced` 组有 1 次，已知金额合计为 `null`。多次执行脚本会累积同一 writer 的历史，脚本按执行前后的差值核对新增条数。

**直接查库。** 此时网关已退出。下面的 SQL 可以独立读出相同的明细，并核对价格版本和缺失金额。最后一条命令结束本次临时数据库容器，容器与练习数据会一并清理。

```sh
docker exec -i "$practice_db" psql -X -v ON_ERROR_STOP=1 -U postgres <<'SQL'
SELECT r.request_id, r.alias, a.attempt_no, a.channel, a.execution_state,
       a.tokens->>'input_total' AS input, a.tokens->>'output_total' AS output,
       a.pricing->>'id' AS price_id, a.pricing->>'version' AS price_version,
       a.cost_status, a.cost
FROM practice_requests r LEFT JOIN practice_attempts a USING (request_id)
WHERE r.application_id = 'writer'
ORDER BY r.started_at, a.attempt_no;
SQL
docker stop "$practice_db"
unset POSTGRES_PASSWORD PRACTICE_DATABASE_URL PRACTICE_TEST_DATABASE_URL
```

**对照完整项目。** 练习把入库和按应用读取走通。仓库的完整实现还支持按 run 和自定义时间范围汇总、价目适用的模型与服务层级列表，以及数据库故障状态监测。对应实现见[计量与协议终态](../internal/gateway/usage.go)、[价格适用条件](../internal/gateway/pricing.go)、[事务和汇总 SQL](../internal/gateway/store.go)、[运维手册](../docs/operations.md)。

**本章实测。** 从第 1～5 篇还原练习工程，再应用本章代码块。Go 1.27.5 的构建、`go vet` 和全量 `go test -race -count=1 ./...` 通过，事务回滚用例在 PostgreSQL 16.16 上通过。对本机 Mock 发出的八条 HTTP 请求全部入库。退出网关后直接查询，仍能读到六笔已知金额，以及原因分别为 `unknown_usage`、`unpriced` 的两笔空金额。

## 本步完成检查清单

- [ ] 能从一个 `X-Request-ID` 解释逻辑请求数、渠道传输次数、哪个渠道实际产生了可计算的费用。
- [ ] 三种协议的 JSON 与 SSE 均能从回包走到数据库；Messages 首帧输出和终帧累计输出没有重复相加。
- [ ] 能在查询结果里分别指出已计算的零、确认未发送的零、未知费用与无价目。
- [ ] 重复保存不会重复累计，子记录写失败时父记录也不可见，另一个应用查不到该记录。
- [ ] 能用 SQL 在网关退出后查回实际渠道、计数、价格版本和金额。

下一步进入 [网关可观测性与生产部署](07-网关可观测性与生产部署.md)。当一次调用产生了模型返回、协议终态和持久化结果三个信号，第 7 步就可以分别观察它们。

## 七步学习路线

1. [工程骨架与 HTTP 反向代理](01-工程骨架与HTTP反向代理.md)
2. [配置管理与应用鉴权](02-配置管理与应用鉴权.md)
3. [多渠道管理与模型路由](03-多渠道管理与模型路由.md)
4. [多协议适配与 SSE 流式转发](04-多协议适配与SSE流式转发.md)
5. [限流与熔断及故障处理](05-限流与熔断及故障处理.md)
6. **Token 计量与成本持久化（本章）**
7. [网关可观测性与生产部署](07-网关可观测性与生产部署.md)
