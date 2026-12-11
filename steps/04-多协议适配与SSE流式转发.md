# 第 4 步｜多协议适配与 SSE 流式转发

第 3 步的网关要等整个 JSON 到齐，才把回复交给客户端。这次让模拟模型先说半句话，再继续生成。客户端可以立刻读到首个事件，也可以在读到它之后关闭连接。再往前走一步：模型把工具参数拆成两个事件，客户端收到完整调用后执行本地函数，带着原调用 ID 把结果发回模型。

## 请求怎么走，这一步改哪里

**先跟一条请求。** 让客户端发一条带 `stream: true` 的 Chat。鉴权后，`generate` 调 `readRequest` 读入协议、别名和流式要求，再用 `selectTarget` 找到匹配渠道。上游响应到达后，`generate` 根据流式标记和响应类型走进 `relaySSE`。客户端可以在模型仍在生成时读到已经刷出的片段。

**这次改请求和响应两端。** 在请求端，把上章只懂 Chat 的 `readChat` 换成按入口理解 Chat、Responses、Messages 的 `readRequest`，协议专属字段交给 `protocol.go` 校验。可以把三个入口想成三个 Controller 方法，共用转发流程，各自遵守自己的请求契约。在响应端，普通 JSON 仍读完整个正文，SSE 则由 `stream.go` 写出并刷新字节，`observation.go` 从完整事件里识别生成结局。

**动手先追一条流。** 写代理时先标出“读请求 → 选渠道 → 调上游”这三处旧逻辑，再找本章新增的 `if input.stream` 回包分支。工具调用留到一条流能跑通以后再练：执行本地工具的是示例客户端，它会带着调用 ID 和工具结果发起下一次 HTTP 请求。

## 按职责动手写

| 动手顺序与职责 | 要完成的功能 | 按顺序打开的文件 |
| --- | --- | --- |
| 1. 协议入口与路由 | 让协议参与选路、鉴权、错误返回和模型目录 | [配置](#f-1-1)、[路由](#f-1-2)、[错误结构](#f-1-3)、[应用鉴权](#f-1-4)、[Server](#f-1-5) |
| 2. 协议入参校验 | 检查协议专属字段、模型权限和客户端传来的完整历史 | [protocol.go](#f-2-1)、[request.go](#f-2-2) |
| 3. 上游调用与响应写回 | 区分生成结局和 HTTP 状态，按原始字节转发 SSE | [observation.go](#f-3-1)、[stream.go](#f-3-2)、[proxy.go](#f-3-3) |
| 4. HTTP 验收 | 保留前三章的回归用例，在回环 HTTP 上验证首帧、截断和取消 | [鉴权测试](#f-4-1)、[代理测试](#f-4-2)、[路由测试](#f-4-3)、[协议与流测试](#f-4-4) |
| 5. SDK 客户端联调 | 启动模拟供应商，用两个官方 Python SDK 跑三种工具闭环 | [模拟服务](#f-5-1)、[SDK 客户端](#f-5-2) |

## 本步完成后的项目文件树

从第 3 步通过验收的 `go-gateway-practice/` 继续。网关仍用 Go 1.26 和现有 YAML 依赖，无需数据库。SDK 联调用 Python 3.11～3.13，本章命令使用 Python 3.13 和 uv 的脚本依赖环境。只运行网关和 Go 测试时，无需 Python SDK。

```text
go-gateway-practice/
├── go.mod                        # 沿用第 2 步
├── go.sum                        # 沿用第 2 步
├── config.example.yaml           # 本步修改 · 1.01
├── cmd/
│   ├── gateway/main.go           # 沿用第 2 步
│   └── mockupstream/main.go      # 沿用第 3 步，仍可单独练习 Chat JSON
├── internal/gateway/
│   ├── config.go                 # 沿用第 3 步
│   ├── routing.go                # 本步修改 · 1.02
│   ├── errors.go                 # 本步修改 · 1.03
│   ├── auth.go                   # 本步修改 · 1.04
│   ├── server.go                 # 本步修改 · 1.05
│   ├── protocol.go               # 本步新增 · 2.01
│   ├── request.go                # 本步修改 · 2.02
│   ├── observation.go            # 本步新增 · 3.01
│   ├── stream.go                 # 本步新增 · 3.02
│   ├── proxy.go                  # 本步修改 · 3.03
│   ├── auth_test.go              # 本步修改 · 4.01
│   ├── proxy_test.go             # 本步修改 · 4.02
│   ├── routing_test.go           # 本步修改 · 4.03
│   └── stream_test.go            # 本步新增 · 4.04
└── examples/
    ├── mock_native.py            # 本步新增 · 5.01
    └── tools_demo.py             # 本步新增 · 5.02
```

## 1. 让一个入口只转发它自己的协议

先记住三个模型入口。三个请求都经过同一个网关，但供应商收到的地址、凭证和正文契约各自独立。

| 客户端 POST | 示例公开别名 | 网关发给供应商 | 本章的协议约束 |
| --- | --- | --- | --- |
| `/v1/chat/completions` | `general-chat` | OpenAI base URL 已含 `/v1`，追加 `/chat/completions`，发 Bearer | 只允许一个 choice |
| `/v1/responses` | `general-response` | 同一类 base URL，追加 `/responses`，发 Bearer | 客户端携带完整历史，网关写入 `store:false` |
| `/v1/messages` | `claude-text` | 从 Anthropic origin 追加 `/v1/messages`，发 `x-api-key` 与 `anthropic-version` | 版本限定 `2023-06-01`，拒绝 Beta，要求正整数 `max_tokens` |

<a id="f-1-1"></a>

### 1.01　修改 `config.example.yaml`

保留 A、B 的两个 Chat 路由，让它们也能服务 Responses；增加监听 18083 的 Messages 渠道 C。路由列出对外承诺的能力，每个候选至少要覆盖这些能力。`code-chat` 故意只开放文本和函数工具，后面会用它验证流式请求能在出站前被拒绝。

```yaml
server:
  listen: "127.0.0.1:8080"
admin:
  read_key_env: PRACTICE_ADMIN_KEY

applications:
  - id: writer
    allowed_models: [general-chat, code-chat, general-response, claude-text]
  - id: observer
    allowed_models: [code-chat]
gateway_keys:
  - id: writer-main
    application_id: writer
    secret_env: PRACTICE_WRITER_KEY
    enabled: true
    scopes: ["inference:invoke"]
  - id: observer-main
    application_id: observer
    secret_env: PRACTICE_OBSERVER_KEY
    enabled: true
    scopes: ["inference:invoke"]

channels:
  - id: local-a
    provider: openai_compatible
    protocols: [chat_completions, responses]
    base_url: "http://127.0.0.1:18081/v1"
    credentials: {type: api_key, secret_env: PRACTICE_UPSTREAM_KEY}
    enabled: true
  - id: local-b
    provider: openai_compatible
    protocols: [chat_completions, responses]
    base_url: "http://127.0.0.1:18082/v1"
    credentials: {type: api_key, secret_env: PRACTICE_UPSTREAM_B_KEY}
    enabled: true

  - id: local-c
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
      - {channel: local-a, capabilities: [text, streaming, function_calling], upstream_model: mock-a-general}
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-general}
  - protocol: chat_completions
    model: code-chat
    capabilities: [text, function_calling]
    candidates:
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-code}
  - protocol: responses
    model: general-response
    capabilities: [text, streaming, function_calling]
    candidates:
      - {channel: local-a, capabilities: [text, streaming, function_calling], upstream_model: mock-a-response}
      - {channel: local-b, capabilities: [text, streaming, function_calling], upstream_model: mock-b-response}
  - protocol: anthropic_messages
    model: claude-text
    capabilities: [text, streaming, function_calling]
    candidates:
      - {channel: local-c, capabilities: [text, streaming, function_calling], upstream_model: mock-c-message}
```

<a id="f-1-2"></a>

### 1.02　修改 `internal/gateway/routing.go`

原来的 `(protocol, alias)` 键现在派上用场。索引值增加整条路由的 `stream`、`tools` 能力，候选则保留各自的真实模型、地址和默认版本。OpenAI 渠道的本地 base URL 要带 `/v1`，本章 Anthropic 渠道使用没有路径的本地 origin。

```go
package gateway

import (
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strings"
)

const (
	chatProtocol      = "chat_completions"
	responsesProtocol = "responses"
	messagesProtocol  = "anthropic_messages"
	messagesVersion   = "2023-06-01"
)

var entryProtocol = map[string]string{chatPath: chatProtocol, "/v1/responses": responsesProtocol, "/v1/messages": messagesProtocol}
var suffix = map[string]string{chatProtocol: "/chat/completions", responsesProtocol: "/responses", messagesProtocol: "/v1/messages"}

type Channel struct {
	ID        string   `yaml:"id"`
	Provider  string   `yaml:"provider"`
	Protocols []string `yaml:"protocols"`
	BaseURL   string   `yaml:"base_url"`
	Options   struct {
		DefaultVersion string `yaml:"default_version"`
	} `yaml:"protocol_options"`
	Enabled     bool `yaml:"enabled"`
	Credentials struct {
		Type      string `yaml:"type"`
		SecretEnv string `yaml:"secret_env"`
	} `yaml:"credentials"`
}

type Route struct {
	Protocol     string      `yaml:"protocol"`
	Alias        string      `yaml:"model"`
	Capabilities []string    `yaml:"capabilities"`
	Candidates   []Candidate `yaml:"candidates"`
}

type Candidate struct {
	Capabilities []string `yaml:"capabilities"`
	Channel      string   `yaml:"channel"`
	Model        string   `yaml:"upstream_model"`
}

type routeKey struct{ protocol, alias string }

type target struct {
	channel, url, model, version string
	enabled                      bool
}

type modelRoute struct {
	targets       []target
	stream, tools bool
}
type routeIndex map[routeKey]modelRoute

func validCaps(caps []string) bool {
	if !slices.Contains(caps, "text") {
		return false
	}
	for _, c := range caps {
		if c != "text" && c != "streaming" && c != "function_calling" {
			return false
		}
	}
	return true
}

func (cfg *Config) compileRoutes() (routeIndex, error) {
	channels := make(map[string]Channel)
	for _, ch := range cfg.Channels {
		if !identifier.MatchString(ch.ID) || channels[ch.ID].ID != "" {
			return nil, fmt.Errorf("invalid or duplicate channel %q", ch.ID)
		}
		basePath := "/v1"
		if len(ch.Protocols) == 0 || ch.Credentials.Type != "api_key" {
			return nil, fmt.Errorf("channel %s: missing protocols or API key configuration", ch.ID)
		}
		for _, p := range ch.Protocols {
			switch ch.Provider {
			case "openai_compatible":
				if (p != chatProtocol && p != responsesProtocol) || ch.Options.DefaultVersion != "" {
					return nil, fmt.Errorf("channel %s: incompatible OpenAI protocol/options", ch.ID)
				}
			case "anthropic":
				basePath = ""
				if p != messagesProtocol || (ch.Options.DefaultVersion != "" && ch.Options.DefaultVersion != messagesVersion) {
					return nil, fmt.Errorf("channel %s: unsupported Messages protocol/version", ch.ID)
				}
			default:
				return nil, fmt.Errorf("channel %s: unknown provider", ch.ID)
			}
		}
		u, err := url.Parse(ch.BaseURL)
		if err != nil || u.Scheme != "http" || u.User != nil || u.Path != basePath ||
			u.RawPath != "" || strings.ContainsAny(ch.BaseURL, "?#") {
			return nil, fmt.Errorf("channel %s: invalid local mock base URL for this provider", ch.ID)
		}
		addr, err := netip.ParseAddrPort(u.Host)
		if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
			return nil, fmt.Errorf("channel %s: expected a loopback IP and a nonzero port", ch.ID)
		}
		channels[ch.ID] = ch
	}
	index := make(routeIndex)
	for _, r := range cfg.Routes {
		key := routeKey{r.Protocol, r.Alias}
		if suffix[r.Protocol] == "" || !validCaps(r.Capabilities) || !identifier.MatchString(r.Alias) || index[key].targets != nil || len(r.Candidates) == 0 {
			return nil, fmt.Errorf("invalid or duplicate route %s/%s", r.Protocol, r.Alias)
		}
		seen := make(map[string]bool)
		route := modelRoute{stream: slices.Contains(r.Capabilities, "streaming"), tools: slices.Contains(r.Capabilities, "function_calling")}
		enabled := false
		for _, candidate := range r.Candidates {
			ch, ok := channels[candidate.Channel]
			if !ok || !slices.Contains(ch.Protocols, r.Protocol) || !validCaps(candidate.Capabilities) || seen[ch.ID] || !identifier.MatchString(candidate.Model) {
				return nil, fmt.Errorf("route %s: invalid candidate %q", r.Alias, candidate.Channel)
			}
			for _, c := range r.Capabilities {
				if !slices.Contains(candidate.Capabilities, c) {
					return nil, fmt.Errorf("route %s: channel %s lacks %s", r.Alias, ch.ID, c)
				}
			}
			seen[ch.ID] = true
			route.targets = append(route.targets, target{
				channel: ch.ID, url: ch.BaseURL + suffix[r.Protocol], version: ch.Options.DefaultVersion,
				model: candidate.Model, enabled: ch.Enabled,
			})
			enabled = enabled || ch.Enabled
		}
		index[key] = route
		if !enabled {
			return nil, fmt.Errorf("route %s has no enabled candidate", r.Alias)
		}
	}
	if len(index) == 0 {
		return nil, fmt.Errorf("at least one route is required")
	}
	return index, nil
}

func (routes routeIndex) checkModels(id string, aliases []string) error {
	for _, alias := range aliases {
		found := false
		for key := range routes {
			if key.alias == alias {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s: unknown model alias %q", id, alias)
		}
	}
	return nil
}

func (s *Server) selectTarget(input *generationRequest) (target, bool) {
	for _, candidate := range input.route.targets {
		if input.protocol == messagesProtocol && input.version == "" && candidate.version == "" {
			continue
		}
		if candidate.enabled && s.channelKeys[candidate.channel] != "" {
			return candidate, true
		}
	}
	return target{}, false
}
```

请求明确给出受支持的 Messages 版本时，可以选用没有默认版本的兼容渠道；请求省略版本时，只能选提供默认版本的候选。出站 Header 使用**实际选中的**候选配置。若只有没有默认版本的候选，本章会提示客户端补版本。配置未通过、当前身份无模型权限、候选暂时没有凭证，分别在不同阶段处理。

<a id="f-1-3"></a>

### 1.03　修改 `internal/gateway/errors.go`

OpenAI 客户端读取 `error.code`，Anthropic 客户端还希望收到顶层 `type:"error"` 和协议定义的错误类型。Messages 入口用一个轻量 Writer 标识格式。`Unwrap` 很重要：`http.ResponseController` 可以一直找到底层支持 Flush 的 Writer。

```go
package gateway

import (
	"encoding/json"
	"net/http"
)

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	if _, ok := w.(*messagesWriter); ok {
		writeJSON(w, status, messagesError(status, code, message))
		return
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]string{"type": code, "code": code, "message": message},
	})
}

type messagesWriter struct{ http.ResponseWriter }

func (w *messagesWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func messagesError(status int, code, message string) any {
	kind := "api_error"
	switch status {
	case 400, 405, 408, 415:
		kind = "invalid_request_error"
	case 401:
		kind = "authentication_error"
	case 403:
		kind = "permission_error"
	case 404:
		kind = "not_found_error"
	case 413:
		kind = "request_too_large"
	case 429:
		kind = "rate_limit_error"
	case 503:
		kind = "overloaded_error"
	}
	return map[string]any{"type": "error", "error": map[string]string{"type": kind, "message": message, "code": code}}
}
```

<a id="f-1-4"></a>

### 1.04　修改 `internal/gateway/auth.go`

Anthropic SDK 把应用 Key 放在 `x-api-key`。仅在 Messages 入口增加这种入站凭证形式，沿用第 2 步的摘要比较、过期检查、scope 和模型交集。若同时存在 Bearer 和 `x-api-key`，两个值必须一致；歧义或重复的凭证返回 401。

```go
package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
)

type principal struct {
	appID, keyID string
	scopes       []string
	models       map[string]bool
}

type credential struct {
	identity principal
	digest   [sha256.Size]byte
	expires  *time.Time
}

type identityKey struct{}

func caller(r *http.Request) *principal {
	return r.Context().Value(identityKey{}).(*principal)
}

func loadCredentials(cfg *Config) ([]credential, map[string]string, error) {
	admin := os.Getenv(cfg.Admin.ReadKeyEnv)
	if admin == "" {
		return nil, nil, fmt.Errorf("set %s", cfg.Admin.ReadKeyEnv)
	}
	seen := map[[sha256.Size]byte]bool{sha256.Sum256([]byte(admin)): true}
	appModels := make(map[string][]string)
	for _, a := range cfg.Applications {
		appModels[a.ID] = a.Models
	}
	var credentials []credential
	now := time.Now()
	for _, k := range cfg.GatewayKeys {
		active := *k.Enabled && (k.Expires == nil || now.Before(*k.Expires))
		secret := os.Getenv(k.Env)
		if secret == "" {
			if active {
				return nil, nil, fmt.Errorf("key %s: set %s", k.ID, k.Env)
			}
			continue
		}
		digest := sha256.Sum256([]byte(secret))
		if seen[digest] {
			return nil, nil, fmt.Errorf("key %s reuses another credential", k.ID)
		}
		seen[digest] = true
		if !active {
			continue
		}
		p := principal{appID: k.App, keyID: k.ID, scopes: k.Scopes, models: make(map[string]bool)}
		for _, model := range appModels[k.App] {
			if k.Models == nil || slices.Contains(k.Models, model) {
				p.models[model] = true
			}
		}
		credentials = append(credentials, credential{identity: p, digest: digest, expires: k.Expires})
	}
	channelKeys := make(map[string]string)
	for _, ch := range cfg.Channels {
		key := os.Getenv(ch.Credentials.SecretEnv)
		if key == "" {
			continue
		}
		if seen[sha256.Sum256([]byte(key))] {
			return nil, nil, fmt.Errorf("channel %s reuses an application or admin credential", ch.ID)
		}
		channelKeys[ch.ID] = key
	}
	return credentials, channelKeys, nil
}

func (s *Server) requireScope(scope string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		var match *principal
		headers := r.Header.Values("Authorization")
		valid := len(headers) == 1 && bearer && key != ""
		if r.URL.Path == "/v1/messages" {
			if alt := r.Header.Values("X-Api-Key"); len(alt) > 0 {
				valid = len(alt) == 1 && alt[0] != "" && (len(headers) == 0 || valid && key == alt[0])
				key = alt[0]
			}
		}
		if valid {
			digest := sha256.Sum256([]byte(key))
			now := time.Now()
			for i := range s.credentials {
				c := &s.credentials[i]
				if subtle.ConstantTimeCompare(digest[:], c.digest[:]) == 1 && (c.expires == nil || now.Before(*c.expires)) {
					match = &c.identity
				}
			}
		}
		if match == nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, 401, "unauthorized", "invalid gateway credential")
			return
		}
		if !slices.Contains(match.scopes, scope) {
			writeError(w, 403, "permission_denied", "key lacks required scope")
			return
		}
		ctx := context.WithValue(r.Context(), identityKey{}, match)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
```

<a id="f-1-5"></a>

### 1.05　修改 `internal/gateway/server.go`

三个 POST 复用生成 Handler。`GET /v1/models` 仍按调用者权限排序，只列出有 Chat 或 Responses 路由的别名。writer 因此可以调用 `claude-text`，同时在 OpenAI 模型目录里看到 `code-chat`、`general-chat`、`general-response`。

```go
package gateway

import (
	"maps"
	"net/http"
	"slices"
)

const chatPath = "/v1/chat/completions"

type Server struct {
	routes      routeIndex
	client      *http.Client
	credentials []credential
	channelKeys map[string]string
}

func NewServer(cfg *Config) (*Server, error) {
	routes, err := cfg.compileRoutes()
	if err != nil {
		return nil, err
	}
	if err := cfg.validate(routes); err != nil {
		return nil, err
	}
	credentials, channelKeys, err := loadCredentials(cfg)
	if err != nil {
		return nil, err
	}
	return &Server{
		routes:      routes,
		credentials: credentials,
		channelKeys: channelKeys,
		client: &http.Client{

			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (s *Server) Handler() http.Handler {
	generate := s.requireScope("inference:invoke", http.HandlerFunc(s.generate))
	models := s.requireScope("inference:invoke", http.HandlerFunc(s.listModels))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/messages" {
			w = &messagesWriter{w}
		}
		switch r.URL.Path {
		case "/healthz":
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				writeError(w, 405, "method_not_allowed", "use GET")
				return
			}
			writeJSON(w, 200, map[string]string{"status": "ok"})
		case "/v1/models":
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				writeError(w, 405, "method_not_allowed", "use GET")
				return
			}
			models.ServeHTTP(w, r)
		case chatPath, "/v1/responses", "/v1/messages":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				writeError(w, 405, "method_not_allowed", "use POST")
				return
			}
			generate.ServeHTTP(w, r)
		default:
			writeError(w, 404, "unsupported_endpoint", "endpoint not supported")
		}
	})
}

func (s *Server) listModels(w http.ResponseWriter, r *http.Request) {
	data := []map[string]any{}
	for _, alias := range slices.Sorted(maps.Keys(caller(r).models)) {
		_, chat := s.routes[routeKey{chatProtocol, alias}]
		_, responses := s.routes[routeKey{responsesProtocol, alias}]
		if chat || responses {
			data = append(data, map[string]any{"id": alias, "object": "model", "created": 0, "owned_by": "gateway"})
		}
	}
	writeJSON(w, 200, map[string]any{"object": "list", "data": data})
}
```

## 2. 读清请求契约，再交给渠道

<a id="f-2-1"></a>

### 2.01　新增 `internal/gateway/protocol.go`

本章把请求能力限定为文本、客户端函数工具和声明允许的流式输出。先检查协议顶层字段，再检查历史项的角色、内容块和工具关联字段。工具 Schema、参数对象内部的 `model`、`type` 等业务键不参与路由授权。额外采样参数、结构化输出和推理历史可在对照完整项目时继续扩展。

```go
package gateway

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

type object = map[string]json.RawMessage

func validateInput(f object, protocol string, tools bool) error {
	allowed := "model stream tools tool_choice metadata"
	switch protocol {
	case chatProtocol:
		allowed += " messages n max_tokens max_completion_tokens"
	case responsesProtocol:
		allowed += " input instructions store background previous_response_id conversation max_output_tokens"
	case messagesProtocol:
		allowed += " messages system max_tokens"
	}
	if !onlyKeys(f, strings.Fields(allowed)...) {
		return fmt.Errorf("unsupported top-level field for %s", protocol)
	}
	if v := f["metadata"]; v != nil && v[0] != '{' {
		return fmt.Errorf("metadata must be an object")
	}
	for _, key := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens"} {
		if raw := f[key]; raw != nil {
			var n int
			if json.Unmarshal(raw, &n) != nil || n <= 0 {
				return fmt.Errorf("%s must be a positive integer", key)
			}
		}
	}
	if protocol == messagesProtocol {
		return validateMessages(f, tools)
	}
	if protocol == responsesProtocol {
		for _, key := range []string{"previous_response_id", "conversation"} {
			v := string(f[key])
			if v != "" && v != "null" && v != `""` {
				return fmt.Errorf("remote Responses state is unsupported")
			}
		}
		for _, key := range []string{"background", "store"} {
			if v := f[key]; v != nil && string(v) != "false" {
				return fmt.Errorf("%s must be false", key)
			}
		}
		f["store"] = json.RawMessage("false")
		if v := f["instructions"]; v != nil && v[0] != '"' {
			return fmt.Errorf("instructions must be text")
		}
	}
	if raw := f["n"]; raw != nil && string(raw) != "1" {
		return fmt.Errorf("only one choice is supported")
	}
	if choice := f["tool_choice"]; choice != nil {
		var named object
		mode := rawString(choice)
		if mode != "none" && !(tools && (mode == "auto" || mode == "required" || json.Unmarshal(choice, &named) == nil && rawString(named["type"]) == "function")) {
			return fmt.Errorf("unsupported tool_choice")
		}
	}
	if raw := f["tools"]; raw != nil {
		var defs []object
		if json.Unmarshal(raw, &defs) != nil || defs == nil || len(defs) > 0 && !tools {
			return fmt.Errorf("invalid or disabled tools")
		}
		for _, tool := range defs {
			if rawString(tool["type"]) != "function" {
				return fmt.Errorf("only client function tools are supported")
			}
			var spec object
			if protocol == chatProtocol {
				if json.Unmarshal(tool["function"], &spec) != nil {
					return fmt.Errorf("invalid Chat function")
				}
			} else {
				spec = tool
			}
			if rawString(spec["name"]) == "" || len(spec["parameters"]) == 0 || spec["parameters"][0] != '{' {
				return fmt.Errorf("expected function name and parameter schema")
			}
		}
	}
	return validateHistory(f, protocol, tools)
}

func validateHistory(fields object, protocol string, tools bool) error {
	chat := protocol == chatProtocol
	contentKey := "input"
	if chat {
		contentKey = "messages"
	}
	rawContent := fields[contentKey]
	var items []map[string]json.RawMessage

	if !chat && len(rawContent) > 0 && rawContent[0] == '"' {
		return nil
	}
	if json.Unmarshal(rawContent, &items) != nil || len(items) == 0 {
		return fmt.Errorf("expected a text input or a nonempty message array")
	}
	for _, item := range items {
		if item == nil {
			return fmt.Errorf("expected an input object")
		}
		if chat {
			if !onlyKeys(item, "role", "name", "content", "tool_calls", "tool_call_id", "refusal") {
				return fmt.Errorf("unsupported Chat message field")
			}
			role := rawString(item["role"])
			switch role {
			case "user", "developer", "system", "assistant", "tool":
			case "function":
				if !tools || rawString(item["name"]) == "" {
					return fmt.Errorf("function result requires an enabled named tool")
				}
			default:
				return fmt.Errorf("invalid Chat role")
			}
			hasToolCalls := false
			if role == "tool" || item["tool_call_id"] != nil {
				if !tools {
					return fmt.Errorf("tools disabled")
				}
				if role != "tool" || rawString(item["tool_call_id"]) == "" {
					return fmt.Errorf("tool result requires role tool and tool_call_id")
				}
			}
			if calls := item["tool_calls"]; calls != nil {
				var v []object
				if json.Unmarshal(calls, &v) != nil {
					return fmt.Errorf("invalid tool history")
				}
				hasToolCalls = len(v) > 0
				if hasToolCalls && role != "assistant" {
					return fmt.Errorf("tool calls require role assistant")
				}
				for _, call := range v {
					if rawString(call["type"]) != "function" || !tools {
						return fmt.Errorf("unsupported tool history")
					}
					var fn object
					if rawString(call["id"]) == "" || json.Unmarshal(call["function"], &fn) != nil || rawString(fn["name"]) == "" || len(fn["arguments"]) == 0 || fn["arguments"][0] != '"' {
						return fmt.Errorf("tool call requires an id, function name and string arguments")
					}
				}
			}
			content := item["content"]
			hasAssistantOutput := role == "assistant" && (hasToolCalls || rawString(item["refusal"]) != "")
			if !hasAssistantOutput && (len(content) == 0 || string(content) == "null" && role != "function") {
				return fmt.Errorf("Chat message requires content")
			}
		} else {
			kind := rawString(item["type"])
			switch kind {
			case "", "message":
				switch rawString(item["role"]) {
				case "user", "assistant", "system", "developer":
				default:
					return fmt.Errorf("Responses message requires a valid role")
				}
				if !onlyKeys(item, "role", "type", "id", "status", "content", "phase") || item["content"] == nil {
					return fmt.Errorf("expected full inline message")
				}
			case "item_reference":
				return fmt.Errorf("remote items unsupported")
			case "function_call", "function_call_output":
				if rawString(item["call_id"]) == "" || strings.HasSuffix(kind, "_output") && len(item["output"]) == 0 || kind == "function_call" && (rawString(item["name"]) == "" || len(item["arguments"]) == 0 || item["arguments"][0] != '"') {
					return fmt.Errorf("full inline function item and call_id required")
				}
				if !tools {
					return fmt.Errorf("tools disabled")
				}
			default:
				return fmt.Errorf("unsupported response input item")
			}
		}
		var content []object
		for _, key := range []string{"content", "output"} {
			raw := item[key]
			if len(raw) == 0 || raw[0] == '"' || string(raw) == "null" {
				continue
			}
			if raw[0] != '[' || json.Unmarshal(raw, &content) != nil {
				return fmt.Errorf("invalid message content")
			}
			if chat && len(content) == 0 {
				return fmt.Errorf("empty Chat content array")
			}
			for _, part := range content {
				if chat {
					kind := rawString(part["type"])
					field := "text"
					if kind == "refusal" && rawString(item["role"]) == "assistant" {
						field = "refusal"
					} else if kind != "text" {
						return fmt.Errorf("unsupported Chat content part")
					}
					if len(part[field]) == 0 || part[field][0] != '"' {
						return fmt.Errorf("expected string in Chat content part")
					}
					continue
				}
				switch rawString(part["type"]) {
				case "text", "input_text", "output_text", "refusal":
				default:
					return fmt.Errorf("multimodal content is not supported")
				}
			}
		}
	}
	return nil
}
func onlyKeys(fields object, allowed ...string) bool {
	for k := range fields {
		if !slices.Contains(allowed, k) {
			return false
		}
	}
	return true
}
func rawString(v json.RawMessage) string { var s string; _ = json.Unmarshal(v, &s); return s }
func validateMessages(f object, toolsEnabled bool) error {
	if f["max_tokens"] == nil {
		return fmt.Errorf("positive max_tokens required")
	}
	var tools []object
	if raw := f["tools"]; raw != nil {
		if json.Unmarshal(raw, &tools) != nil {
			return fmt.Errorf("invalid tools")
		}
		if len(tools) > 0 && !toolsEnabled {
			return fmt.Errorf("tools disabled")
		}
		for _, t := range tools {
			if !onlyKeys(t, "type", "name", "description", "input_schema", "cache_control", "strict") || t["type"] != nil && rawString(t["type"]) != "custom" || rawString(t["name"]) == "" || len(t["input_schema"]) == 0 {
				return fmt.Errorf("only client-defined tools are supported")
			}
		}
	}
	if choice := f["tool_choice"]; choice != nil {
		var c object
		if json.Unmarshal(choice, &c) != nil || !onlyKeys(c, "type", "name", "disable_parallel_tool_use") {
			return fmt.Errorf("invalid tool_choice")
		}
		if rawString(c["type"]) != "none" && !toolsEnabled {
			return fmt.Errorf("tools disabled")
		}
		switch rawString(c["type"]) {
		case "auto", "any", "none":
		case "tool":
			if rawString(c["name"]) == "" {
				return fmt.Errorf("expected tool name")
			}
		default:
			return fmt.Errorf("unsupported tool choice")
		}
	}
	if s := f["system"]; s != nil && !anthropicText(s) {
		return fmt.Errorf("system requires inline text")
	}
	var msgs []object
	if json.Unmarshal(f["messages"], &msgs) != nil || len(msgs) == 0 {
		return fmt.Errorf("messages required")
	}
	for _, msg := range msgs {
		role := rawString(msg["role"])
		if !onlyKeys(msg, "role", "content") || role != "user" && role != "assistant" {
			return fmt.Errorf("invalid role")
		}
		raw := msg["content"]
		if len(raw) > 0 && raw[0] == '"' {
			continue
		}
		var blocks []object
		if json.Unmarshal(raw, &blocks) != nil || len(blocks) == 0 {
			return fmt.Errorf("invalid content")
		}
		for _, b := range blocks {
			switch rawString(b["type"]) {
			case "text":
				if !onlyKeys(b, "type", "text", "cache_control", "citations") || (len(b["text"]) == 0 || b["text"][0] != '"') {
					return fmt.Errorf("text missing")
				}
			case "tool_use":
				if !onlyKeys(b, "type", "id", "name", "input", "cache_control") || !toolsEnabled || role != "assistant" || rawString(b["id"]) == "" || rawString(b["name"]) == "" || len(b["input"]) == 0 || b["input"][0] != '{' {
					return fmt.Errorf("invalid tool_use")
				}
			case "tool_result":
				if !onlyKeys(b, "type", "tool_use_id", "content", "is_error", "cache_control") || !toolsEnabled || role != "user" || rawString(b["tool_use_id"]) == "" || b["content"] != nil && !anthropicText(b["content"]) {
					return fmt.Errorf("invalid tool_result")
				}
			default:
				return fmt.Errorf("unsupported content block")
			}
		}
	}
	return nil
}
func anthropicText(raw json.RawMessage) bool {
	if len(raw) > 0 && raw[0] == '"' {
		return true
	}
	var blocks []object
	if json.Unmarshal(raw, &blocks) != nil || blocks == nil {
		return false
	}
	for _, b := range blocks {
		if !onlyKeys(b, "type", "text", "cache_control") || rawString(b["type"]) != "text" || (len(b["text"]) == 0 || b["text"][0] != '"') {
			return false
		}
	}
	return true
}
```

以 Responses 为例，`previous_response_id`、`conversation`、`item_reference` 会引入远端保存的状态。练习网关要求请求自身就能还原对话，因而拒绝非空远端引用、`store:true` 和 `background:true`。第二轮应当把第一轮的完整输出项连同 `function_call_output` 放回 `input`。关联工具结果用 `call_id`，同一项自己的 `id` 也原样保留。

<a id="f-2-2"></a>

### 2.02　修改 `internal/gateway/request.go`

沿用请求体 4 MiB 上限。拒绝重复 JSON 键，取得顶层模型并检查身份；再按当前路径查路由，验证 `stream`、版本和协议字段。`general-response` 是有效别名，但把它发给 Chat 路径仍会得到 `400 protocol_mismatch`。

```go
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxRequestBytes = 4 << 20

type generationRequest struct {
	alias, protocol, version string
	stream                   bool
	route                    modelRoute
	fields                   map[string]json.RawMessage
}

func (s *Server) readRequest(w http.ResponseWriter, r *http.Request) *generationRequest {
	if r.URL.RawQuery != "" {
		writeError(w, 400, "invalid_request", "query parameters are not supported")
		return nil
	}
	enc := r.Header.Values("Content-Encoding")
	if len(enc) > 0 && (len(enc) != 1 || !strings.EqualFold(enc[0], "identity")) {
		writeError(w, 415, "unsupported_content_encoding", "send uncompressed JSON")
		return nil
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeError(w, 413, "request_too_large", "request exceeds 4 MiB")
		} else {
			writeError(w, 400, "invalid_request", "could not read request body")
		}
		return nil
	}

	fields, err := chatFields(body)
	if err != nil {
		writeError(w, 400, "invalid_request", "expected one JSON object with unambiguous top-level fields")
		return nil
	}
	var model string
	if json.Unmarshal(fields["model"], &model) != nil || strings.TrimSpace(model) == "" {
		writeError(w, 400, "invalid_request", "model is required")
		return nil
	}
	if !caller(r).models[model] {
		writeError(w, 403, "permission_denied", "model is outside key permissions")
		return nil
	}
	protocol := entryProtocol[r.URL.Path]
	route, ok := s.routes[routeKey{protocol, model}]
	if !ok {
		writeError(w, 400, "protocol_mismatch", "model does not support this endpoint")
		return nil
	}
	stream := string(fields["stream"])
	if stream != "" && stream != "true" && stream != "false" {
		writeError(w, 400, "invalid_request", "stream must be a boolean")
		return nil
	}
	if stream == "true" && !route.stream {
		writeError(w, 400, "unsupported_capability", "streaming disabled on this route")
		return nil
	}
	version := r.Header.Get("anthropic-version")
	if protocol == messagesProtocol {
		versions := r.Header.Values("anthropic-version")
		if len(versions) > 1 || len(versions) == 1 && version != messagesVersion || len(r.Header.Values("anthropic-beta")) != 0 {
			writeError(w, 400, "unsupported_capability", "unsupported Messages version or beta")
			return nil
		}
		supported := false
		for _, c := range route.targets {
			if c.enabled && (version != "" || c.version != "") {
				supported = true
				break
			}
		}
		if !supported {
			writeError(w, 400, "unsupported_capability", "supply a supported Messages version")
			return nil
		}
	}
	if err := validateInput(fields, protocol, route.tools); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return nil
	}
	return &generationRequest{alias: model, protocol: protocol, version: version, route: route, stream: stream == "true", fields: fields}
}

// Only the envelope is indexed. Nested values remain JSON until the outgoing body is encoded.
func chatFields(body []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(body))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return nil, errors.New("expected object")
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		name := token.(string) // An object member name is always a string.
		if _, exists := fields[name]; exists ||
			(name != "model" && strings.EqualFold(name, "model")) ||
			(name != "stream" && strings.EqualFold(name, "stream")) {
			return nil, errors.New("ambiguous top-level field")
		}
		var value json.RawMessage
		if err := d.Decode(&value); err != nil {
			return nil, err
		}
		if (value[0] == '{' || value[0] == '[') && !uniqueJSON(value) {
			return nil, errors.New("duplicate or too deeply nested JSON")
		}
		fields[name] = value
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errors.New("unexpected data after object")
	}
	return fields, nil
}

func uniqueJSON(body []byte) bool {
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 128 {
			return false
		}
		tok, err := d.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				key, ok := k.(string)
				if e != nil || !ok || seen[key] {
					return false
				}
				seen[key] = true
				if !value(depth + 1) {
					return false
				}
			}
		case json.Delim('['):
			for d.More() {
				if !value(depth + 1) {
					return false
				}
			}
		default:
			return true
		}
		_, err = d.Token()
		return err == nil
	}
	if !value(1) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}
```

## 3. 同一份字节，两种读法

客户端需要原始 SSE，网关还需要知道模型最终是完成、失败还是输出受限。下面先写识别结局的对象，再写读取 HTTP Body 的循环，最后把它们接进代理。

<a id="f-3-1"></a>

### 3.01　新增 `internal/gateway/observation.go`

普通 JSON 可以在提交响应前一次判断。SSE 要跨事件保存少量状态：Chat 按调用序号拼装函数参数；Messages 记住打开的内容块、停止原因和最终 `message_stop`；Responses 检查终态事件名与内嵌 `response.status` 一致。供应商可能以 HTTP 200 返回 `incomplete`，日志应能反映这一点。

```go
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"

	"io"
	"slices"
	"strings"
)

type observation struct {
	protocol, outcome, finishReason string
	skipped, started, blockOpen     bool
	nextBlock                       int
	toolFragments                   map[int]*streamTool
	toolBytesLeft                   int
	toolsUnobserved                 bool
	err                             error
}

func (o *observation) UncertainEnd()   { o.outcome = "unknown" }
func (o *observation) Outcome() string { return o.outcome }
func (o *observation) Skipped()        { o.skipped = true; o.toolsUnobserved = true; o.toolFragments = nil }

func (o *observation) finish(reason string) error {
	complete, partial := []string{"stop", "tool_calls", "function_call"}, []string{"length", "content_filter"}
	if o.protocol == messagesProtocol {
		complete = []string{"end_turn", "stop_sequence", "tool_use", "refusal"}
		partial = []string{"max_tokens", "model_context_window_exceeded"}
	}
	switch {
	case slices.Contains(complete, reason):
		o.outcome = "completed"
	case slices.Contains(partial, reason):
		o.outcome = "incomplete"
	default:
		return errors.New("unknown finish reason")
	}
	return nil
}

func (o *observation) responseEnd(raw json.RawMessage, event string) error {
	var v struct {
		Status string
		Error  json.RawMessage
	}
	if json.Unmarshal(raw, &v) != nil || event != "" && event != "response."+v.Status {
		return errors.New("inconsistent Responses terminal")
	}
	switch v.Status {
	case "completed", "failed", "incomplete", "cancelled":
		o.outcome = v.Status
	default:
		return errors.New("missing Responses terminal status")
	}
	if len(v.Error) > 0 && string(v.Error) != "null" {
		o.outcome = "failed"
	}
	return nil
}

func (o *observation) JSON(body []byte) error {
	switch o.protocol {
	case responsesProtocol:
		return o.responseEnd(body, "")
	case messagesProtocol:
		var m struct {
			Type, Role string
			Content    []object
			Stop       string `json:"stop_reason"`
		}
		if json.Unmarshal(body, &m) != nil || m.Type != "message" || m.Role != "assistant" || m.Content == nil {
			return errors.New("invalid Messages reply")
		}
		return o.finish(m.Stop)
	default:
		var v struct {
			Choices []struct {
				Index   int
				Finish  string `json:"finish_reason"`
				Message *chatMessage
			}
		}
		if json.Unmarshal(body, &v) != nil || len(v.Choices) != 1 {
			return errors.New("expected one Chat choice")
		}
		c := v.Choices[0]
		if c.Index != 0 || !c.Message.matchesFinish(c.Finish) {
			return errors.New("invalid Chat message or finish_reason")
		}
		return o.finish(c.Finish)
	}
}

func (o *observation) Event(name string, data []byte) error {
	if o.protocol == chatProtocol && bytes.Equal(data, []byte("[DONE]")) {
		if o.skipped || o.toolsUnobserved && (o.finishReason == "tool_calls" || o.finishReason == "function_call") {
			o.outcome = "unknown"
			return nil
		}
		if (o.finishReason == "tool_calls" || o.finishReason == "function_call") && !o.streamToolsComplete() {
			return io.ErrUnexpectedEOF
		}
		return o.finish(o.finishReason)
	}
	var v struct {
		Type            string
		Error, Response json.RawMessage
		Choices         []struct {
			Index  int
			Delta  *chatMessage
			Finish string `json:"finish_reason"`
		}
		Index *int
		Delta json.RawMessage
	}
	if json.Unmarshal(data, &v) != nil {
		return errors.New("invalid SSE JSON")
	}
	if name != "" && name != "message" && name != "error" && name != v.Type {
		return errors.New("SSE name and type disagree")
	}
	if name == "error" || v.Type == "error" || len(v.Error) > 0 && string(v.Error) != "null" {
		o.outcome = "failed"
		return nil
	}
	switch o.protocol {
	case chatProtocol:
		for _, c := range v.Choices {
			if c.Index != 0 {
				return errors.New("unexpected choice index")
			}
			if c.Delta != nil && (len(c.Delta.Tools) > 0 || c.Delta.Function != nil) {
				o.observeTools(c.Delta, len(data))
				if o.err != nil {
					return o.err
				}
			}
			if c.Finish != "" {
				o.finishReason = c.Finish
			}
		}
	case responsesProtocol:
		switch v.Type {
		case "response.completed", "response.failed", "response.incomplete", "response.cancelled":
			return o.responseEnd(v.Response, v.Type)
		}
	case messagesProtocol:
		switch v.Type {
		case "message_start":
			if o.started {
				return errors.New("duplicate message_start")
			}
			o.started = true
		case "content_block_start":
			if !o.skipped && (!o.started || o.blockOpen || v.Index == nil || *v.Index != o.nextBlock) {
				return errors.New("invalid block start")
			}
			o.blockOpen = true
		case "content_block_delta", "content_block_stop":
			if !o.skipped && (!o.blockOpen || v.Index == nil || *v.Index != o.nextBlock) {
				return errors.New("unexpected block index")
			}
			if v.Type == "content_block_stop" {
				o.blockOpen = false
				o.nextBlock++
			}
		case "message_delta":
			if !o.skipped && (!o.started || o.blockOpen) {
				return errors.New("invalid message_delta")
			}
			var delta struct {
				Stop string `json:"stop_reason"`
			}
			if json.Unmarshal(v.Delta, &delta) != nil {
				return errors.New("invalid message delta")
			}
			if delta.Stop != "" {
				o.finishReason = delta.Stop
			}
		case "message_stop":
			if o.skipped {
				o.outcome = "unknown"
				return nil
			}
			if !o.started || o.blockOpen {
				return errors.New("unexpected message_stop")
			}
			return o.finish(o.finishReason)
		}
	}
	return nil
}

type chatFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

func (f chatFunction) complete() bool {
	args := strings.TrimSpace(f.Arguments)
	return strings.TrimSpace(f.Name) != "" && strings.HasPrefix(args, "{") && json.Valid([]byte(args))
}

type chatMessage struct {
	Role     string        `json:"role"`
	Content  *string       `json:"content"`
	Refusal  *string       `json:"refusal"`
	Function *chatFunction `json:"function_call"`
	Tools    []chatTool    `json:"tool_calls"`
}

type chatTool struct {
	Index    int          `json:"index"`
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function chatFunction `json:"function"`
}

type streamTool struct {
	id, name, args strings.Builder
	kind           string
}

func (o *observation) observeTools(delta *chatMessage, frameBytes int) {
	if o.toolsUnobserved {
		return
	}
	if o.toolFragments == nil {
		o.toolFragments = make(map[int]*streamTool)
	}
	o.toolBytesLeft -= frameBytes
	if o.toolBytesLeft < 0 {
		o.toolFragments = nil
		o.toolsUnobserved = true
		return
	}
	for _, call := range delta.Tools {
		if call.Index < 0 {
			o.err = errors.New("negative tool call index")
			return
		}
		o.appendTool(call)
	}
	if delta.Function != nil {
		// Legacy function_call has no index and cannot coexist with indexed calls.
		o.appendTool(chatTool{Index: -1, Function: *delta.Function})
	}
}

func (o *observation) appendTool(call chatTool) {
	t := o.toolFragments[call.Index]
	if t == nil {
		t = &streamTool{}
		o.toolFragments[call.Index] = t
	}
	t.id.WriteString(call.ID)
	// Some providers repeat the type on every fragment.
	if call.Type != "" && t.kind == "" {
		t.kind = call.Type
	} else if call.Type != "" && call.Type != t.kind {
		o.err = errors.New("inconsistent tool call type")
	}
	t.name.WriteString(call.Function.Name)
	t.args.WriteString(call.Function.Arguments)
}

func (o *observation) streamToolsComplete() bool {
	var msg chatMessage
	for index, t := range o.toolFragments {
		fn := chatFunction{Name: t.name.String(), Arguments: t.args.String()}
		if index == -1 {
			msg.Function = &fn
		} else {
			msg.Tools = append(msg.Tools, chatTool{ID: t.id.String(), Type: t.kind, Function: fn})
		}
	}
	return msg.matchesFinish(o.finishReason)
}

func (m *chatMessage) matchesFinish(reason string) bool {
	if m == nil || (m.Role != "" && m.Role != "assistant") {
		return false
	}
	switch reason {
	case "stop":
		return (m.Content != nil || m.Refusal != nil) && len(m.Tools) == 0 && m.Function == nil
	case "tool_calls":
		if len(m.Tools) == 0 || m.Function != nil {
			return false
		}
		ids := make(map[string]bool, len(m.Tools))
		for _, call := range m.Tools {
			if strings.TrimSpace(call.ID) == "" || ids[call.ID] || call.Type != "function" || !call.Function.complete() {
				return false
			}
			ids[call.ID] = true
		}
		return true
	case "function_call":
		return len(m.Tools) == 0 && m.Function != nil && m.Function.complete()
	case "length", "content_filter":
		return true // An incomplete message may contain partial tool arguments.
	default:
		return false
	}
}
```

以下是三种协议各自的结束条件，不能把同一个结束字符串套到所有协议：

| 协议 | 正常结束的证据 | 需要区别记录的情况 |
| --- | --- | --- |
| Chat | 已看到 `finish_reason`，之后收到 `data: [DONE]`；工具结束还要能按 index 得到完整调用 | `length` 或 `content_filter` 是 incomplete。只有半段工具 JSON 就收到结束标记会中断。 |
| Responses | `response.completed`、`response.incomplete`、`response.failed` 或 `response.cancelled`，与内嵌状态一致 | 出现原生错误事件或失败状态时记录 failed，单个文本增量不代表生成结束。 |
| Messages | `message_start` 后按序收取内容块；`message_delta` 带停止原因，最终收到 `message_stop` | `max_tokens` 等原因记为 incomplete；连接断在 `message_stop` 前视为中断，观察证据不足时区分 unknown。 |

<a id="f-3-2"></a>

### 3.02　新增 `internal/gateway/stream.go`

从客户端看到的效果倒着写：它要在上游关闭连接前看到第一段输出，所以循环每次读到 `part` 就要写出并 Flush。再看另一个粒度：只有遇到空行，才拼齐一个 SSE 事件交给观察器。读这段循环时，分别追 `part` 和 `frame` 两个变量。

`ReadSlice` 在一个超长行读完前也能返回固定大小的片段。循环把**原片段**写给下游并 Flush；另一份有界数据仅供观察。空行才结束事件。`eventData` 同时识别 LF、CRLF，把多条 `data:` 用换行连接给观察器；客户端看到的仍是供应商原本的换行、注释、字段和顺序。

```go
package gateway

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
)

const (
	maxEventBytes   = 16 << 20
	maxStreamBytes  = 64 << 20
	maxObserveBytes = 1 << 20
)

// Event receives one complete SSE data payload. It must consume the slices before returning.
type streamObserver interface {
	Event(name string, data []byte) error
	Skipped()
	UncertainEnd()
	Outcome() string
}

func relaySSE(w http.ResponseWriter, src io.Reader, obs streamObserver, eventLimit, streamLimit, observeLimit int) error {
	reader := bufio.NewReader(src)
	controller := http.NewResponseController(w)
	var frame []byte
	size, total := 0, 0
	continued := false
	lastUnobserved := false
	for {
		part, err := reader.ReadSlice('\n')
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return err
		}
		size += len(part)
		total += len(part)
		if size > eventLimit || total > streamLimit {
			return errors.New("SSE transport limit reached")
		}
		if size <= observeLimit {
			frame = append(frame, part...)
		} else {
			frame = nil
		}
		end := !continued && (bytes.Equal(part, []byte("\n")) || bytes.Equal(part, []byte("\r\n")))
		continued = err == bufio.ErrBufferFull
		if end {
			if size > observeLimit {
				lastUnobserved = true
				obs.Skipped()
			} else {
				name, data := eventData(frame)
				if len(data) > 0 {
					lastUnobserved = false
					if e := obs.Event(name, data); e != nil {
						return e
					}
				}
			}
			size = 0
			frame = frame[:0]
		}
		if len(part) > 0 {
			if _, e := w.Write(part); e != nil {
				return e
			}
			if e := controller.Flush(); e != nil {
				return e
			}
		}
		if obs.Outcome() != "" {
			return nil
		}
		if err == io.EOF {
			if size == 0 && lastUnobserved {
				obs.UncertainEnd()
				return nil
			}
			return io.ErrUnexpectedEOF
		}
	}
}

func eventData(frame []byte) (string, []byte) {
	var name string
	var data []byte
	for line := range bytes.SplitSeq(frame, []byte{'\n'}) {
		line = bytes.TrimSuffix(line, []byte{'\r'})
		field, value, _ := bytes.Cut(line, []byte{':'})
		value = bytes.TrimPrefix(value, []byte{' '})
		switch string(field) {
		case "event":
			name = string(value)
		case "data":
			data = append(data, value...)
			data = append(data, '\n')
		}
	}
	return name, bytes.TrimSuffix(data, []byte{'\n'})
}
```

单事件 16 MiB、整流 64 MiB 是传输硬限制；单事件观察缓冲和 Chat 工具片段累计观察预算各为 1 MiB。超过观察预算仍可转发原字节，证据不足时记录 `unknown`。超过传输上限会中断。`streamObserver.Event` 是后续计量的接入点：第 6 步可以从同一条完整事件读取 usage，本章只观察终态。没有任何一步需要把整条流拼成一个大字符串。

<a id="f-3-3"></a>

### 3.03　修改 `internal/gateway/proxy.go`

出站凭证来自选中的渠道。普通请求要求 JSON，流式请求要求 `text/event-stream`。收到上游错误或错误媒体类型、还没提交响应时，可以返回协议对应的 JSON 错误。流一旦开始，截断就中止当前 HTTP 响应，不能追加一段 JSON 或自行补一个结束事件。

```go
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	input := s.readRequest(w, r)
	if input == nil {
		return
	}
	chosen, ok := s.selectTarget(input)
	if !ok {
		writeError(w, 503, "channel_unavailable", "no channel available for this model")
		return
	}
	input.fields["model"], _ = json.Marshal(chosen.model) // Encoding a Go string cannot fail.
	body, err := json.Marshal(input.fields)
	if err != nil {
		writeError(w, 500, "request_encoding", "could not build upstream JSON")
		return
	}
	budget := 15 * time.Second
	if input.stream {
		budget = 3 * time.Minute
	}
	ctx, cancel := context.WithTimeout(r.Context(), budget)
	defer cancel()
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return
	}
	out.Header.Set("Content-Type", "application/json")
	key := s.channelKeys[chosen.channel]
	if input.protocol == messagesProtocol {
		version := input.version
		if version == "" {
			version = chosen.version
		}
		out.Header.Set("x-api-key", key)
		out.Header.Set("anthropic-version", version)
	} else {
		out.Header.Set("Authorization", "Bearer "+key)
	}
	out.Header.Set("Accept", "application/json")
	if input.stream {
		out.Header.Set("Accept", "text/event-stream")
	}
	out.Header.Set("Accept-Encoding", "identity")

	resp, err := s.client.Do(out)
	if err != nil {
		writeTransportError(w, r, err)
		return
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == 401:
		writeError(w, 503, "upstream_auth", "upstream rejected gateway credentials")
		return
	case resp.StatusCode >= 400:
		code := "invalid_request"
		switch {
		case resp.StatusCode == 403:
			code = "upstream_permission_denied"
		case resp.StatusCode == 429:
			code = "upstream_rate_limit"
		case resp.StatusCode >= 500:
			code = "upstream_server"
		}
		writeError(w, resp.StatusCode, code, "upstream rejected request")
		return
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		writeError(w, 502, "upstream_protocol", "unexpected upstream status")
		return
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	enc := resp.Header.Values("Content-Encoding")
	if len(enc) > 0 && (len(enc) != 1 || !strings.EqualFold(enc[0], "identity")) {
		writeError(w, 502, "upstream_protocol", "unexpected content encoding")
		return
	}
	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
	if input.stream {
		if mediaType != "text/event-stream" {
			writeError(w, 502, "upstream_protocol", "expected text/event-stream")
			return
		}
		w.Header().Set("Content-Type", mediaType)
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(resp.StatusCode)
		err := relaySSE(w, resp.Body, obs, maxEventBytes, maxStreamBytes, maxObserveBytes)
		if err != nil {
			if r.Context().Err() != nil {
				log.Printf("protocol=%s outcome=cancelled", input.protocol)
				return
			}
			log.Printf("protocol=%s outcome=interrupted", input.protocol)
			panic(http.ErrAbortHandler)
		}
		log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
		return
	}
	if mediaType != "application/json" {
		writeError(w, 502, "upstream_protocol", "expected application/json")
		return
	}
	var reply bytes.Buffer
	n, err := io.Copy(&reply, io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		writeTransportError(w, r, err)
		return
	}
	if n > maxResponseBytes {
		writeError(w, 502, "response_too_large", "upstream JSON exceeds 16 MiB")
		return
	}
	if obs.JSON(reply.Bytes()) != nil {
		writeError(w, 502, "upstream_protocol", "invalid upstream JSON or terminal state")
		return
	}
	log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
	w.Header().Set("Content-Type", mediaType)
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(reply.Bytes())
}

func writeTransportError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		writeError(w, 504, "upstream_timeout", "upstream timed out")
		return
	}
	writeError(w, 502, "upstream_unavailable", "could not complete upstream request")
}
```

`http.ErrAbortHandler` 由 Go HTTP Server 在请求边界处理。客户端在已经收到 200 的情况下，仍能从后续读取发现连接截断。客户端主动关闭时，`r.Context()` 的取消沿出站请求传给上游；`defer resp.Body.Close()` 负责收尾。本章给 JSON 请求 15 秒、流式请求 3 分钟的出站总预算。第 5 步再拆分连接、响应头、流空闲与下游写入时限。

## 4. 用真实 HTTP 区分“已写入”和“已送达”

<a id="f-4-1"></a>

### 4.01　修改 `internal/gateway/auth_test.go`

测试助手为第三个渠道分配独立凭证，并按供应商规则注入 Mock 地址。原先用于测试鉴权成功的 `choices:[]` 改为有合法结束原因的回复，以便测试走完本章新增的响应检查。

```go
package gateway

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig(t *testing.T) *Config {
	t.Helper()
	cfg, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{cfg.Admin.ReadKeyEnv, "PRACTICE_WRITER_KEY", "PRACTICE_OBSERVER_KEY"} {
		t.Setenv(name, rand.Text())
	}
	for _, ch := range cfg.Channels {
		t.Setenv(ch.Credentials.SecretEnv, rand.Text())
	}
	return cfg
}

func testHandler(t *testing.T, cfg *Config, upstreams ...string) http.Handler {
	t.Helper()
	if len(upstreams) != len(cfg.Channels) {
		t.Fatal("supply a mock address for every channel")
	}
	for i, upstream := range upstreams {
		cfg.Channels[i].BaseURL = upstream
		if cfg.Channels[i].Provider == "openai_compatible" {
			cfg.Channels[i].BaseURL += "/v1"
		}
	}
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s.Handler()
}

func TestApplicationPermissions(t *testing.T) {
	cfg := testConfig(t)
	cfg.Applications[1].Models = []string{} // Recheck the empty application from Step 2.
	expires := time.Now().UTC().Add(-time.Hour)
	disabled := false
	for _, name := range []string{"off", "expired", "read", "empty", "limited"} {
		k := cfg.GatewayKeys[0]
		k.ID, k.Env = name, "PRACTICE_"+strings.ToUpper(name)
		t.Setenv(k.Env, rand.Text())
		switch name {
		case "off":
			k.Enabled = &disabled
		case "expired":
			k.Expires = &expires
		case "read":
			k.Scopes = []string{"usage:read"}
		case "empty":
			k.Models = []string{}
		case "limited":
			k.App, k.Models = "observer", []string{"general-chat"}
		}
		cfg.GatewayKeys = append(cfg.GatewayKeys, k)
	}
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+os.Getenv(cfg.Channels[0].Credentials.SecretEnv) ||
			r.Header.Get("X-Application-ID") != "" || r.Header.Get("X-Key-ID") != "" {
			t.Error("upstream received incorrect credentials or identity headers")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer up.Close()
	handler := testHandler(t, cfg, up.URL, up.URL, up.URL)
	for _, tc := range []struct {
		name string
		env  string
		want int
	}{
		{"missing", "", 401}, {"unknown", "unknown", 401},
		{"admin", cfg.Admin.ReadKeyEnv, 401}, {"provider", cfg.Channels[0].Credentials.SecretEnv, 401},
		{"disabled", "PRACTICE_OFF", 401}, {"expired", "PRACTICE_EXPIRED", 401},
		{"read-scope", "PRACTICE_READ", 403}, {"empty-key-models", "PRACTICE_EMPTY", 403},
		{"empty-app-models", "PRACTICE_OBSERVER_KEY", 403}, {"key-cannot-expand-app", "PRACTICE_LIMITED", 403},
		{"writer-inherits", "PRACTICE_WRITER_KEY", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", chatPath, strings.NewReader(chatBody))
			if tc.env == "unknown" {
				req.Header.Set("Authorization", "Bearer "+rand.Text())
			} else if tc.env != "" {
				req.Header.Set("Authorization", "Bearer "+os.Getenv(tc.env))
			}
			req.Header.Set("X-Application-ID", "writer")
			req.Header.Set("X-Key-ID", "writer-main")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want || tc.want == 401 && rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("got %d %s", rec.Code, rec.Body)
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream received %d calls, want 1", calls.Load())
	}
}

func TestIdentityInContext(t *testing.T) {
	cfg := testConfig(t)
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range cfg.GatewayKeys {
		req := httptest.NewRequest("POST", chatPath, nil)
		req.Header.Set("Authorization", "Bearer "+os.Getenv(key.Env))
		req.Header.Set("X-Application-ID", "invented")
		rec := httptest.NewRecorder()
		s.requireScope("inference:invoke", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := caller(r)
			if p.appID != key.App || p.keyID != key.ID {
				t.Fatalf("unexpected identity %s/%s", p.appID, p.keyID)
			}
			w.WriteHeader(204)
		})).ServeHTTP(rec, req)
		if rec.Code != 204 {
			t.Fatalf("middleware returned %d", rec.Code)
		}
	}
}

func TestConfigAtStartup(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *Config)
	}{
		{"unknown-app", func(_ *testing.T, c *Config) { c.GatewayKeys[0].App = "missing" }},
		{"unknown-scope", func(_ *testing.T, c *Config) { c.GatewayKeys[0].Scopes = []string{"invoke"} }},
		{"unknown-model", func(_ *testing.T, c *Config) { c.Applications[0].Models = []string{"other"} }},
		{"duplicate-key", func(_ *testing.T, c *Config) { c.GatewayKeys[1].ID = c.GatewayKeys[0].ID }},
		{"shared-value", func(t *testing.T, c *Config) {
			t.Setenv(c.GatewayKeys[0].Env, os.Getenv(c.Channels[0].Credentials.SecretEnv))
		}},
		{"missing-secret", func(t *testing.T, c *Config) { t.Setenv(c.GatewayKeys[0].Env, "") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			tc.change(t, cfg)
			if _, err := NewServer(cfg); err == nil {
				t.Fatal("expected startup to fail")
			}
		})
	}
}

func TestYAMLFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "example.yaml")
	// LoadConfig only decodes YAML. NewServer validates application references.
	const sample = `gateway_keys:
  - id: explicit-empty
    allowed_models: []
  - id: inherited
`
	if err := os.WriteFile(path, []byte(sample), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != "127.0.0.1:8080" || cfg.GatewayKeys[0].Models == nil || len(cfg.GatewayKeys[0].Models) != 0 || cfg.GatewayKeys[1].Models != nil {
		t.Fatal("unexpected default or model-list semantics")
	}
	for _, extra := range []string{"unknown_field: true\n", "---\n{}\n"} {
		if err := os.WriteFile(path, []byte(sample+extra), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Fatal("expected invalid YAML config to be rejected")
		}
	}
}
```

<a id="f-4-2"></a>

### 4.02　修改 `internal/gateway/proxy_test.go`

保留对方法、Header、请求大小、别名改写和上游错误的断言。原本“全部流式请求都被拒绝”的用例现在指向明确关闭流式能力的 `code-chat`。空消息数组用已授权模型测试，可以确定请求真正走到了正文校验分支。

```go
package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
)

const chatBody = `{"model":"general-chat","messages":[{"role":"user","content":"你好"}]}`

func TestChatRelay(t *testing.T) {
	cfg := testConfig(t)
	const reply = `{"choices":[{"message":{"role":"assistant","content":"收到"},"finish_reason":"stop"}]}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var want map[string]json.RawMessage
		if err := json.Unmarshal([]byte(chatBody), &want); err != nil {
			t.Error(err)
			return
		}
		want["model"] = json.RawMessage(`"mock-a-general"`)
		var got map[string]json.RawMessage
		err := json.NewDecoder(r.Body).Decode(&got)
		if err != nil || !reflect.DeepEqual(got, want) || r.Method != "POST" || r.URL.RequestURI() != chatPath {
			t.Errorf("upstream got %s %s, body=%q, err=%v", r.Method, r.URL, got, err)
		}
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer "+os.Getenv("PRACTICE_UPSTREAM_KEY") || r.Header.Get("Cookie") != "" {
			t.Error("unexpected upstream headers")
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Set-Cookie", "upstream=sample")
		_, _ = io.WriteString(w, reply)
	}))
	defer up.Close()

	req := httptest.NewRequest("POST", chatPath, strings.NewReader(chatBody))
	req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
	req.Header.Set("Cookie", "client=sample")
	rec := httptest.NewRecorder()
	handler := testHandler(t, cfg, up.URL, up.URL, up.URL)
	handler.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != reply || rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("Set-Cookie") != "" {
		t.Fatalf("gateway got %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
}

func TestRequestRejectedBeforeUpstream(t *testing.T) {
	cfg := testConfig(t)
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("rejected request reached upstream")
	}))
	defer up.Close()
	handler := testHandler(t, cfg, up.URL, up.URL, up.URL)
	for _, tc := range []struct {
		name, method, body string
		status             int
	}{
		{"method", "GET", "", 405},
		{"broken-json", "POST", "{", 400},
		{"missing-model", "POST", `{"messages":[{}]}`, 400},
		{"empty-messages", "POST", `{"model":"general-chat","messages":[]}`, 400},
		{"text-only-route", "POST", `{"model":"code-chat","messages":[{"role":"user","content":"x"}],"stream":true}`, 400},
		{"duplicate-model", "POST", `{"model":"busy","model":"general-chat","messages":[{}]}`, 400},
		{"model-spelling", "POST", `{"model":"general-chat","Model":"busy","messages":[{}]}`, 400},
		{"denied-model", "POST", `{"model":"busy","messages":[{}]}`, 403},
		{"too-large", "POST", strings.Repeat(" ", maxRequestBytes+1), 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, chatPath, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.status || !json.Valid(rec.Body.Bytes()) {
				t.Fatalf("got %d %s", rec.Code, rec.Body)
			}
		})
	}
}

func TestUpstreamFailures(t *testing.T) {
	cfg := testConfig(t)
	for _, tc := range []struct {
		name           string
		upstream, want int
		code           string
	}{
		{"rate-limit", 429, 429, "upstream_rate_limit"},
		{"provider-failure", 500, 500, "upstream_server"},
		{"redirect", 307, 502, "upstream_protocol"},
		{"offline", 0, 502, "upstream_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != chatPath {
					t.Error("gateway followed redirect")
				}
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.upstream)
				_, _ = io.WriteString(w, "provider-only detail")
			}))
			defer up.Close()
			if tc.name == "offline" {
				up.Close()
			}
			rec := httptest.NewRecorder()
			handler := testHandler(t, cfg, up.URL, up.URL, up.URL)
			req := httptest.NewRequest("POST", chatPath, strings.NewReader(chatBody))
			req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
			handler.ServeHTTP(rec, req)
			var result struct {
				Error struct{ Code string }
			}
			if json.Unmarshal(rec.Body.Bytes(), &result) != nil || result.Error.Code != tc.code || rec.Code != tc.want ||
				rec.Header().Get("Location") != "" || strings.Contains(rec.Body.String(), "provider-only detail") {
				t.Fatalf("got %d %v %s", rec.Code, rec.Header(), rec.Body)
			}
		})
	}
}
```

<a id="f-4-3"></a>

### 4.03　修改 `internal/gateway/routing_test.go`

保留两个 Chat 候选的命中次数和嵌套业务字段检查。测试里的路由模型目录增加 `general-response`；`claude-text` 即使在 writer 的权限里，也不应混入 OpenAI 目录。原来的未知协议用例改成真正未知的名字。

```go
package gateway

import (
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCandidateSelection(t *testing.T) {
	const metadata = `{"model":"general-chat","order":9007199254740993}`
	const tools = `[{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{"model":{"type":"string","default":"general-chat"}}}}}]`
	const messages = `[{"role":"assistant","tool_calls":[{"id":"call-1","type":"function","function":{"name":"lookup","arguments":"{\"model\":\"general-chat\"}"}}]}]`
	for _, tc := range []struct {
		name, alias, state string
		wantStatus         int
		wantA, wantB       int32
		wantModel          string
	}{
		{"first-candidate", "general-chat", "", 200, 1, 0, "mock-a-general"},
		{"code-alias", "code-chat", "", 200, 0, 1, "mock-b-code"},
		{"missing-key", "general-chat", "no-a", 200, 0, 1, "mock-b-general"},
		{"disabled", "general-chat", "disable-a", 200, 0, 1, "mock-b-general"},
		{"no-candidate", "general-chat", "no-keys", 503, 0, 0, ""},
		{"outside-route", "code-chat", "no-b", 503, 0, 0, ""},
		{"forbidden", "mock-a-general", "", 403, 0, 0, ""},
		{"provider-429", "general-chat", "reject-a", 429, 1, 0, "mock-a-general"},
		{"connect-failure", "general-chat", "stop-a", 502, 0, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			var hits [2]atomic.Int32
			mock := func(i int) *httptest.Server {
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits[i].Add(1)
					env := cfg.Channels[i].Credentials.SecretEnv
					if r.Method != "POST" || r.URL.RequestURI() != chatPath || r.Header.Get("Authorization") != "Bearer "+os.Getenv(env) || r.Header.Get("X-Upstream-URL") != "" {
						t.Error("incorrect upstream path, method or headers")
					}
					var fields map[string]json.RawMessage
					var model string
					if json.NewDecoder(r.Body).Decode(&fields) != nil || json.Unmarshal(fields["model"], &model) != nil ||
						model != tc.wantModel || string(fields["metadata"]) != metadata || string(fields["tools"]) != tools || string(fields["messages"]) != messages {
						t.Error("unexpected model or nested business data")
					}
					w.Header().Set("Content-Type", "application/json")
					if tc.state == "reject-a" && i == 0 {
						w.WriteHeader(429)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"model": model, "choices": []any{map[string]any{"message": map[string]string{"content": "ok"}, "finish_reason": "stop"}}})
				}))
			}
			a, b := mock(0), mock(1)
			defer a.Close()
			defer b.Close()
			switch tc.state {
			case "no-a", "no-keys":
				t.Setenv(cfg.Channels[0].Credentials.SecretEnv, "")
			case "disable-a":
				cfg.Channels[0].Enabled = false
			case "stop-a":
				a.Close()
			}
			if tc.state == "no-b" || tc.state == "no-keys" {
				t.Setenv(cfg.Channels[1].Credentials.SecretEnv, "")
			}
			handler := testHandler(t, cfg, a.URL, b.URL, b.URL)
			body := `{"model":"` + tc.alias + `","messages":` + messages + `,"metadata":` + metadata + `,"tools":` + tools + `}`
			req := httptest.NewRequest("POST", chatPath, strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
			req.Header.Set("X-Upstream-URL", b.URL+"/other")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus || hits[0].Load() != tc.wantA || hits[1].Load() != tc.wantB {
				t.Fatalf("status %d, calls A=%d B=%d", rec.Code, hits[0].Load(), hits[1].Load())
			}
			if rec.Code == 503 && !strings.Contains(rec.Body.String(), `"code":"channel_unavailable"`) {
				t.Fatalf("unexpected error %s", rec.Body)
			}
		})
	}
}

func TestModelDirectory(t *testing.T) {
	cfg := testConfig(t)
	for _, k := range []struct {
		env            string
		models, scopes []string
	}{
		{"PRACTICE_CATALOG_LIMITED", []string{"general-chat"}, []string{"inference:invoke"}},
		{"PRACTICE_CATALOG_EMPTY", []string{}, []string{"inference:invoke"}},
		{"PRACTICE_CATALOG_READ", nil, []string{"usage:read"}},
	} {
		key := cfg.GatewayKeys[0]
		key.ID, key.Env, key.Models, key.Scopes = k.env, k.env, k.models, k.scopes
		t.Setenv(key.Env, rand.Text())
		cfg.GatewayKeys = append(cfg.GatewayKeys, key)
	}
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("listing models contacted a provider")
	}))
	defer up.Close()
	handler := testHandler(t, cfg, up.URL, up.URL, up.URL)
	for _, tc := range []struct {
		env    string
		status int
		ids    []string
	}{
		{"PRACTICE_WRITER_KEY", 200, []string{"code-chat", "general-chat", "general-response"}},
		{"PRACTICE_OBSERVER_KEY", 200, []string{"code-chat"}},
		{"PRACTICE_CATALOG_LIMITED", 200, []string{"general-chat"}}, {"PRACTICE_CATALOG_EMPTY", 200, []string{}},
		{"PRACTICE_CATALOG_READ", 403, nil}, {"", 401, nil},
	} {
		req := httptest.NewRequest("GET", "/v1/models", nil)
		if tc.env != "" {
			req.Header.Set("Authorization", "Bearer "+os.Getenv(tc.env))
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("%s: got %d %s", tc.env, rec.Code, rec.Body)
		}
		if rec.Code != 200 {
			continue
		}
		var list struct {
			Object string
			Data   []struct{ ID, Object string }
		}
		if json.Unmarshal(rec.Body.Bytes(), &list) != nil || list.Object != "list" || list.Data == nil {
			t.Fatalf("invalid list: %s", rec.Body)
		}
		var ids []string
		for _, item := range list.Data {
			if item.Object != "model" {
				t.Fatalf("unexpected item %v", item)
			}
			ids = append(ids, item.ID)
		}
		if !slices.Equal(ids, tc.ids) {
			t.Fatalf("%s: got %v, want %v", tc.env, ids, tc.ids)
		}
	}
}

func TestBadRoutesFailAtStartup(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"unknown channel":        func(c *Config) { c.Routes[0].Candidates[0].Channel = "missing" },
		"duplicate route":        func(c *Config) { c.Routes = append(c.Routes, c.Routes[0]) },
		"duplicate channel":      func(c *Config) { c.Channels[1].ID = c.Channels[0].ID },
		"duplicate candidate":    func(c *Config) { c.Routes[0].Candidates[1] = c.Routes[0].Candidates[0] },
		"missing real model":     func(c *Config) { c.Routes[0].Candidates[0].Model = "" },
		"unknown protocol":       func(c *Config) { c.Routes[0].Protocol = "unknown" },
		"incompatible channel":   func(c *Config) { c.Channels[0].Protocols = []string{"responses"} },
		"all disabled":           func(c *Config) { c.Channels[1].Enabled = false },
		"app secret as provider": func(c *Config) { c.Channels[0].Credentials.SecretEnv = c.GatewayKeys[0].Env },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t)
			change(cfg)
			if _, err := NewServer(cfg); err == nil {
				t.Fatal("expected startup failure")
			}
		})
	}
}
```

<a id="f-4-4"></a>

### 4.04　新增 `internal/gateway/stream_test.go`

`TestLiveStream` 用一道同步门验证首帧延迟。上游写完首帧后停住，直到测试客户端读到原始字节才放行。三个协议都跑正常结束、客户端关闭、上游提前结束三个场景。这样能发现“所有内容都返回了，但其实是末尾一次性送到”的错误。小字节限额用例用几十字节就能触发边界。

```go
package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestSSEBoundaries(t *testing.T) {
	chat := "data: {\"choices\":[\r\ndata: {\"index\":0,\"finish_reason\":\"length\"}]}\r\n\r\n"
	done := "data: [DONE]\r\n\r\n"
	resp := "event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\"}}\n\n"
	msg := "data: {\"type\":\"message_start\"}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n"
	for _, tc := range []struct {
		name, protocol, wire, want string
		event, total, observe      int
	}{
		{"multi-data-crlf", chatProtocol, ": heartbeat\r\n\r\n" + chat + done, "incomplete", 512, 1024, 512},
		{"responses", responsesProtocol, resp, "incomplete", 512, 1024, 512},
		{"messages", messagesProtocol, msg, "incomplete", 512, 1024, 512},
		{"provider-error", messagesProtocol, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\"}}\n\n", "failed", 512, 1024, 512},
		{"unobserved-terminal", responsesProtocol, resp, "unknown", 512, 1024, 16},
		{"drop-observation", chatProtocol, chat + done, "unknown", 512, 1024, 32},
		{"long-line", chatProtocol, ":" + strings.Repeat("x", 7000) + "\r\n\r\n" + chat + done, "incomplete", 8000, 9000, 8000},
		{"event-limit", chatProtocol, chat + done, "", 8, 1024, 8},
		{"total-limit", chatProtocol, chat + done, "", 512, len(chat) + 2, 512},
		{"eof-before-done", chatProtocol, chat, "", 512, 1024, 512},
		{"done-without-finish", chatProtocol, done, "", 512, 1024, 512},
		{"partial-event", responsesProtocol, strings.TrimSuffix(resp, "\n"), "", 512, 1024, 512},
		{"contradictory-terminal", responsesProtocol, strings.Replace(resp, `"status":"incomplete"`, `"status":"completed"`, 1), "", 512, 1024, 512},
		{"missing-start", messagesProtocol, "data: {\"type\":\"message_stop\"}\n\n", "", 512, 1024, 512},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			obs := &observation{protocol: tc.protocol, toolBytesLeft: tc.observe}
			err := relaySSE(rec, strings.NewReader(tc.wire), obs, tc.event, tc.total, tc.observe)
			if tc.want == "" {
				if err == nil {
					t.Fatal("expected interrupted stream")
				}
				return
			}
			if err != nil || obs.Outcome() != tc.want || rec.Body.String() != tc.wire {
				t.Fatalf("outcome %q, error %v, wire %q", obs.Outcome(), err, rec.Body)
			}
		})
	}
}

func TestLiveStream(t *testing.T) {
	for _, tc := range []struct{ path, body, first, end string }{
		{chatPath, `{"model":"general-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"}}]}\n\n",
			"data: {\"choices\":[{\"index\":0,\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"},
		{"/v1/responses", `{"model":"general-response","input":"hi","stream":true}`,
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n",
			"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"},
		{"/v1/messages", `{"model":"claude-text","max_tokens":12,"messages":[{"role":"user","content":"hi"}],"stream":true}`,
			"data: {\"type\":\"message_start\"}\n\n",
			"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n"},
	} {
		for _, mode := range []string{"finish", "cancel", "truncate"} {
			t.Run(tc.path+"/"+mode, func(t *testing.T) {
				cfg := testConfig(t)
				release, cancelled := make(chan struct{}), make(chan struct{})
				up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != tc.path || r.Header.Get("Accept") != "text/event-stream" {
						t.Error("wrong native upstream endpoint/Accept")
					}
					if tc.path == "/v1/messages" {
						if r.Header.Get("X-Api-Key") != os.Getenv("PRACTICE_MESSAGES_KEY") || r.Header.Get("Authorization") != "" || r.Header.Get("anthropic-version") != messagesVersion {
							t.Error("wrong Messages headers")
						}
					} else if r.Header.Get("Authorization") != "Bearer "+os.Getenv("PRACTICE_UPSTREAM_KEY") || r.Header.Get("X-Api-Key") != "" {
						t.Error("wrong OpenAI headers")
					}
					var fields object
					if json.NewDecoder(r.Body).Decode(&fields) != nil || tc.path == "/v1/responses" && string(fields["store"]) != "false" {
						t.Error("bad forwarded request")
					}
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, tc.first)
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
						close(cancelled)
					case <-release:
						if mode == "finish" {
							io.WriteString(w, tc.end)
						}
					case <-time.After(4 * time.Second):
						t.Error("gateway did not deliver first event in time")
					}
				}))
				defer up.Close()
				gw := httptest.NewServer(testHandler(t, cfg, up.URL, up.URL, up.URL))
				defer gw.Close()
				req, _ := http.NewRequest("POST", gw.URL+tc.path, strings.NewReader(tc.body))
				if tc.path == "/v1/messages" {
					req.Header.Set("X-Api-Key", os.Getenv("PRACTICE_WRITER_KEY"))
				} else {
					req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
				}
				client := http.Client{Timeout: 3 * time.Second}
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				first := make([]byte, len(tc.first))
				r := bufio.NewReader(res.Body)
				if _, err := io.ReadFull(r, first); err != nil || res.StatusCode != 200 || string(first) != tc.first {
					t.Fatalf("first event %q, %v", first, err)
				}
				if mode == "cancel" {
					res.Body.Close()
					select {
					case <-cancelled:
					case <-time.After(2 * time.Second):
						t.Fatal("upstream did not observe cancellation")
					}
					return
				}
				close(release)
				tail, err := io.ReadAll(r)
				if mode == "truncate" {
					if !errors.Is(err, io.ErrUnexpectedEOF) || len(tail) != 0 {
						t.Fatalf("expected truncated HTTP body, got %q %v", tail, err)
					}
				} else if err != nil || !bytes.Equal(tail, []byte(tc.end)) {
					t.Fatalf("tail %q, %v", tail, err)
				}
			})
		}
	}
}

func TestProtocolPreflight(t *testing.T) {
	cfg := testConfig(t)
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("rejected request reached upstream") }))
	defer up.Close()
	h := testHandler(t, cfg, up.URL, up.URL, up.URL)
	for _, tc := range []struct {
		path, body, header, value string
		status                    int
	}{
		{"/v1/responses", `{"model":"general-response","input":"hi","store":true}`, "", "", 400},
		{"/v1/responses", `{"model":"general-response","input":"hi","background":true}`, "", "", 400},
		{"/v1/responses", `{"model":"general-response","input":"hi","previous_response_id":"r"}`, "", "", 400},
		{"/v1/responses", `{"model":"general-response","input":[{"type":"item_reference","id":"r"}]}`, "", "", 400},
		{chatPath, `{"model":"general-chat","n":2,"messages":[{"role":"user","content":"hi"}]}`, "", "", 400},
		{chatPath, `{"model":"general-response","messages":[]}`, "", "", 400},
		{"/v1/messages", `{"model":"claude-text","messages":[]}`, "", "", 400},
		{"/v1/messages", `{"model":"claude-text","messages":[{"role":"user","content":"hi"}],"max_tokens":1}`, "anthropic-beta", "test", 400},
		{"/v1/messages", `{"model":"claude-text","messages":[{"role":"user","content":"hi"}],"max_tokens":1}`, "anthropic-version", "other", 400},
		{"/v1/messages", `{}`, "X-Api-Key", "different", 401},
	} {
		req := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
		if tc.header != "" {
			req.Header.Add(tc.header, tc.value)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.path, rec.Code, rec.Body)
		}
		if tc.path == "/v1/messages" {
			var e struct{ Type string }
			if json.Unmarshal(rec.Body.Bytes(), &e) != nil || e.Type != "error" {
				t.Fatal("missing Messages error envelope")
			}
		}
	}
}

func TestJSONOutcomes(t *testing.T) {
	for _, tc := range []struct{ protocol, body, want string }{
		{chatProtocol, `{"choices":[{"finish_reason":"length","message":{"role":"assistant","content":"part"}}]}`, "incomplete"},
		{chatProtocol, `{"choices":[]}`, ""},
		{responsesProtocol, `{"status":"incomplete"}`, "incomplete"},
		{responsesProtocol, `{"status":"failed","error":{"code":"server_error"}}`, "failed"},
		{messagesProtocol, `{"type":"message","role":"assistant","content":[],"stop_reason":"max_tokens"}`, "incomplete"},
		{messagesProtocol, `{"type":"message","role":"assistant","content":[],"stop_reason":"stop"}`, ""},
	} {
		o := &observation{protocol: tc.protocol}
		err := o.JSON([]byte(tc.body))
		if (err != nil) != (tc.want == "") || o.outcome != tc.want {
			t.Fatalf("%s got %q %v", tc.protocol, o.outcome, err)
		}
	}
}

func TestChatToolFragments(t *testing.T) {
	first := `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-1","type":"function","function":{"name":"get_label","arguments":"{"}}]}}]}`
	last := `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}`
	for _, tc := range []struct {
		name, second, want string
		budget             int
	}{
		{"complete", last, "completed", 1024},
		{"partial", strings.Replace(last, `"arguments":"}"`, `"arguments":""`, 1), "", 1024},
		{"over-budget", last, "unknown", len(first)},
	} {
		o := &observation{protocol: chatProtocol, toolBytesLeft: tc.budget}
		for _, chunk := range []string{first, tc.second} {
			if err := o.Event("", []byte(chunk)); err != nil {
				t.Fatal(err)
			}
		}
		err := o.Event("", []byte("[DONE]"))
		if (err != nil) != (tc.want == "") || o.Outcome() != tc.want {
			t.Fatalf("%s: %q %v", tc.name, o.Outcome(), err)
		}
	}
}

func TestToolsDisabledOnRoute(t *testing.T) {
	cfg := testConfig(t)
	cfg.Routes[0].Capabilities = []string{"text", "streaming"}
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected model call") }))
	defer up.Close()
	h := testHandler(t, cfg, up.URL, up.URL, up.URL)
	req := httptest.NewRequest("POST", chatPath, strings.NewReader(`{"model":"general-chat","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"local","parameters":{}}}]}`))
	req.Header.Set("Authorization", "Bearer "+os.Getenv("PRACTICE_WRITER_KEY"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
}
```

## 5. 用 SDK 完成一次真正的客户端工具回合

<a id="f-5-1"></a>

### 5.01　新增 `examples/mock_native.py`

前三章的 Go Mock 继续用于单独练习 Chat JSON。这次用一个 Python 标准库程序监听 18081、18082、18083 三个端口，产生可预测的原生 JSON 或 SSE，并在第二轮核对工具结果和调用 ID。它只模拟本章的固定用例，工具名为 `get_label` 和 `get_color`。启动它之前，先结束占用这些端口的旧练习进程。

```python
"""Three local fixture listeners. Uses no external services."""
import json
import os
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

CHAT, RESPONSES, MESSAGES = "/v1/chat/completions", "/v1/responses", "/v1/messages"

class Upstream(BaseHTTPRequestHandler):

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        key = self.server.secret
        if self.server.messages:
            valid = (self.path == MESSAGES and self.headers.get("x-api-key") == key
                     and self.headers.get("anthropic-version") == "2023-06-01"
                     and self.headers.get("Authorization") is None)
        else:
            valid = (self.path in (CHAT, RESPONSES) and self.headers.get("Authorization") == "Bearer " + key
                     and self.headers.get("x-api-key") is None)
        if not valid:
            self.send_error(401)
            return
        if self.path == RESPONSES and body.get("store") is not False:
            self.send_error(400, "expected store=false")
            return
        if body.get("messages", [{}])[0].get("content") == "模拟限流":
            self.send_error(429)
            return
        stream = body.get("stream", False)
        print(self.server.server_port, self.path, body["model"], "SSE" if stream else "JSON", flush=True)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
        self.end_headers()
        {CHAT: self.chat, RESPONSES: self.response_api, MESSAGES: self.messages}[self.path](body, stream)

    def emit(self, value, streamed=False, name=None):
        payload = json.dumps(value)
        if streamed:
            prefix = f"event: {name}\n" if name else ""
            payload = f"{prefix}data: {payload}\n\n"
        self.wfile.write(payload.encode())
        self.wfile.flush()

    def chat(self, body, stream):
        history = body["messages"]
        if history[0].get("content") == "cancel-stream":
            chunk = {"id":"cancel","object":"chat.completion.chunk","created":1,"model":body["model"],
                     "choices":[{"index":0,"delta":{"content":"x" * 1024},"finish_reason":None}]}
            try:
                for _ in range(100):
                    self.emit(chunk, True)
                    time.sleep(0.02)
            except (BrokenPipeError, ConnectionResetError):
                print("cancelled at mock", flush=True)
            return
        use_tool = isinstance(body.get("tool_choice"), dict)
        if len(history) > 1:
            assert history[-2]["tool_calls"][0]["id"] == history[-1]["tool_call_id"] == "chat-call"
            assert history[-1]["content"] == "example"
        message = {"role": "assistant", "content": None if use_tool else "hello"}
        if use_tool:
            message["tool_calls"] = [{"id": "chat-call", "type": "function",
                                      "function": {"name": "get_label", "arguments": "{}"}}]
        finish = "tool_calls" if use_tool else "stop"
        base = {"id": "chat-id", "created": 1, "model": body["model"],
                "object": "chat.completion.chunk" if stream else "chat.completion"}
        if not stream:
            self.emit({**base, "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
            return
        if use_tool:
            message["tool_calls"][0]["index"] = 0
        if use_tool:
            message["tool_calls"][0]["function"]["arguments"] = "{"
        self.emit({**base, "choices": [{"index": 0, "delta": message, "finish_reason": None}]}, True)
        if use_tool:
            tail = {"tool_calls": [{"index": 0, "function": {"arguments": "}"}}]}
            self.emit({**base, "choices": [{"index": 0, "delta": tail, "finish_reason": None}]}, True)
        time.sleep(0.15)
        self.emit({**base, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]}, True)
        self.wfile.write(b"data: [DONE]\n\n")

    def response_api(self, body, stream):
        assert body["store"] is False
        if isinstance(body.get("tool_choice"), dict):
            output = [{"type": "function_call", "id": "item-id", "call_id": "rsp-call",
                       "name": "get_label", "arguments": "{}", "status": "completed"}]
        else:
            if isinstance(body["input"], list) and len(body["input"]) > 1:
                assert body["input"][-2]["call_id"] == body["input"][-1]["call_id"]
                assert body["input"][-2]["id"] == "item-id"
                assert body["input"][-1]["call_id"] == "rsp-call" and body["input"][-1]["output"] == "example"
            output = [{"type": "message", "id": "msg-id", "role": "assistant", "status": "completed",
                       "content": [{"type": "output_text", "text": "hello", "annotations": []}]}]
        final = {"id": "response-id", "object": "response", "created_at": 1, "status": "completed",
                 "model": body["model"], "output": output, "usage": {"input_tokens": 4, "output_tokens": 2}}
        if stream:
            tool = output[0]["type"] == "function_call"
            kind = "response.function_call_arguments.delta" if tool else "response.output_text.delta"
            for seq, delta in enumerate(["{", "}"] if tool else ["hel", "lo"]):
                self.emit({"type": kind, "sequence_number": seq, "output_index": 0, "content_index": 0,
                           "item_id": output[0]["id"], "delta": delta}, True, kind)
                time.sleep(0.04)
            event = "response.completed"
            self.emit({"type": event, "sequence_number": 2, "response": final}, True, event)
        else:
            self.emit(final)

    def messages(self, body, stream):
        use_tools = body.get("tool_choice", {}).get("type") == "any"
        if len(body["messages"]) > 1:
            assert [x["id"] for x in body["messages"][-2]["content"]] == ["t0", "t1"]
            results = body["messages"][-1]["content"]
            assert [(b["tool_use_id"], b["content"]) for b in results] == [("t0", "example"), ("t1", "blue")]
        content = ([{"type": "tool_use", "id": f"t{i}", "name": t["name"], "input": {}}
                    for i, t in enumerate(body["tools"])] if use_tools else [{"type": "text", "text": "hello"}])
        stop = "tool_use" if use_tools else "end_turn"
        usage = {"input_tokens": 4, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 2,
                 "output_tokens": 3}
        message = {"id": "msg-id", "type": "message", "role": "assistant", "model": body["model"],
                   "content": content, "stop_reason": stop, "stop_sequence": None, "usage": usage}
        if not stream:
            self.emit(message)
            return

        def event(kind, **data):
            self.emit({"type": kind, **data}, True, kind)

        event("message_start", message={**message, "content": [], "stop_reason": None,
                                         "usage": {**usage, "output_tokens": 0}})
        for i, block in enumerate(content):
            event("content_block_start", index=i, content_block=block if use_tools else {**block, "text": ""})
            if block["type"] == "tool_use":
                for fragment in ["{", "}"]:
                    event("content_block_delta", index=i, delta={"type": "input_json_delta", "partial_json": fragment})
            else:
                for piece in ["hel", "lo"]:
                    event("content_block_delta", index=i, delta={"type": "text_delta", "text": piece})
            event("content_block_stop", index=i)
        event("message_delta", delta={"stop_reason": stop, "stop_sequence": None}, usage={"output_tokens": 3})
        event("message_stop")


if __name__ == "__main__":
    with ExitStack() as stack:
        for port, env, messages in [(18081, "PRACTICE_UPSTREAM_KEY", False),
                                    (18082, "PRACTICE_UPSTREAM_B_KEY", False),
                                    (18083, "PRACTICE_MESSAGES_KEY", True)]:
            server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", port), Upstream))
            server.secret = os.environ[env]
            server.messages = messages
            Thread(target=server.serve_forever, daemon=True).start()
            stack.callback(server.shutdown)
        print("mock listeners ready", flush=True)
        try:
            Event().wait()
        except KeyboardInterrupt:
            pass
```

<a id="f-5-2"></a>

### 5.02　新增 `examples/tools_demo.py`

脚本头固定 `openai==1.109.1` 和 `anthropic==0.69.0`，与原项目的 Python 验收版本一致。SDK 自动重试设为零。每种协议都先走一次 JSON 工具调用，再走一次 SSE 工具调用；第二轮均使用 JSON，便于核对最终文本。脚本最后主动关闭一个仍在输出的 Chat 流。

```python
# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["openai==1.109.1", "anthropic==0.69.0"]
# ///
import json
import os
from anthropic import Anthropic

from openai import OpenAI

origin = os.getenv("GATEWAY_ORIGIN", "http://127.0.0.1:8080")
client = OpenAI(base_url=origin + "/v1",
                api_key=os.environ["PRACTICE_WRITER_KEY"], timeout=200, max_retries=0)
schema = {"type": "object", "properties": {}, "additionalProperties": False}
function = {"name": "get_label", "description": "Read a local example label", "parameters": schema}


def tool_result(name, arguments):
    if name != "get_label" or json.loads(arguments) != {}:
        raise ValueError("unexpected tool or parameters")
    return "example"


def chat(stream):
    alias = os.getenv("CHAT_MODEL", "general-chat")
    history = [{"role": "user", "content": "Call get_label, then tell me its result."}]
    request = dict(model=alias, messages=history, tools=[{"type": "function", "function": function}])
    choice = {"type": "function", "function": {"name": "get_label"}}
    if stream:
        with client.chat.completions.stream(**request, tool_choice=choice) as events:
            events.until_done()
            first = events.get_final_completion()
    else:
        first = client.chat.completions.create(**request, tool_choice=choice)
    message = first.choices[0].message
    if first.choices[0].finish_reason != "tool_calls" or not message.tool_calls:
        raise ValueError("expected complete client tool calls")
    history.append(message.model_dump(include={"role", "content", "refusal", "tool_calls"}, exclude_none=True))
    for call in message.tool_calls:
        history.append({"role": "tool", "tool_call_id": call.id,
                        "content": tool_result(call.function.name, call.function.arguments)})
    final = client.chat.completions.create(**request, tool_choice="none")
    assert final.choices[0].message.content == "hello"


def responses(stream):
    history = [{"role": "user", "content": "Call get_label, then tell me its result."}]
    request = dict(model=os.getenv("RESPONSES_MODEL", "general-response"), input=history,
                   tools=[{"type": "function", **function}])
    first = client.responses.create(**request, stream=stream,
                                    tool_choice={"type": "function", "name": "get_label"})
    if stream:
        fragments = []
        with first as events:
            for event in events:
                if event.type == "response.cancelled":
                    raise ValueError("Tool response was cancelled by the provider")
                if event.type == "response.function_call_arguments.delta":
                    fragments.append(event.delta)
                if event.type in ("response.completed", "response.failed", "response.incomplete"):
                    first = event.response
                    break
                if event.type == "error":
                    raise ValueError(f"Responses stream error: {event.code}: {event.message}")
            else:
                raise ValueError("Responses stream ended before a terminal event")
        assert "".join(fragments) == "{}"
    if first.status != "completed":
        detail = first.error or first.incomplete_details
        raise ValueError(f"Tool response ended with {first.status}: {detail}")
    history.extend(item.model_dump(exclude_none=True) for item in first.output)
    calls = [item for item in first.output if item.type == "function_call"]
    if not calls:
        raise ValueError("expected a function call")
    for call in calls:
        history.append({"type": "function_call_output", "call_id": call.call_id,
                        "output": tool_result(call.name, call.arguments)})
    assert client.responses.create(**request, tool_choice="none").output_text == "hello"



messages_client = Anthropic(base_url=origin, api_key=os.environ["PRACTICE_WRITER_KEY"],
                   max_retries=0, timeout=200, default_headers={"anthropic-version": "2023-06-01"})
values = {"get_label": "example", "get_color": "blue"}
tools = [{"name": name, "description": "Read the local " + name[4:],
          "input_schema": {"type": "object", "properties": {}, "additionalProperties": False}} for name in values]


def messages(stream):
    history = [{"role": "user", "content": "Use both tools, then report their values."}]
    request = dict(model=os.getenv("MESSAGES_MODEL", "claude-text"), max_tokens=256,
                   messages=history, tools=tools)
    if stream:
        with messages_client.messages.stream(**request, tool_choice={"type": "any"}) as events:
            first = events.get_final_message()
    else:
        first = messages_client.messages.create(**request, tool_choice={"type": "any"})
    if first.stop_reason != "tool_use":
        raise ValueError("expected a complete tool request")
    history.append({"role": "assistant", "content": [b.model_dump(exclude_none=True) for b in first.content]})
    results = []
    for block in first.content:
        if block.type != "tool_use":
            continue
        if block.name not in values or block.input != {}:
            raise ValueError(f"Unsupported tool or arguments for call {block.id} ({block.name})")
        results.append({"type": "tool_result", "tool_use_id": block.id, "content": values[block.name]})
    if not results:
        raise ValueError("no supported tool call")
    history.append({"role": "user", "content": results})
    final = messages_client.messages.create(**request, tool_choice={"type": "none"})
    assert final.content[0].text == "hello"



if __name__ == "__main__":
    for streamed in (False, True):
        for call in (chat, responses, messages):
            call(streamed)
            print(call.__name__, "SSE" if streamed else "JSON", "tool round trip OK")
    with client.chat.completions.create(model="general-chat", stream=True,
            messages=[{"role": "user", "content": "cancel-stream"}]) as events:
        assert next(events).choices[0].delta.content
    print("client closed stream after first delta")
```

## 本步代码里的对象与方法

| 对象或方法 | 在本步的作用 |
| --- | --- |
| `routeKey`、`modelRoute` | 把入口协议、公开别名、能力和候选关联在一起。同一个权限集合可用于三个入口，但上游协议仍需匹配。 |
| `generationRequest` | 保存已授权的模型、原生协议、流式标记、版本和独立的顶层字段表。 |
| `messagesWriter.Unwrap` | Messages 错误可使用自己的 JSON 形状，正常 SSE 仍能通过底层连接 Flush。 |
| `streamObserver`、`observation` | 对同一条请求分别观察每个事件或完整 JSON，保存终态与有界的工具参数片段。 |
| `bufio.Reader.ReadSlice`、`http.ResponseController.Flush` | 逐片段读和发送，避免等待整条上游响应。 |
| `Request.Context`、`resp.Body.Close` | 把客户端关闭传递到上游 HTTP 调用，正常、异常和取消路径都释放响应体。 |

## 本步核心原理

**以参数 `{}` 为例。** 第一帧只有 `{` 时，网关将字节发给下游，客户端继续等待。第二帧补上 `}`，且协议确认完整工具调用以后，客户端才验证工具名和参数、执行本地函数。客户端随后回传的内容取决于入口：

| 协议 | 客户端保留的第一轮输出 | 客户端在第二轮追加什么 |
| --- | --- | --- |
| Chat | 带 `tool_calls` 的 assistant 消息，保留每个调用的 `id` | `role:"tool"` 的消息，`tool_call_id` 对应原 ID |
| Responses | 完整的 `output` 项，包括 `function_call` 的 `id`、`call_id` 和参数 | `function_call_output`，使用同一个 `call_id`，连同全部历史放回 `input` |
| Messages | assistant 的全部内容块，包括两个带 ID 的 `tool_use` | 一条 user 消息，里面每个 `tool_result.tool_use_id` 对应各自的工具调用 |

**把取消和模型结束分开看。** SDK 收到第一个增量后退出流的上下文，网关发现入站连接关闭，模拟上游随后也会观察到连接终止。相反，如果上游先消失而客户端仍在读，客户端应观察到截断。若供应商正常报告输出长度不足，则客户端收到完整的原生结束事件，网关记录 `incomplete`。这三种结果都可能出现在 HTTP 200 之后。

本章沿用源码提交 `2e7d5ae402364f97d01154c40a029a38e3fa5748`。示例聚焦文本与客户端函数工具；完整项目支持的更多生成参数、受限推理能力、分阶段超时和计量尚未引入。可对照[协议兼容矩阵](../docs/compatibility.md)、[请求校验](../internal/gateway/request.go)、[原生响应处理](../internal/gateway/response.go)、[SSE 读取](../internal/gateway/stream.go)、[Messages 终态](../internal/gateway/protocol_messages.go) 与[原项目 SDK 契约夹具](../examples/contracts/run.py)。

## 写完怎么验证

**先验证 Go 部分。** 在本章练习根目录执行。第二条命令运行前三章的回归用例和本章新增用例；第三条单独展开首帧、取消和截断，三个协议共九个子用例。

```sh
go build ./...
go test -count=1 ./...
go test -count=1 -v ./internal/gateway -run '^TestLiveStream$'
```

**在同一终端启动 Mock 和网关。** 需要 `python3`、`uv`、`openssl` 和 curl。确认旧练习已释放 8080、18081、18082、18083。新增的 `PRACTICE_MESSAGES_KEY` 是发给 C 的供应商秘密。下列命令只生成本地临时凭证。

```sh
export PRACTICE_ADMIN_KEY="$(openssl rand -hex 32)"
export PRACTICE_WRITER_KEY="$(openssl rand -hex 32)"
export PRACTICE_OBSERVER_KEY="$(openssl rand -hex 32)"
export PRACTICE_UPSTREAM_KEY="$(openssl rand -hex 32)"
export PRACTICE_UPSTREAM_B_KEY="$(openssl rand -hex 32)"
export PRACTICE_MESSAGES_KEY="$(openssl rand -hex 32)"
export GATEWAY_ORIGIN=http://127.0.0.1:8080
run_dir="$(mktemp -d)"
go build -o "$run_dir/gateway" ./cmd/gateway
python3 -u examples/mock_native.py >"$run_dir/mock.log" 2>&1 &
mock_pid=$!
"$run_dir/gateway" -config config.example.yaml >"$run_dir/gateway.log" 2>&1 &
gateway_pid=$!
curl -fsS --retry 5 --retry-connrefused "$GATEWAY_ORIGIN/healthz"
```

**手工看三条原生报文。** 第一个请求返回 Chat JSON，`finish_reason` 为 `stop`。第二个请求没有提供 `store`，Mock 只有收到 `store:false` 才会接受；`curl -N` 关闭 curl 自己的输出缓冲，你会看到 `response.output_text.delta` 再看到 `response.completed`。第三个以应用 Key 从 Messages 入口调用，事件从 `message_start` 到 `message_stop`。

```sh
curl -fsS "$GATEWAY_ORIGIN/v1/chat/completions" \
  -H "Authorization: Bearer $PRACTICE_WRITER_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"general-chat","messages":[{"role":"user","content":"hi"}]}'
curl -fsSN "$GATEWAY_ORIGIN/v1/responses" \
  -H "Authorization: Bearer $PRACTICE_WRITER_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"general-response","input":"hi","stream":true}'
curl -fsSN "$GATEWAY_ORIGIN/v1/messages" \
  -H "x-api-key: $PRACTICE_WRITER_KEY" -H 'anthropic-version: 2023-06-01' -H 'Content-Type: application/json' \
  -d '{"model":"claude-text","max_tokens":32,"messages":[{"role":"user","content":"hi"}],"stream":true}'
```

**用固定版本 SDK 跑工具闭环。** uv 从脚本头读取依赖，首次执行需要已缓存的依赖或可访问包索引。六行 `tool round trip OK` 应分别对应三个协议的 JSON、SSE 首轮；随后看到客户端主动关闭流。Mock 在后续写 socket 时发现取消，日志会出现 `cancelled at mock`。

```sh
uv run --python 3.13 --script examples/tools_demo.py
cat "$run_dir/gateway.log"
cat "$run_dir/mock.log"
```

**确认不支持的契约在生成前被拒绝。** 两个请求都应返回 400；第二个返回顶层 `type:"error"` 的 Messages 错误。Mock 日志不会新增这两次模型调用。

```sh
curl -sS -i "$GATEWAY_ORIGIN/v1/responses" \
  -H "Authorization: Bearer $PRACTICE_WRITER_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"general-response","input":"hi","store":true}'
curl -sS -i "$GATEWAY_ORIGIN/v1/messages" \
  -H "x-api-key: $PRACTICE_WRITER_KEY" -H 'anthropic-version: unsupported' -H 'Content-Type: application/json' \
  -d '{"model":"claude-text","max_tokens":32,"messages":[{"role":"user","content":"hi"}]}'
kill "$gateway_pid" "$mock_pid"
wait "$gateway_pid" "$mock_pid" 2>/dev/null || true
```

**排查时先看谁拒绝了请求。** `400 protocol_mismatch` 先核对路径和公开别名；Messages 的 401 先核对调用方的 `x-api-key`，上游凭证被拒绝则是 `503 upstream_auth`。终端只在最后一刻显示文本，先用 `curl -N` 排除客户端缓冲，再用 `TestLiveStream` 验证网关的 Flush。若 SDK 中途退出，结合网关的 `outcome` 和 Mock 日志判断是显式取消、供应商截断，还是模型报告了正常终态。

**本章实测记录。** 在空临时目录依次应用第 1～4 章的代码块，Go 1.26.5 在每一章结束时均构建成功并通过该章测试。第 4 步另通过 `go vet ./...` 和 `go test -race -count=1 ./...`。在还原出的网关上，三种协议的普通 JSON 和 SSE 都通过本地 HTTP 验证；九个首帧、取消和上游截断用例均通过。文中的固定版本 Python SDK 跑通六组工具闭环，Chat 客户端在首个增量后关闭，Mock 随后观察到连接取消。所有模型请求均发往本机模拟服务。

## 本步完成检查清单

- [ ] 三种原生协议都能用应用 Key 通过网关请求 JSON 和 SSE；Messages 独用自己的供应商 Key 和版本头。
- [ ] 上游被同步门挡住时客户端已收到首帧；三种协议下客户端主动断开后，上游请求 Context 都能取消。
- [ ] 能区分 `completed`、`incomplete`、`failed`、`unknown` 和断流；能解释为什么不能在已发出的 SSE 后拼一段 JSON 错误。
- [ ] 三种协议分别用 JSON 和 SSE 首轮完成客户端工具闭环，调用 ID、分片参数、工具结果都由本地 Mock 和 SDK 核实。
- [ ] 前三章的鉴权、模型目录、路由选择与上游故障回归仍通过。

下一步：[限流与熔断及故障处理](05-限流与熔断及故障处理.md)。下一章将围绕这些已经能生成、能流式读取、能取消的请求，确定何时占用和释放并发槽，以及何种证据才允许尝试备用渠道。

## 七步学习路线

1. [工程骨架与 HTTP 反向代理](01-工程骨架与HTTP反向代理.md)
2. [配置管理与应用鉴权](02-配置管理与应用鉴权.md)
3. [多渠道管理与模型路由](03-多渠道管理与模型路由.md)
4. [多协议适配与 SSE 流式转发](04-多协议适配与SSE流式转发.md)（本章）
5. [限流与熔断及故障处理](05-限流与熔断及故障处理.md)
6. [Token 计量与成本持久化](06-Token计量与成本持久化.md)
7. [网关可观测性与生产部署](07-网关可观测性与生产部署.md)
