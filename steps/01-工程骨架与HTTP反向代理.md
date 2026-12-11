# 第 1 步｜工程骨架与 HTTP 反向代理

从空目录开始，在本机启动两个 Go 进程。你把一句话发给 8080 端口的网关，18081 端口的模拟模型服务会读到它，再经网关把它回给你。关掉模拟服务重试，网关仍能通过存活检查，但同一条对话请求会得到 502。写完这一章，你应该能指出这两个响应各由谁产生。

## 请求怎么走，这一步改哪里

**先跟一条请求。** 在浏览器打开 `/healthz`，`Server.Handler` 匹配路径，直接用 `writeJSON` 回 200。换成 `POST /v1/chat/completions`，同一个 Handler 把请求交给 `generate`。它先让 `readChat` 读入并校验正文，再用 `s.client.Do(out)` 把正文发给模拟供应商，最后把检查过的 JSON 写回客户端。

**这一步把代码放在哪里？** 想象你在 Java 里给 Controller 加两个接口。健康检查可以当场返回；聊天接口还需要调用外部服务。这里 `server.go` 管方法和路径，`request.go` 管入参，`proxy.go` 管调用上游和回写。启动时，`main.go` 创建一个 `Server`，把它的 Handler 交给 HTTP 服务。这三个文件都声明了 `package gateway`，所以定义在 `proxy.go` 的 `func (s *Server) generate` 就是同一个 `Server` 的方法。

**动手时分两次接线。** 先做到 1.04，亲手拿到健康检查的 200。再写 2.01 和 2.02 的校验和转发，最后在 2.03 把聊天分支接回同一个 Handler。这样你每次只追一个入口。

## 按职责动手写

| 动手顺序与职责 | 要完成的功能 | 按顺序打开的文件 |
| --- | --- | --- |
| 1. 启动入口与路由 | 让网关监听本机，先接通存活检查 | [go.mod](#f-1-1)、[errors.go](#f-1-2)、[server.go](#f-1-3)、[cmd/gateway/main.go](#f-1-4) |
| 2. 请求校验与上游调用 | 检查请求，调用固定上游，把结果写回客户端 | [request.go](#f-2-1)、[proxy.go](#f-2-2)、[接入聊天路由](#f-2-3) |
| 3. 模拟上游与验收 | 提供一个可观察的上游，再用测试核对两侧的 HTTP 报文 | [cmd/mockupstream/main.go](#f-3-1)、[proxy_test.go](#f-3-2) |

## 本步完成后的项目文件树

本章没有前置章节。准备 Go 1.26.0 或更高版本和 curl。全部 Go 代码只使用标准库，无需安装依赖、填写 Key、创建 YAML 或启动数据库。下面的文件写在独立的练习目录里。

```text
go-gateway-practice/
├── go.mod                            # 本步新增 · 1.01
├── cmd/
│   ├── gateway/
│   │   └── main.go                   # 本步新增 · 1.04
│   └── mockupstream/
│       └── main.go                   # 本步新增 · 3.01
└── internal/
    └── gateway/
        ├── errors.go                 # 本步新增 · 1.02
        ├── server.go                 # 1.03 新增，2.03 接入聊天路由
        ├── request.go                # 本步新增 · 2.01
        ├── proxy.go                  # 本步新增 · 2.02
        └── proxy_test.go             # 本步新增 · 3.02
```

## 1. 让网关接住请求

在 `go_gateway` 的**上一级目录**执行以下命令。之后三个终端都以 `go-gateway-practice` 为工作目录。这一节先把健康检查跑通，聊天路由在 2.03 接入。

```sh
go version
mkdir go-gateway-practice
cd go-gateway-practice
mkdir -p cmd/gateway cmd/mockupstream internal/gateway
```

<a id="f-1-1"></a>

### 1.01　新增 `go.mod`

目录名叫 `go-gateway-practice`；模块名沿用原项目的 `go_gateway`。后面入口文件导入本项目的包时用模块名作前缀。

```go.mod
module go_gateway

go 1.26.0
```

<a id="f-1-2"></a>

### 1.02　新增 `internal/gateway/errors.go`

客户端需要同时读到 HTTP 状态和可识别的错误码。先设置响应头，再提交状态，最后编码正文。对网关自己产生的 Chat 错误，沿用原项目的 `error.type`、`error.code`、`error.message` 三个字段。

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
	writeJSON(w, status, map[string]any{
		"error": map[string]string{"type": code, "code": code, "message": message},
	})
}
```

<a id="f-1-3"></a>

### 1.03　新增 `internal/gateway/server.go`

`Server` 保存启动时确定的上游地址和出站客户端。先在 Handler 里实现健康检查和未知路径分支，预留的 `chatPath` 常量在下一节使用。方法不匹配时设置 `Allow`，这样收到 405 的客户端能知道该用什么方法。

```go
package gateway

import (
	"net/http"
	"time"
)

const chatPath = "/v1/chat/completions"

type Server struct {
	upstreamURL string
	client      *http.Client
}

func NewServer(upstreamURL string) *Server {
	return &Server{
		upstreamURL: upstreamURL,
		client: &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				writeError(w, 405, "method_not_allowed", "use GET")
				return
			}
			writeJSON(w, 200, map[string]string{"status": "ok"})
		default:
			writeError(w, 404, "unsupported_endpoint", "endpoint not supported")
		}
	})
}
```

<a id="f-1-4"></a>

### 1.04　新增 `cmd/gateway/main.go`

入站地址属于 `http.Server`，出站地址交给 `gateway.Server`。两者分别固定为回环地址。本章先用一个 15 秒的出站总超时覆盖短 JSON 请求，后面的流式章节会拆开不同阶段的时限。

```go
package main

import (
	"log"
	"net/http"
	"time"

	"go_gateway/internal/gateway"
)

func main() {
	app := gateway.NewServer("http://127.0.0.1:18081/v1/chat/completions")
	server := &http.Server{
		Addr:              "127.0.0.1:8080",
		Handler:           app.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("gateway listening on %s", server.Addr)
	log.Fatal(server.ListenAndServe())
}
```

先在练习根目录运行 `go run ./cmd/gateway`，另开一个终端执行 `curl -i http://127.0.0.1:8080/healthz`。看到 HTTP 200 和 `{"status":"ok"}`，说明从进程入口到 Handler 的路径已通。用 Ctrl-C 停掉这个网关，再继续写转发。

## 2. 完成一次 Chat 转发

一条对话会经过两次独立的 HTTP 交换。网关先从客户端读入 JSON，再作为 HTTP 客户端发起第二次请求。把两次交换连接起来的是请求正文和取消信号。目标地址与请求头由网关决定。

<a id="f-2-1"></a>

### 2.01　新增 `internal/gateway/request.go`

先限制字节数，再解析 JSON。即使客户端分块上传、没有给出 `Content-Length`，`MaxBytesReader` 也能在读取时限制正文。用顶层字段检查 `model`、非空的 `messages` 数组和 `stream`，同时保留原始字节供下一步转发。

```go
package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxRequestBytes = 4 << 20

func readChat(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.URL.RawQuery != "" {
		writeError(w, 400, "invalid_request", "query parameters are not supported")
		return nil, false
	}
	enc := r.Header.Values("Content-Encoding")
	if len(enc) > 0 && (len(enc) != 1 || !strings.EqualFold(enc[0], "identity")) {
		writeError(w, 415, "unsupported_content_encoding", "send uncompressed JSON")
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			writeError(w, 413, "request_too_large", "request exceeds 4 MiB")
		} else {
			writeError(w, 400, "invalid_request", "could not read request body")
		}
		return nil, false
	}

	var fields map[string]json.RawMessage
	var model string
	var messages []json.RawMessage
	if json.Unmarshal(body, &fields) != nil ||
		json.Unmarshal(fields["model"], &model) != nil || strings.TrimSpace(model) == "" ||
		json.Unmarshal(fields["messages"], &messages) != nil || len(messages) == 0 {
		writeError(w, 400, "invalid_request", "expected a model and a non-empty messages array")
		return nil, false
	}
	switch string(fields["stream"]) {
	case "", "false":
		return body, true
	case "true":
		writeError(w, 400, "unsupported_capability", "streaming is not enabled")
	default:
		writeError(w, 400, "invalid_request", "stream must be a boolean")
	}
	return nil, false
}
```

这里对消息只检查数组是否有元素。模拟服务会读取文本消息；完整项目还要检查协议字段、重复键和模型能力。保留原始字节意味着示例中的中文、额外的业务字段和数字都无需经过一次重新编码。

<a id="f-2-2"></a>

### 2.02　新增 `internal/gateway/proxy.go`

整个转发只有一次 `client.Do`。如果上游给出 429 或 5xx，`Do` 一般仍返回一个可读的 HTTP 响应，所以需要单独检查状态。成功的 JSON 在 16 MiB 内完整读出后才向客户端提交状态；如果上游半途断开，这时仍来得及返回 502。

```go
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	body, ok := readChat(w, r)
	if !ok {
		return
	}
	out, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.upstreamURL, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return
	}
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Accept", "application/json")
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
	if !json.Valid(reply.Bytes()) {
		writeError(w, 502, "upstream_protocol", "invalid upstream JSON")
		return
	}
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

多读的 **1 字节**用来区分“响应恰好达到上限”和“响应超过上限”。若只读 16 MiB，无法区分这两种情况。成功分支只把解析过的 `Content-Type` 写回客户端。供应商的错误正文、Cookie 和重定向地址都可能含有只该留在上游的信息，因此网关自己生成错误 JSON。

<a id="f-2-3"></a>

### 2.03　把聊天路由接回 `internal/gateway/server.go`

现在 `generate` 已经写好。在 1.03 的 `switch r.URL.Path` 中，把下面的分支插在 `default:` 前面。执行 `go build ./cmd/gateway` 就能检查路由是否接上。接下来用模拟上游验证完整请求。

```go
		case chatPath:
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				writeError(w, 405, "method_not_allowed", "use POST")
				return
			}
			s.generate(w, r)
```

## 3. 用模拟模型服务观察两端

<a id="f-3-1"></a>

### 3.01　新增 `cmd/mockupstream/main.go`

这个进程代替本地练习中的模型供应商。它匹配与供应商相同的方法和路径，回显第一条文本消息，并在终端打印方法、路径和消息数。约定模型名 `busy` 固定触发 429，方便重复观察错误分支。

```go
package main

import (
	"encoding/json"
	"log"
	"net/http"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || len(input.Messages) == 0 {
			http.Error(w, "expected text messages", http.StatusBadRequest)
			return
		}
		log.Printf("%s %s messages=%d", r.Method, r.URL.Path, len(input.Messages))
		w.Header().Set("Content-Type", "application/json")
		if input.Model == "busy" {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"mock provider detail"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "chatcmpl-local", "object": "chat.completion", "model": input.Model,
			"choices": []any{map[string]any{
				"index": 0, "finish_reason": "stop",
				"message": map[string]string{"role": "assistant", "content": "收到：" + input.Messages[0].Content},
			}},
		})
	})
	log.Print("mock upstream listening on 127.0.0.1:18081")
	log.Fatal(http.ListenAndServe("127.0.0.1:18081", mux))
}
```

<a id="f-3-2"></a>

### 3.02　新增 `internal/gateway/proxy_test.go`

`httptest.NewServer` 在随机本地端口提供真正的上游 HTTP 连接。入站一侧用 `ResponseRecorder` 调用网关 Handler，可以直接检查状态、头和正文。测试里的模型名、凭证头与响应内容都是固定样本。

```go
package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const chatBody = `{"model":"general-chat","messages":[{"role":"user","content":"你好"}]}`

func TestChatRelay(t *testing.T) {
	const reply = `{"choices":[{"message":{"role":"assistant","content":"收到"},"finish_reason":"stop"}]}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != chatBody || r.Method != "POST" || r.URL.RequestURI() != chatPath {
			t.Errorf("upstream got %s %s, body=%q, err=%v", r.Method, r.URL, body, err)
		}
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected upstream headers")
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Set-Cookie", "upstream=sample")
		_, _ = io.WriteString(w, reply)
	}))
	defer up.Close()

	req := httptest.NewRequest("POST", chatPath, strings.NewReader(chatBody))
	req.Header.Set("Authorization", "Bearer example-only")
	req.Header.Set("Cookie", "client=sample")
	rec := httptest.NewRecorder()
	handler := NewServer(up.URL + chatPath).Handler()
	handler.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != reply || rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("Set-Cookie") != "" {
		t.Fatalf("gateway got %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
}

func TestRequestRejectedBeforeUpstream(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("rejected request reached upstream")
	}))
	defer up.Close()
	handler := NewServer(up.URL + chatPath).Handler()
	for _, tc := range []struct {
		name, method, body string
		status             int
	}{
		{"method", "GET", "", 405},
		{"broken-json", "POST", "{", 400},
		{"missing-model", "POST", `{"messages":[{}]}`, 400},
		{"empty-messages", "POST", `{"model":"m","messages":[]}`, 400},
		{"stream", "POST", `{"model":"m","messages":[{}],"stream":true}`, 400},
		{"too-large", "POST", strings.Repeat(" ", maxRequestBytes+1), 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, chatPath, strings.NewReader(tc.body)))
			if rec.Code != tc.status || !json.Valid(rec.Body.Bytes()) {
				t.Fatalf("got %d %s", rec.Code, rec.Body)
			}
		})
	}
}

func TestUpstreamFailures(t *testing.T) {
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
			handler := NewServer(up.URL + chatPath).Handler()
			req := httptest.NewRequest("POST", chatPath, strings.NewReader(chatBody))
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

## 本步代码里的对象与方法

| 对象或方法 | 在本步的作用 |
| --- | --- |
| `http.Server`、`http.Handler` | 前者监听 8080 并解析 HTTP，后者决定每个方法和路径由谁处理。同一个 Handler 可以同时处理多个请求。 |
| `http.Request`、`r.Context()` | 入站请求携带正文和取消信号。客户端断开时，传给出站请求的 Context 也会取消。 |
| `http.ResponseWriter` | 写给当前客户端。首次提交状态或正文后，HTTP 状态就确定了。 |
| `http.Client`、`http.Transport` | Client 执行请求并决定超时和重定向策略。本章复用一个 Client，由默认 Transport 管理连接池。 |
| `http.MaxBytesReader`、`io.LimitReader`、`io.Copy` | 入站超限由读取错误报告。出站响应先限制读取范围，再复制到缓冲区，按实际读到的字节数判定超限。 |
| `defer resp.Body.Close()` | 一旦取得上游响应，后续任何分支返回都会关闭 Body。正常读到结尾再关闭时，Transport 可以复用连接。入站 Body 则由 HTTP Server 在 Handler 返回后关闭。 |

## 本步核心原理

沿着“你好”这条消息走一遍：

```text
curl → :8080 Handler → generate（readChat → client.Do）→ :18081 模拟供应商
curl ← ResponseWriter ← 已检查的状态、Content-Type 与 JSON ← resp.Body
```

**谁决定请求发往哪里？** `main` 在启动时传入完整的 `upstreamURL`。即使调用方改变 Host、附带 Cookie 或发送 Authorization，`generate` 仍用该 URL 新建请求，并只设置三个上游请求头。若供应商返回 307，`ErrUseLastResponse` 让网关拿到这次响应，避免把同一条生成请求再发往第二个地址。

**什么时候可以给客户端发 200？** 收到上游的响应头时，只能知道供应商开始了响应。网关继续读完有大小限制的 JSON，核对内容后再提交状态。缓冲区和出站请求都只属于这一次调用；多个请求共享的 Client 不保存它们的消息。这个取舍适用于短 JSON；到第 4 步，SSE 需要在生成尚未结束时就把首个事件交给客户端。

**与当前项目怎么接上？** 本章依据 `main` 的提交 `2e7d5ae402364f97d01154c40a029a38e3fa5748`。可以从原项目的 [启动入口](../cmd/gateway/main.go)、[Handler](../internal/gateway/server.go)、[请求预检](../internal/gateway/request.go)、[代理](../internal/gateway/proxy.go)、[响应处理](../internal/gateway/response.go) 和 [错误结构](../internal/gateway/errors.go) 对照阅读。原项目用 `httputil.ReverseProxy` 协调改写请求、选择渠道与处理响应。本章把这段拆成一次显式的 `Client.Do`，只接一个本地上游，仅检查成功正文是有效 JSON。完整 Chat 终态识别、供应商错误与限流细节会随协议和稳定性章节补齐。两项字节上限取自原项目的 [配置示例](../config.example.yaml)。

## 写完怎么验证

**先验证代码能独立构建。** 在练习根目录执行。预期两个 `cmd` 包显示无测试文件，`internal/gateway` 显示 `ok`。自动化测试会自己启动和关闭上游，不占用 8080 或 18081。

```sh
go build ./...
go test -count=1 ./...
```

**再亲手发一条消息。** 终端 A 启动模拟供应商：

```sh
go run ./cmd/mockupstream
```

终端 B 启动网关：

```sh
go run ./cmd/gateway
```

终端 C 设置地址，检查存活，再发一条消息。下面的命令都在同一终端内执行。

```sh
origin=http://127.0.0.1:8080
chat="$origin/v1/chat/completions"
body='{"model":"general-chat","messages":[{"role":"user","content":"第一条网关请求"}]}'
curl -sS -i "$origin/healthz"
curl -sS -i "$chat" -H 'Content-Type: application/json' --data-binary "$body"
```

两个状态都应为 200。第一个正文是 `{"status":"ok"}`。第二个响应的 `choices[0].message.content` 是 `收到：第一条网关请求`，终端 A 会多一行 `POST /v1/chat/completions messages=1`。把正文中的那句话换掉再调用一次，回显应同步改变。

**分清三种失败。** 先保持两个进程都运行，在终端 C 执行：

```sh
curl -sS -i "$chat"
curl -sS -i "$chat" -H 'Content-Type: application/json' \
  --data-binary '{"model":"busy","messages":[{"role":"user","content":"hi"}]}'
```

| 操作 | 客户端看到什么 | 上游发生了什么 |
| --- | --- | --- |
| 用 GET 调对话端点 | 405，带 `Allow: POST`，错误码为 `method_not_allowed` | 网关在路由处拒绝，终端 A 没有新增请求。 |
| 用 POST 请求 `busy` | 429，错误码为 `upstream_rate_limit` | 上游确实收到请求并返回 429。客户端正文中看不到 `mock provider detail`。 |
| 在终端 A 按 Ctrl-C，再执行下面两条命令 | Chat 返回 502 和 `upstream_unavailable`，存活检查仍返回 200 | 第一个请求无法连到上游。第二个请求只经过网关。 |

```sh
curl -sS -i "$chat" -H 'Content-Type: application/json' --data-binary "$body"
curl -sS -i "$origin/healthz"
```

如果 curl 自己报 `Failed to connect`，先看终端 B 是否成功监听 8080。能收到网关的 502 时，再看终端 A 是否监听 18081。若启动输出 `address already in use`，检查占用相应端口的进程；更换上游端口时，要同时改模拟服务的监听地址和网关的出站 URL。验证完毕后在终端 B 按 Ctrl-C。

**本章实测记录。** 在空临时目录从本文提取全部 8 个文件，用 Go 1.26.5 执行 `go build ./...` 和 `go test -count=1 ./...`，均通过。另用 Go 1.27.4 启动两个进程，curl 实测中文回显 200、错误方法 405、模拟限流 429。关闭模拟服务后，对话返回 502，存活检查仍为 200。所有调用都在本机回环地址完成。

## 本步完成检查清单

- [ ] 从空练习目录写完 8 个文件，`go build ./...` 和 `go test -count=1 ./...` 通过。
- [ ] 向 8080 发送自己的句子，在 18081 看到正确的方法与路径，在客户端收到相同句子的回显。
- [ ] 测试确认请求正文逐字节抵达上游，同时客户端的凭证和上游的 Cookie 都留在各自一侧。
- [ ] 亲手观察到方法错误的 405、供应商限流的 429，以及关闭上游后的 502，并能说明 `/healthz` 为什么仍为 200。

下一步：[配置管理与应用鉴权](02-配置管理与应用鉴权.md)。届时从固定地址和匿名调用出发，把上游配置与调用方身份接入这条已跑通的请求链路。

## 七步学习路线

1. [工程骨架与 HTTP 反向代理](01-工程骨架与HTTP反向代理.md)（本章）
2. [配置管理与应用鉴权](02-配置管理与应用鉴权.md)
3. [多渠道管理与模型路由](03-多渠道管理与模型路由.md)
4. [多协议适配与 SSE 流式转发](04-多协议适配与SSE流式转发.md)
5. [限流与熔断及故障处理](05-限流与熔断及故障处理.md)
6. [Token 计量与成本持久化](06-Token计量与成本持久化.md)
7. [网关可观测性与生产部署](07-网关可观测性与生产部署.md)
