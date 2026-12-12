# 第 4 步｜多协议适配与 SSE 流式转发

先给第 03 章的 `general-chat` 加一个 `"stream":true`。**模型还没说完，客户端能不能先看到第一句？** 把这件事做成，再研究网关如何知道它说完了。

跟写从[本章准备](#prepare)开始。同一章的命令共用一个终端，验证前先做完该节的准备和改动。

| 动手顺序 | 这次要看到什么 | 实验 |
| --- | --- | --- |
| [04.1　让 Chat 边读边回](#s41) | 同一个请求从 400 变成三条 data 事件 | [验证](#check41) |
| [04.2　区分收到字节和生成完成](#s42) | 同样是 HTTP 200，一条完成，另一条中断 | [验证](#check42) |
| [04.3　给 Responses 找到自己的路由](#s43) | 读到 hel、lo 和 response.completed | [验证](#check43) |
| [04.4　接入 Messages，分清两把 Key](#s44) | 客户端用应用 Key，C 收到自己的凭证和版本 | [验证](#check44) |
| [04.5　走完一次客户端工具调用](#s45) | 第一轮给出工具，第二轮带着同一个调用 ID 回来 | [验证](#check45) |

<a id="prepare"></a>

从第 03 章验收通过的 **`go-gateway-practice/`** 继续。本章到第 07 章始终在这个目录动手，别覆盖参考仓库 `go_gateway/`。Go 1.26+ 和 YAML 依赖沿用上章。先准备 Python 3、curl 和 OpenSSL，最后一节才用 uv 和 Python 3.13。

**读法**　按小节写。正文里的 Go 片段用来定位和手写，带编号的文件名跳到该小节可整份复制的版本，展开后点“回到动手处”继续。`.go` 短文件名都在 `internal/gateway/` 下。一次只完成一节的文件，跑完该节命令再往下。尤其别提前换成章末的 `proxy.go`。

[累计文件树](#tree) · [按文件找步骤](#plan) · [分节完整代码](#source) · [本章验收](#review) · [七步路线](#route)

## 先跑旧版本，找到卡住的位置

第 03 章有两处需要你亲自找到。第一处在 `request.go → readChat`，遇到 `true` 就返回 400。第二处在 `proxy.go → generate`，`io.Copy` 先把回复装进 `bytes.Buffer`，等检查完整个 JSON 后才调用 `w.Write`。即使放开第一处，第二处仍然不能及时显示内容。

```text
客户端 POST → requireScope → generate → readChat → selectTarget → s.client.Do
                               ↑                                    │
                               └──────── 读 resp.Body，写 w ←─────────┘
```

`r.Body` 装的是客户端发来的问题。网关先验证应用身份和调用权限，再读完问题，检查字段、模型名和这个应用能用的模型。`resp.Body` 装的是模型返回的答案，`w` 通往客户端。今天要边读边写的是**回程**，也就是从 `resp.Body` 读、往 `w` 写。

在同一个 zsh 或 bash 终端运行下面的准备命令。先确认第 03 章启动的进程已退出，8080、18081～18083 空闲。`lab_start` 构建当前网关，`lab_chat` 代你填地址和应用 Key，`lab_stop` 只停这次启动的网关。启动失败就看 `"$lab_dir/gateway.log"` 或 `"$lab_dir/mock.log"`，排除错误后再继续。

<details><summary>准备命令要先执行一次。展开后整段复制到当前终端，不用写进项目文件</summary>

```sh
export PRACTICE_ADMIN_KEY="$(openssl rand -hex 32)"
export PRACTICE_WRITER_KEY="$(openssl rand -hex 32)"
export PRACTICE_OBSERVER_KEY="$(openssl rand -hex 32)"
export PRACTICE_UPSTREAM_KEY="$(openssl rand -hex 32)"
export PRACTICE_UPSTREAM_B_KEY="$(openssl rand -hex 32)"
export PRACTICE_MESSAGES_KEY="$(openssl rand -hex 32)"
export GATEWAY_ORIGIN=http://127.0.0.1:8080
lab_dir="$(mktemp -d)"
lab_mock() {
  python3 -u examples/mock_native.py >"$lab_dir/mock.log" 2>&1 &
  mock_pid=$!
  for n in $(seq 1 60); do
    if grep -q 'mock listeners ready' "$lab_dir/mock.log"; then return 0; fi
    if ! kill -0 "$mock_pid" 2>/dev/null; then break; fi
    sleep 0.1
  done
  cat "$lab_dir/mock.log"
  return 1
}
lab_start() {
  go build -o "$lab_dir/gateway" ./cmd/gateway || return 1
  "$lab_dir/gateway" -config "${1:-config.example.yaml}" >"$lab_dir/gateway.log" 2>&1 &
  gateway_pid=$!
  for n in $(seq 1 60); do
    if ! kill -0 "$gateway_pid" 2>/dev/null; then break; fi
    if curl -fs "$GATEWAY_ORIGIN/healthz" >/dev/null; then return 0; fi
    sleep 0.1
  done
  cat "$lab_dir/gateway.log"
  return 1
}
lab_stop() {
  kill "$gateway_pid" || return 1
  wait "$gateway_pid" 2>/dev/null || true
  unset gateway_pid
}
lab_chat() {
  curl -sS -N -H "Authorization: Bearer $PRACTICE_WRITER_KEY" \
    -H 'Content-Type: application/json' "$GATEWAY_ORIGIN/v1/chat/completions" "$@"
}
hi='{"model":"general-chat","messages":[{"role":"user","content":"hi"}]}'
stream='{"model":"general-chat","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

</details>

```sh
lab_start
lab_chat -i -d "$stream"
lab_stop
```

预期 `400 unsupported_capability`。现在根本不需要启动模型。请求在 `readChat` 就结束了，甚至没有走到选渠道那一步。

<a id="s41"></a>

## 04.1　让 Chat 边读边回

先保留第 03 章的路由、鉴权和 JSON 返回路径。跑通一条文本流只需要传递一个布尔值，再给响应加一个分支。

### 让请求里的 true 走到回包处

<a id="w-1-1"></a>

**[1.01　修改 `request.go`](#f-1-1)**　给 `chatRequest` 增加 `stream bool`。找到 `readChat` 尾部的 `switch`，把原来的拒绝改成返回一个带标记的对象。

```go
switch string(fields["stream"]) {
case "", "false":
	return &chatRequest{alias: model, fields: fields}
case "true":
	return &chatRequest{alias: model, fields: fields, stream: true}
default:
	writeError(w, 400, "invalid_request", "stream must be a boolean")
}
return nil
```

当输入是 `"stream":true`，`fields["stream"]` 保留原始 JSON 字节，发往模型时还要用它。`input.stream` 则给 Go 的 `if` 使用。省略这个字段时 `bool` 的零值为 `false`。字符串 `"true"` 带有引号，仍会进入 `default`。

### 从客户端想看到的效果推导循环

<a id="w-1-2"></a>

**[1.02　新增 `stream.go`](#f-1-2)**　新建 `relaySSE`。给它一个能读的 `src` 和一个能写的 `w`，先不让它知道模型名、Key 或路由。

```go
func relaySSE(w http.ResponseWriter, src io.Reader) error {
	reader := bufio.NewReader(src)
	controller := http.NewResponseController(w)
	total := 0
	for {
		part, err := reader.ReadSlice('\n')
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return err
		}
		total += len(part)
		if total > maxStreamBytes {
			return errors.New("SSE transport limit reached")
		}
		if len(part) > 0 {
			if _, e := w.Write(part); e != nil {
				return e
			}
			if e := controller.Flush(); e != nil {
				return e
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
```

1. `ReadSlice('\n')` 读到换行就把这部分交给你。行太长时，会先给一段并返回 `bufio.ErrBufferFull`。此时这部分仍然有用。
2. `Write` 交给 HTTP 层，`Flush` 让 HTTP 层现在就把缓冲的数据往外送。客户端也可能自己攒数据，所以命令用了 `curl -N`。
3. `ReadSlice` 可能同时给出最后一段和 `io.EOF`，要处理完字节再退出。下一次读取可能复用底层缓冲区，所以先把本段写完。
4. 这里不保存整条流。`total` 只是累加字节数，超过 64 MiB 就停止。此时我们还不能识别“正常结束”和“中途断线”，下一节专门解决。

<a id="w-1-3"></a>

**[1.03　修改 `proxy.go`](#f-1-3)**　在 `s.client.Do(out)` 前，流式请求把 `Accept` 改成 `text/event-stream`。保留原来的 `defer resp.Body.Close()` 和解析 `mediaType` 的那一行。紧跟在 `mediaType` 后面插入下面的 `if input.stream` 分支，让普通 JSON 检查留在分支之后。

```go
mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
if input.stream {
	if mediaType != "text/event-stream" || resp.Header.Get("Content-Encoding") != "" {
		writeError(w, 502, "upstream_protocol", "expected uncompressed SSE")
		return
	}
	w.Header().Set("Content-Type", mediaType)
	w.WriteHeader(resp.StatusCode)
	if err := relaySSE(w, resp.Body); err != nil && r.Context().Err() == nil {
		panic(http.ErrAbortHandler)
	}
	return
}
```

为什么一开始先检查类型？此时还来得及回 502。调用 `WriteHeader` 之后，状态已经选定。如果传输失败，用 `http.ErrAbortHandler` 让 Go 的 HTTP 服务中止当前响应，避免在半条 SSE 后面又写入一段 JSON 错误。

### 给网关接上一个会停顿的本地模型

<a id="w-1-4"></a>

**[1.04　新增 `examples/mock_native.py`](#f-1-4)**　先在根目录执行 `mkdir -p examples`。这是配套的模拟供应商，直接保存完整文件即可。现在只读 `chat` 中的两次 `self.emit` 和中间的 `time.sleep(0.15)`。后面两个协议也由它提供。

<a id="check41"></a>

### 跑一次，把 JSON 和 SSE 放在一起看

```sh
lab_mock
lab_start
lab_chat -i -d "$hi"
lab_chat -i -d "$stream"
cat "$lab_dir/mock.log"
lab_stop
```

第一条返回一个普通 JSON。第二条看三个位置，先出现 `delta.content="hello"`，短暂停顿，再看到 `finish_reason="stop"` 和 `data: [DONE]`。Mock 两行日志都应是 `18081 /v1/chat/completions mock-a-general`，末尾分别是 `JSON` 和 `SSE`。**两次都去了 A。第二次的区别在回程，网关每读到一段就写出并刷新。**

保留 Mock 进程。本节和下一节沿用第 03 章的 15 秒客户端超时，先在本地 Chat 上练习。04.3 再由路由声明谁允许流式调用。原有测试里还有“拒绝流式”的旧预期，04.5 接回整套测试。肉眼看停顿只能辅助判断，届时还会用能让上游停住的测试确认首帧送达。

**合上代码想一想**　如果把 `Flush` 移到循环外，小回复可能在什么时候才出现？如果 HTTP 缓冲一直没填满，客户端可能要等到整条流结束。

<a id="s42"></a>

## 04.2　区分收到字节和生成完成

让 Mock 连续输出一会儿，然后直接关闭连接。先在 04.1 的代码上运行，`cancel-stream` 是本地 Mock 识别的特殊输入，它连续输出 100 次，不发送 `[DONE]`。

```sh
long_stream='{"model":"general-chat","messages":[{"role":"user","content":"cancel-stream"}],"stream":true}'
lab_start
lab_chat -o "$lab_dir/before.sse" -w 'HTTP %{http_code}\n' -d "$long_stream"
tail -c 90 "$lab_dir/before.sse"
lab_stop
```

网关会把上游这次正常关闭连接当作读完了。可它的最后一段里没有 Chat 结束信号。**连接结束只能回答还有没有字节，生成结果要读事件才能确定。**

### 先用纸笔走一次

下面缩短了事件的 JSON，保留这次要看的字段。`\n` 表示一个换行字节。每读到一段，仍然把原字节发给客户端，同时留一份用于判断结束。

| 读到的 `part` | 网关留在 `frame` 里的内容 | 观察器的变化 |
| --- | --- | --- |
| `data: {"choices":[{"finish_reason":"stop"}]}\n` | 一行数据 | 还没看到空行，暂不解析 |
| `\n` | 一条完整事件，交出去后清空 | `finishReason="stop"`，`outcome=""` |
| `data: [DONE]\n` | 下一条事件的第一行 | 继续等空行 |
| `\n` | 交出 `[DONE]`，清空 | `outcome="completed"`，转发完这段就退出 |

注意第二行，模型给出了停止原因，但流还可以有别的事件。第 06 章的 Chat 用量正好可能在这时出现。

<a id="w-2-1"></a>

**[2.01　新增 `observation.go`](#f-2-1)**　先写只识别 Chat 文本的 `observation`。每条流新建一份。`Event` 收到普通事件时只记住停止原因，收到 `[DONE]` 后才决定最后的 `outcome`。

```go
if bytes.Equal(data, []byte("[DONE]")) {
	switch {
	case o.skipped:
		o.UncertainEnd()
	case o.finishReason == "stop":
		o.outcome = "completed"
	case o.finishReason == "length" || o.finishReason == "content_filter":
		o.outcome = "incomplete"
	case o.finishReason == "":
		return errors.New("missing Chat finish_reason")
	default:
		o.UncertainEnd()
	}
	return nil
}
```

`stop` 是完成，`length` 是输出受限。观察时主动跳过了大事件，证据不足就记 `unknown`。能看完整条流却只有 `[DONE]`、没有停止原因，则返回错误。

<a id="w-2-2"></a>

**[2.02　修改 `stream.go`](#f-2-2)**　保留原来的读、写、刷新，把 `relaySSE` 升级为接收 `streamObserver` 的版本。在写 `part` 前多维护一个 `frame`，遇到空行时再调用 `obs.Event`。

```go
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
```

`append(frame, part...)` 把字节复制进自己的切片，下次读取不会改掉已有事件。`continued` 用来识别上一次只读到半行的情况。如果下一段恰好只有换行，它可能只是在结束那条长行。

`eventData` 把同一事件里的多条 `data:` 用换行连起来，兼容 LF 和 CRLF。这个结果只交给观察器。发给客户端的依然是原来的 `part`，包括注释、换行和字段顺序。

| 限制 | 到达上限后再多一个字节会怎样 |
| --- | --- |
| 观察单个事件 1 MiB | 丢掉该事件的观察副本，继续转发，标记观察不完整 |
| 传输单个事件 16 MiB | 中断，避免上游无限发送没有空行的一条事件 |
| 整条流 64 MiB | 中断，限制这一条请求的总传输量 |

<a id="w-2-3"></a>

**[2.03　修改 `proxy.go`](#f-2-3)**　在流式分支新建 `obs := &observation{}`，传给 `relaySSE`。处理返回值时，先看入站请求是否已经取消，再区分上游中断和正常终态。

```go
obs := &observation{}
err := relaySSE(w, resp.Body, obs, maxEventBytes, maxStreamBytes, maxObserveBytes)
if err != nil {
	if r.Context().Err() != nil {
		log.Print("outcome=cancelled")
		return
	}
	log.Print("outcome=interrupted")
	panic(http.ErrAbortHandler)
}
log.Printf("outcome=%s", obs.Outcome())
return
```

这里有两个方向。客户端离开时，`r.Context()` 的取消沿出站请求传给上游。上游先消失时，客户端仍在等待，网关要让客户端看见截断。两种情况下，退出 `generate` 都会执行 `defer resp.Body.Close()`。

<a id="check42"></a>

### 跑一次，对比两份 200

```sh
lab_start
lab_chat -d "$stream"
lab_chat -o "$lab_dir/after.sse" -w 'HTTP %{http_code}\n' -d "$long_stream"
cat "$lab_dir/gateway.log"
lab_stop
```

正常请求的日志里会出现 `outcome=completed`。第二条约两秒后在网关日志里出现 `outcome=interrupted`，curl 会报告传输未完整结束，已收到的状态仍为 200。这次 curl 的非零退出是实验现象。若两条都正常结束，检查 `relaySSE` 最后是否还在遇到任意 EOF 就 `return nil`。

<a id="s43"></a>

## 04.3　给 Responses 找到自己的路由

前两节把 `hi` 放在 `messages[0].content`，还认准了 `[DONE]`。这次让同一个 writer 发下面这份正文，试着在 04.2 的代码里找三处行不通的地方。

```json
{"model":"general-response","input":"hi","stream":true}
```

旧 Handler 不认识 `/v1/responses`，`readChat` 要求有 `messages`，旧观察器也等不到 `[DONE]`。但谁在调用、怎么选可用渠道、怎么刷出原字节，这三件事没有变。先顺着具体值把要改的部分圈出来。

```text
启动一次    YAML → compileRoutes → routes[{"responses", "general-response"}]
每次请求    POST /v1/responses → requireScope → generate
           → readRequest → validateInput → selectTarget
           → POST http://127.0.0.1:18081/v1/responses
           → relaySSE → observation.Event → responseEnd
```

这一节把协议共用的代码接好。完整文件里也有下一节的 `messagesProtocol` 分支，当前 YAML 和 Handler 只开放 Chat 与 Responses。第一遍沿上面的值读，工具历史校验等到 04.5 再追。

### 先让启动时的路由表多一项

<a id="w-3-1"></a>

**[3.01　修改 `config.example.yaml`](#f-3-1)**　给 writer 增加 `general-response`。A、B 同时支持 Chat 和 Responses。找出新路由中的两个 `upstream_model`，第一个应是 `mock-a-response`。

<a id="w-3-2"></a>

**[3.02　修改 `routing.go`](#f-3-2)**　从 `routeKey` 入手，把旧的候选切片包装成 `modelRoute`。一条路由除了有序的 `targets`，还要说明是否允许流和工具。看 `compileRoutes` 把 `ch.BaseURL + suffix[r.Protocol]` 存进哪个字段。

```go
type modelRoute struct {
	targets       []target
	stream, tools bool
}
type routeIndex map[routeKey]modelRoute
```

例如这次对 A 算出的 `target.url` 就是 `http://127.0.0.1:18081/v1/responses`。`target.model` 是 `mock-a-response`，`routeKey` 里的公开别名仍是 `general-response`。

用同一套条件检查整条路由和每个候选。比如路由承诺支持流式，切换到 B 以后也得能流式。反过来，B 自己会流式也不代表 `code-chat` 对调用方开放了它。稍后用这个别名做反例。

### 再把这一条请求变成可以转发的对象

<a id="w-3-3"></a>

**[3.03　修改 `request.go`](#f-3-3)**　把 `readChat` 换成 Server 的 `readRequest` 方法，让它能查 `s.routes`。保留 4 MiB 限制和公开别名权限检查。授权之后，路径提供协议，正文提供别名。

```go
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
```

此时 `route` 就是启动时建好的那一项。`generationRequest` 把它和 `fields`、`stream` 一起交还 `generate`，后者无需再次解析正文。`uniqueJSON` 对嵌套结构也检查重复键、限制深度，但不会把工具参数里的 `model` 当作第二个路由指令。

<a id="w-3-4"></a>

**[3.04　新增 `protocol.go`](#f-3-4)**　沿 `validateInput → validateHistory` 读。前者确认哪些字段可以出现，后者根据协议选 `messages` 或 `input`，再检查各条历史。当前例子的 `input` 是字符串，找到它直接返回成功的位置。

```go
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
```

练习要求客户端带齐历史。`f` 和调用方的 `fields` 指向同一份 map，所以赋值后，稍后 `json.Marshal(input.fields)` 会把 `store:false` 一起发出去。指定 `store:true`、`background:true`、非空远程会话引用或 `item_reference` 会被拒绝。

回到 `generate`，停在 `body, err := json.Marshal(input.fields)` 前。只看这次请求的四个值，试着自己填第三列。

| 字段 | writer 发来 | 发给 A | 在哪儿改变 |
| --- | --- | --- | --- |
| `model` | `general-response` | `mock-a-response` | `generate` 选中 A 后改写顶层字段 |
| `input` | `"hi"` | `"hi"` | `validateHistory` 确认是文本后返回 |
| `stream` | `true` | `true` | 同时赋给 `input.stream` 供网关决定怎样回包 |
| `store` | 省略 | `false` | `validateInput` 在原 map 中补上 |

### 回来时，两种协议的结束信号不同

<a id="w-3-5"></a>

**[3.05　修改 `observation.go`](#f-3-5)**　把 04.2 的 Chat 文本判断扩展到 `JSON` 和 `Event` 两个入口。先在 `Event` 找到 `case responsesProtocol`，再跟到 `responseEnd`。只有结束事件名和内层状态一致，才采用它报告的状态。

| 原始消息 | 观察器做什么 |
| --- | --- |
| `response.output_text.delta`，内容为 `hel` | 继续读，客户端先得到这段 |
| `response.output_text.delta`，内容为 `lo` | 继续读，网关无需拼出 hello |
| `response.completed`，内层 `status="completed"` | 确认完成，转发完这一帧退出 |
| `response.completed`，内层却是 `incomplete` | 两个信号冲突，返回错误 |

普通 JSON 先检查完整响应再写出。对 Chat，单个 choice 的结束原因要和消息内容匹配。对 Responses，直接把完整对象交给 `responseEnd`。`incomplete` 可以是供应商完整报告的结果，不等于连接断了。

<a id="w-3-6"></a>

**[3.06　修改 `proxy.go`](#f-3-6)**　用 `input := s.readRequest(w, r)` 和 `s.selectTarget(input)` 替换原来的两次调用。沿用 `relaySSE`，只在构造观察器时传入协议。出站总时限按 JSON 15 秒、流 3 分钟选择。

<a id="w-3-7"></a>

**[3.07　修改 `server.go`](#f-3-7)**　放开 `/v1/responses`，让两条 POST 路径走同一份 `generate`。移除旧 `http.Client.Timeout`，否则较短的 15 秒仍会提前截断流。`listModels` 同时列出当前调用者可见的两类别名。

<a id="check43"></a>

### 跑一次，让同一个字段走两种分支

```sh
lab_start
responses() {
  curl -sS -N -i "$GATEWAY_ORIGIN/v1/responses" \
    -H "Authorization: Bearer $PRACTICE_WRITER_KEY" \
    -H 'Content-Type: application/json' -d "$1"
}
responses '{"model":"general-response","input":"hi","stream":true}'
responses '{"model":"general-response","input":"hi","store":true}'
lab_chat -i -d '{"model":"code-chat","messages":[{"role":"user","content":"hi"}],"stream":true}'
tail -n 3 "$lab_dir/mock.log"
lab_stop
```

前一条 Responses 请求省略了 `store`。Mock 会检查收到的值恰好是 `false`，成功则能看到两个增量和结束事件。后两条都应是 400，Mock 只新增一行 `18081 /v1/responses mock-a-response SSE`。如果把 `general-response` 交给 Chat 入口，writer 有权用这个别名，但找不到对应的二元键，会得到 `protocol_mismatch`。

<a id="s44"></a>

## 04.4　接入 Messages，分清两把 Key

假设要给 `/v1/messages` 增加一个入口。只在 Handler 的 `switch` 里多写一项够吗？先从请求两端各看一眼。

| 位置 | 路径和字段 | 身份 |
| --- | --- | --- |
| 客户端 → 网关 | `/v1/messages`，`model=claude-text` | `x-api-key` 是 writer 的应用 Key |
| 网关 → C | `http://127.0.0.1:18083/v1/messages`，`model=mock-c-message` | `x-api-key` 来自 C 的 `PRACTICE_MESSAGES_KEY` |

<a id="w-4-1"></a>

**[4.01　修改 `config.example.yaml`](#f-4-1)**　增加 C、`claude-text` 路由和 writer 权限。C 的地址不带 `/v1`，因为 `suffix[messagesProtocol]` 已含 `/v1/messages`。C 提供默认版本 `2023-06-01`。

<a id="w-4-2"></a>

**[4.02　修改 `auth.go`](#f-4-2)**　在 `requireScope` 里，只为 Messages 入站请求增加 `X-Api-Key` 读取。两个凭证头同时出现时必须一致，重复头也会被拒绝。之后仍查应用身份、有效期和 scope。

<a id="w-4-3"></a>

**[4.03　修改 `errors.go`](#f-4-3)**　增加 `messagesWriter`，让 `writeError` 返回 Messages 认识的结构。它的 `Unwrap()` 返回底层 Writer，`http.ResponseController` 才能继续找到能 Flush 的对象。

<a id="w-4-4"></a>

**[4.04　修改 `server.go`](#f-4-4)**　在鉴权之前包装 Messages 的 Writer，再把路径加入 POST 分支。这样即使提前返回 401，协议错误格式也正确。

回到刚才写好的 [request.go](#f-3-3)、[protocol.go](#f-3-4) 和 [proxy.go](#f-3-6)。这次走 `validateMessages`，正文要有正整数 `max_tokens` 和消息列表。先检查版本与 beta，再在真正选中的渠道上决定出站版本。

```go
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
```

省略版本时，如果某个候选也没有默认版本，`selectTarget` 会跳过它。请求显式传入本练习支持的版本时，这个候选就能参与。选路和设置 Header 用的是同一个 `chosen`。

<a id="check44"></a>

### 跑一次，省略一次版本，再故意传错一次

```sh
lab_start
messages='{"model":"claude-text","max_tokens":32,"messages":[{"role":"user","content":"hi"}],"stream":true}'
curl -sSN -i "$GATEWAY_ORIGIN/v1/messages" -H "x-api-key: $PRACTICE_WRITER_KEY" \
  -H 'Content-Type: application/json' -d "$messages"
curl -sS -i "$GATEWAY_ORIGIN/v1/messages" -H "x-api-key: $PRACTICE_WRITER_KEY" \
  -H 'anthropic-version: unsupported' -H 'Content-Type: application/json' -d "$messages"
curl -fsS "$GATEWAY_ORIGIN/v1/models" -H "Authorization: Bearer $PRACTICE_WRITER_KEY"
tail -n 2 "$lab_dir/mock.log"
lab_stop
```

1. 第一条应到达 18083。按 `message_start → content_block_start → 两次 delta → content_block_stop → message_delta → message_stop` 数一次。观察器在 `message_delta` 记住 `end_turn`，直到 `message_stop` 才确认完成。
2. 第二条在网关内得到 400 和顶层 `"type":"error"`。如果看到 401，先查应用 Key。如果看到 `503 upstream_auth`，去看 C 期望的出站凭证和版本。
3. `GET /v1/models` 仍只列 OpenAI 协议的别名。writer 能调 `claude-text`，这份目录里却没有它。去 `listModels` 看它检查了哪两个键。

<a id="s45"></a>

## 04.5　走完一次客户端工具调用

把模型想成只会提出请求的参与者。它说要调用 `get_label`，网关把这句话传给客户端。真正执行函数的是 Python 客户端。

```text
第一条 POST   客户端 → 网关 → Mock
                      ← id=chat-call，参数先收到 { 再收到 }
本地执行      客户端校验名字和参数，get_label({}) 得到 "example"
第二条 POST   客户端 → 网关 → Mock，带上原回答以及 tool_call_id=chat-call 的结果
                      ← hello
```

<a id="w-5-1"></a>

**[5.01　新增 `examples/tools_demo.py`](#f-5-1)**　从 `chat(stream)` 开始。先找到 `history`，再看第一次请求结束后连续两次 `append`。`request` 中的 `messages` 指向这份列表，第二次调用自然带上之前追加的内容。

回看 [观察器](#f-3-5) 的 `observeTools → appendTool → streamToolsComplete`。第一个片段到来时，`toolFragments[0]` 记住名字、ID 和不完整的 `{`。第二个片段补成 `{}`。网关按序号检查片段，客户端等完整调用后才验证并执行。工具片段在整条流上有独立的 1 MiB 观察预算，超出时不再判定该工具调用完整。

| 协议 | 客户端怎样准备第二条请求 | 本例对照 |
| --- | --- | --- |
| Chat | 先放回 assistant 消息，再追加 role 为 tool 的结果 | `tool_call_id=chat-call` |
| Responses | 保留第一轮全部 output 项，追加 `function_call_output` | `id=item-id` 保留，关联用 `call_id=rsp-call` |
| Messages | 放回 assistant 的内容块，在下一条 user 消息内交还两个 `tool_result` | `t0 → example`，`t1 → blue` |

### 怎么证明客户端真的提前收到第一帧

<a id="w-5-2"></a>

**[5.02　修改 `auth_test.go`](#f-5-2)**　让测试上游带齐三份不同凭证，成功的 Chat 响应要有合法的结束原因。

<a id="w-5-3"></a>

**[5.03　修改 `proxy_test.go`](#f-5-3)**　把拒绝流式的场景放到明确禁用它的 `code-chat` 上，保留方法、Header、大小和上游错误检查。

<a id="w-5-4"></a>

**[5.04　修改 `routing_test.go`](#f-5-4)**　核对目录、模型改写以及候选接收的调用次数。

<a id="w-5-5"></a>

**[5.05　新增 `stream_test.go`](#f-5-5)**　重点读 `TestLiveStream` 的 `release`。上游只发第一帧，然后等客户端读到它再继续。若网关把所有字节攒到最后，两边会互等，测试就会超时。

<a id="check45"></a>

### 跑一次，分开验证首帧、取消和工具回合

```sh
go build ./...
go vet ./...
go test -count=1 ./...
go test -v -count=1 ./internal/gateway -run '^Test(LiveStream|SSEBoundaries|ChatToolFragments)$'
```

`TestLiveStream` 有三个协议，每个协议分别跑 `finish`、`cancel`、`truncate`。`cancel` 等上游看到客户端离开，`truncate` 等客户端读到异常结束。`TestSSEBoundaries` 用较小的限制验证长行、多行 data 和超限路径。

SDK 的版本固定在脚本开头，首次运行需要 uv 能取得相应依赖。继续使用本章已启动的 Python Mock。

```sh
lab_start
uv run --python 3.13 --script examples/tools_demo.py
sleep 0.3
tail -n 4 "$lab_dir/mock.log"
lab_stop
kill "$mock_pid"
wait "$mock_pid" 2>/dev/null || true
```

看到六行 `tool round trip OK`，表示三个协议分别以 JSON 和 SSE 开始、再以 JSON 完成。最后一条 `client closed stream after first delta` 是单独的取消实验。Mock 随后写入时会观察到连接关闭，日志里可查 `cancelled at mock`。

<a id="review"></a>

## 合上代码，自己走一次

- [ ] 按 04.2 的例子，刚读完 `finish_reason="stop"` 事件末尾的空行，还没看到 `[DONE]`，你能说出 `part`、`frame`、`finishReason` 各保存了什么吗？
- [ ] 哪段代码保证先把第一帧发出去？哪个实验能证明客户端在上游结束前就读到了它？
- [ ] 工具参数分成两帧会产生几次 HTTP 请求？先把“第一轮的两个片段”和“带结果的第二轮请求”分开数。
- [ ] 客户端先关闭、上游意外关闭、模型报告 `length`，为什么三次都可能先看到 200？

<details><summary>先自己答，再展开核对</summary>

1. 这一轮 `part` 里是分隔事件的空行 `\n`。`Event` 已经读过事件，`frame` 的长度归零，`finishReason="stop"` 留在观察器里。`outcome` 还是空的，下一帧还可能带用量。
2. `relaySSE` 在循环内执行 `Write → Flush`。`TestLiveStream` 让上游等到客户端读完第一帧才继续，因此能排除整条流结束后才一次性送达的情况。
3. 两个参数片段都属于第一次 POST 的响应。客户端把它们合成 `{}`，执行工具，再带着结果发送第二次 POST。合计两次请求。
4. 网关在读流之前就写出了 200。之后客户端取消、上游缺少结束事件、模型报告 `length` 并发来 `[DONE]`，分别对应 `cancelled`、`interrupted`、`incomplete`。

</details>

**对照仓库源码**　参考版本 `2e7d5ae`。练习里 `generate` 自己调用客户端并写回字节。仓库的 [generate](../internal/gateway/proxy.go#L141) 把复制交给 `httputil.ReverseProxy`，[prepareResponse](../internal/gateway/response.go#L17) 给响应体装上读取逻辑。找练习 `relaySSE` 的对应职责时，沿着 [nativeStream.Read](../internal/gateway/stream.go#L123) 看它怎样把事件送给 [observer.event](../internal/gateway/usage.go#L281)。更多字段与能力见[协议兼容矩阵](../docs/compatibility.md)。

**本章实测**　在第 03 章的练习工程上按顺序完成以上五节。旧请求返回 400，接通后看到首帧。故意省略 `[DONE]` 时，04.2 的网关记录 `interrupted`，curl 收到 200 后以 18 退出。三个协议各自的完成、取消和截断用例都通过了。用 Python 3.13 和本地 Mock 跑通六组 SDK 工具回合，客户端取消后也看到了 `cancelled at mock`。构建、`go vet` 和 Go 竞态测试通过。没有调用真实供应商。

下一步进入 [05　限流与熔断及故障处理](05-限流与熔断及故障处理.md)。让第一条流保持打开，然后再发一条请求。

<a id="route"></a>

## 七步学习路线

1. [工程骨架与 HTTP 反向代理](01-工程骨架与HTTP反向代理.md)
2. [配置管理与应用鉴权](02-配置管理与应用鉴权.md)
3. [多渠道管理与模型路由](03-多渠道管理与模型路由.md)
4. [多协议适配与 SSE 流式转发](04-多协议适配与SSE流式转发.md)（本章）
5. [限流与熔断及故障处理](05-限流与熔断及故障处理.md)
6. [Token 计量与成本持久化](06-Token计量与成本持久化.md)
7. [网关可观测性与生产部署](07-网关可观测性与生产部署.md)

<a id="tree"></a>

## 本步完成后的项目文件树

路径旁的编号按实际动手顺序排列。这里只列练习项目的文件，临时日志和自动生成的依赖目录不列入。

```text
go-gateway-practice/
├── config.example.yaml                 # 修改 · 3.01、4.01
├── go.mod                              # 沿用
├── go.sum                              # 沿用
├── cmd/gateway/
│   └── main.go                         # 沿用
├── cmd/mockupstream/
│   └── main.go                         # 沿用
├── examples/
│   ├── mock_native.py                  # 新增 · 1.04
│   └── tools_demo.py                   # 新增 · 5.01
└── internal/gateway/
    ├── auth.go                         # 修改 · 4.02
    ├── auth_test.go                    # 修改 · 5.02
    ├── config.go                       # 沿用
    ├── errors.go                       # 修改 · 4.03
    ├── observation.go                  # 新增 · 2.01，修改 · 3.05
    ├── protocol.go                     # 新增 · 3.04
    ├── proxy.go                        # 修改 · 1.03、2.03、3.06
    ├── proxy_test.go                   # 修改 · 5.03
    ├── request.go                      # 修改 · 1.01、3.03
    ├── routing.go                      # 修改 · 3.02
    ├── routing_test.go                 # 修改 · 5.04
    ├── server.go                       # 修改 · 3.07、4.04
    ├── stream.go                       # 新增 · 1.02，修改 · 2.02
    └── stream_test.go                  # 新增 · 5.05
```

<a id="plan"></a>

## 今天写哪些文件

按行从上往下，每行从左到右。链接回到正文的修改位置，正文中带编号的文件名再跳到该节的完整代码。

| 小节 | 按动手顺序找文件 |
| --- | --- |
| [04.1　让 Chat 边读边回](#s41) | [request.go](#w-1-1)、[stream.go](#w-1-2)、[proxy.go](#w-1-3)、[examples/mock_native.py](#w-1-4) |
| [04.2　区分收到字节和生成完成](#s42) | [observation.go](#w-2-1)、[stream.go](#w-2-2)、[proxy.go](#w-2-3) |
| [04.3　给 Responses 找到自己的路由](#s43) | [config.example.yaml](#w-3-1)、[routing.go](#w-3-2)、[request.go](#w-3-3)、[protocol.go](#w-3-4)、[observation.go](#w-3-5)、[proxy.go](#w-3-6)、[server.go](#w-3-7) |
| [04.4　接入 Messages，分清两把 Key](#s44) | [config.example.yaml](#w-4-1)、[auth.go](#w-4-2)、[errors.go](#w-4-3)、[server.go](#w-4-4) |
| [04.5　走完一次客户端工具调用](#s45) | [examples/tools_demo.py](#w-5-1)、[auth_test.go](#w-5-2)、[proxy_test.go](#w-5-3)、[routing_test.go](#w-5-4)、[stream_test.go](#w-5-5) |

<a id="source"></a>

## 分节完整代码

每个编号对应当时的完整文件。只写当前小节涉及的文件。重复出现的路径表示在上一版上继续改，展开后可以整份核对。

<a id="files41"></a>

### 04.1　让 Chat 边读边回

[回到本节](#s41)

<a id="f-1-1"></a>

#### 1.01　修改 `internal/gateway/request.go`

[回到动手处](#w-1-1) · [运行本节](#check41)

<details><summary>展开 04.1 的完整文件</summary>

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

type chatRequest struct {
	alias  string
	stream bool
	fields map[string]json.RawMessage
}

func readChat(w http.ResponseWriter, r *http.Request) *chatRequest {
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
	var messages []json.RawMessage
	if json.Unmarshal(fields["model"], &model) != nil || strings.TrimSpace(model) == "" ||
		json.Unmarshal(fields["messages"], &messages) != nil || len(messages) == 0 {
		writeError(w, 400, "invalid_request", "expected a model and a non-empty messages array")
		return nil
	}
	if !caller(r).models[model] {
		writeError(w, 403, "permission_denied", "model is outside key permissions")
		return nil
	}
	switch string(fields["stream"]) {
	case "", "false":
		return &chatRequest{alias: model, fields: fields}
	case "true":
		return &chatRequest{alias: model, fields: fields, stream: true}
	default:
		writeError(w, 400, "invalid_request", "stream must be a boolean")
	}
	return nil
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
```

[回到 1.01 动手处](#w-1-1) · [运行本节](#check41)

</details>

<a id="f-1-2"></a>

#### 1.02　新增 `internal/gateway/stream.go`

[回到动手处](#w-1-2) · [运行本节](#check41)

<details><summary>展开 04.1 的完整文件</summary>

```go
package gateway

import (
	"bufio"
	"errors"
	"io"
	"net/http"
)

const maxStreamBytes = 64 << 20

func relaySSE(w http.ResponseWriter, src io.Reader) error {
	reader := bufio.NewReader(src)
	controller := http.NewResponseController(w)
	total := 0
	for {
		part, err := reader.ReadSlice('\n')
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return err
		}
		total += len(part)
		if total > maxStreamBytes {
			return errors.New("SSE transport limit reached")
		}
		if len(part) > 0 {
			if _, e := w.Write(part); e != nil {
				return e
			}
			if e := controller.Flush(); e != nil {
				return e
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
```

[回到 1.02 动手处](#w-1-2) · [运行本节](#check41)

</details>

<a id="f-1-3"></a>

#### 1.03　修改 `internal/gateway/proxy.go`

[回到动手处](#w-1-3) · [运行本节](#check41)

<details><summary>展开 04.1 的完整文件</summary>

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
	input := readChat(w, r)
	if input == nil {
		return
	}
	chosen, ok := s.selectTarget(routeKey{chatProtocol, input.alias})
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
	out, err := http.NewRequestWithContext(r.Context(), http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return
	}
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Authorization", "Bearer "+s.channelKeys[chosen.channel])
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
	if input.stream {
		if mediaType != "text/event-stream" || resp.Header.Get("Content-Encoding") != "" {
			writeError(w, 502, "upstream_protocol", "expected uncompressed SSE")
			return
		}
		w.Header().Set("Content-Type", mediaType)
		w.WriteHeader(resp.StatusCode)
		if err := relaySSE(w, resp.Body); err != nil && r.Context().Err() == nil {
			panic(http.ErrAbortHandler)
		}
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

[回到 1.03 动手处](#w-1-3) · [运行本节](#check41)

</details>

<a id="f-1-4"></a>

#### 1.04　新增 `examples/mock_native.py`

[回到动手处](#w-1-4) · [运行本节](#check41)

<details><summary>展开 04.1 的完整文件</summary>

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

[回到 1.04 动手处](#w-1-4) · [运行本节](#check41)

</details>

<a id="files42"></a>

### 04.2　区分收到字节和生成完成

[回到本节](#s42)

<a id="f-2-1"></a>

#### 2.01　新增 `internal/gateway/observation.go`

[回到动手处](#w-2-1) · [运行本节](#check42)

<details><summary>展开 04.2 的完整文件</summary>

```go
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
)

// This checkpoint only interprets the text Chat used in this exercise.
type observation struct {
	finishReason, outcome string
	skipped               bool
}

func (o *observation) Outcome() string { return o.outcome }
func (o *observation) Skipped()        { o.skipped = true }
func (o *observation) UncertainEnd()   { o.outcome = "unknown" }

func (o *observation) Event(name string, data []byte) error {
	if bytes.Equal(data, []byte("[DONE]")) {
		switch {
		case o.skipped:
			o.UncertainEnd()
		case o.finishReason == "stop":
			o.outcome = "completed"
		case o.finishReason == "length" || o.finishReason == "content_filter":
			o.outcome = "incomplete"
		case o.finishReason == "":
			return errors.New("missing Chat finish_reason")
		default:
			o.UncertainEnd()
		}
		return nil
	}
	var chunk struct {
		Choices []struct {
			Finish string `json:"finish_reason"`
		}
	}
	if err := json.Unmarshal(data, &chunk); err != nil {
		return err
	}
	for _, c := range chunk.Choices {
		if c.Finish != "" {
			o.finishReason = c.Finish
		}
	}
	return nil
}
```

[回到 2.01 动手处](#w-2-1) · [运行本节](#check42)

</details>

<a id="f-2-2"></a>

#### 2.02　修改 `internal/gateway/stream.go`

[回到动手处](#w-2-2) · [运行本节](#check42)

<details><summary>展开 04.2 的完整文件</summary>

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

[回到 2.02 动手处](#w-2-2) · [运行本节](#check42)

</details>

<a id="f-2-3"></a>

#### 2.03　修改 `internal/gateway/proxy.go`

[回到动手处](#w-2-3) · [运行本节](#check42)

<details><summary>展开 04.2 的完整文件</summary>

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
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	input := readChat(w, r)
	if input == nil {
		return
	}
	chosen, ok := s.selectTarget(routeKey{chatProtocol, input.alias})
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
	out, err := http.NewRequestWithContext(r.Context(), http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return
	}
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Authorization", "Bearer "+s.channelKeys[chosen.channel])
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
	if input.stream {
		if mediaType != "text/event-stream" || resp.Header.Get("Content-Encoding") != "" {
			writeError(w, 502, "upstream_protocol", "expected uncompressed SSE")
			return
		}
		w.Header().Set("Content-Type", mediaType)
		w.WriteHeader(resp.StatusCode)
		obs := &observation{}
		err := relaySSE(w, resp.Body, obs, maxEventBytes, maxStreamBytes, maxObserveBytes)
		if err != nil {
			if r.Context().Err() != nil {
				log.Print("outcome=cancelled")
				return
			}
			log.Print("outcome=interrupted")
			panic(http.ErrAbortHandler)
		}
		log.Printf("outcome=%s", obs.Outcome())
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

[回到 2.03 动手处](#w-2-3) · [运行本节](#check42)

</details>

<a id="files43"></a>

### 04.3　给 Responses 找到自己的路由

[回到本节](#s43)

<a id="f-3-1"></a>

#### 3.01　修改 `config.example.yaml`

[回到动手处](#w-3-1) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

```yaml
server:
  listen: "127.0.0.1:8080"
admin:
  read_key_env: PRACTICE_ADMIN_KEY

applications:
  - id: writer
    allowed_models: [general-chat, code-chat, general-response]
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
```

[回到 3.01 动手处](#w-3-1) · [运行本节](#check43)

</details>

<a id="f-3-2"></a>

#### 3.02　修改 `internal/gateway/routing.go`

[回到动手处](#w-3-2) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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

[回到 3.02 动手处](#w-3-2) · [运行本节](#check43)

</details>

<a id="f-3-3"></a>

#### 3.03　修改 `internal/gateway/request.go`

[回到动手处](#w-3-3) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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

[回到 3.03 动手处](#w-3-3) · [运行本节](#check43)

</details>

<a id="f-3-4"></a>

#### 3.04　新增 `internal/gateway/protocol.go`

[回到动手处](#w-3-4) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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

[回到 3.04 动手处](#w-3-4) · [运行本节](#check43)

</details>

<a id="f-3-5"></a>

#### 3.05　修改 `internal/gateway/observation.go`

[回到动手处](#w-3-5) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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

[回到 3.05 动手处](#w-3-5) · [运行本节](#check43)

</details>

<a id="f-3-6"></a>

#### 3.06　修改 `internal/gateway/proxy.go`

[回到动手处](#w-3-6) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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

[回到 3.06 动手处](#w-3-6) · [运行本节](#check43)

</details>

<a id="f-3-7"></a>

#### 3.07　修改 `internal/gateway/server.go`

[回到动手处](#w-3-7) · [运行本节](#check43)

<details><summary>展开 04.3 的完整文件</summary>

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
		case chatPath, "/v1/responses":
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

[回到 3.07 动手处](#w-3-7) · [运行本节](#check43)

</details>

<a id="files44"></a>

### 04.4　接入 Messages，分清两把 Key

[回到本节](#s44)

<a id="f-4-1"></a>

#### 4.01　修改 `config.example.yaml`

[回到动手处](#w-4-1) · [运行本节](#check44)

<details><summary>展开 04.4 的完整文件</summary>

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

[回到 4.01 动手处](#w-4-1) · [运行本节](#check44)

</details>

<a id="f-4-2"></a>

#### 4.02　修改 `internal/gateway/auth.go`

[回到动手处](#w-4-2) · [运行本节](#check44)

<details><summary>展开 04.4 的完整文件</summary>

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

[回到 4.02 动手处](#w-4-2) · [运行本节](#check44)

</details>

<a id="f-4-3"></a>

#### 4.03　修改 `internal/gateway/errors.go`

[回到动手处](#w-4-3) · [运行本节](#check44)

<details><summary>展开 04.4 的完整文件</summary>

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

[回到 4.03 动手处](#w-4-3) · [运行本节](#check44)

</details>

<a id="f-4-4"></a>

#### 4.04　修改 `internal/gateway/server.go`

[回到动手处](#w-4-4) · [运行本节](#check44)

<details><summary>展开 04.4 的完整文件</summary>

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

[回到 4.04 动手处](#w-4-4) · [运行本节](#check44)

</details>

<a id="files45"></a>

### 04.5　走完一次客户端工具调用

[回到本节](#s45)

<a id="f-5-1"></a>

#### 5.01　新增 `examples/tools_demo.py`

[回到动手处](#w-5-1) · [运行本节](#check45)

<details><summary>展开 04.5 的完整文件</summary>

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

[回到 5.01 动手处](#w-5-1) · [运行本节](#check45)

</details>

<a id="f-5-2"></a>

#### 5.02　修改 `internal/gateway/auth_test.go`

[回到动手处](#w-5-2) · [运行本节](#check45)

<details><summary>展开 04.5 的完整文件</summary>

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

[回到 5.02 动手处](#w-5-2) · [运行本节](#check45)

</details>

<a id="f-5-3"></a>

#### 5.03　修改 `internal/gateway/proxy_test.go`

[回到动手处](#w-5-3) · [运行本节](#check45)

<details><summary>展开 04.5 的完整文件</summary>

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

[回到 5.03 动手处](#w-5-3) · [运行本节](#check45)

</details>

<a id="f-5-4"></a>

#### 5.04　修改 `internal/gateway/routing_test.go`

[回到动手处](#w-5-4) · [运行本节](#check45)

<details><summary>展开 04.5 的完整文件</summary>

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

[回到 5.04 动手处](#w-5-4) · [运行本节](#check45)

</details>

<a id="f-5-5"></a>

#### 5.05　新增 `internal/gateway/stream_test.go`

[回到动手处](#w-5-5) · [运行本节](#check45)

<details><summary>展开 04.5 的完整文件</summary>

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

[回到 5.05 动手处](#w-5-5) · [运行本节](#check45)

</details>
