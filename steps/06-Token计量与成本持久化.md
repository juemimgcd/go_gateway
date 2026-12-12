# 第 6 步｜Token 计量与成本持久化

回到第 05 章结尾那张计数表。writer 发了 **1 条** `general-chat`，网关尝试了 **2 个** 渠道，A 拒绝连接，B 给出答案。现在关掉网关，你还能查出 A 有没有收到请求、B 用了多少 Token、该按谁的单价算吗？

这次从 `attempts++` 这一行开始。先把数字变成有内容的记录，再让记录跟着请求走完。**等你在日志里看懂了这一笔，才需要建表。**

跟写从[本章准备](#prepare)开始。同一章的命令共用一个终端，验证前先做完该节的准备和改动。

| 动手顺序 | 这次要看到什么 | 实验 |
| --- | --- | --- |
| [06.1　把 attempts++ 换成两条记录](#s61) | 一个 X-Request-ID 对应 A 和 B 两行日志 | [验证](#check61) |
| [06.2　把 usage 填回正确的尝试](#s62) | 输入 100 已包含缓存 40，普通输入只剩 60 | [验证](#check62) |
| [06.3　按实际渠道估算费用](#s63) | 同样的 Token，A 成功与 B 接手的金额不同 | [验证](#check63) |
| [06.4　等两次尝试都结束，再开事务](#s64) | SQL 查到一个父 ID，下面有两条不同的尝试 | [验证](#check64) |
| [06.5　用另一个 HTTP 请求查回这一笔](#s65) | writer 查到两条，observer 查同一个 ID 得到 404 | [验证](#check65) |

<a id="prepare"></a>

在完成第 05 章的 `go-gateway-practice/` 继续。前 3 节只需要原来的 Go 1.26+、Python 3、curl 和 OpenSSL。06.4 再引入 `pgx/v5`、Docker 和 PostgreSQL 16.16。短文件名指 `internal/gateway/` 下的文件。正文代码用于定位，点编号核对本节完整版本。

[累计文件树](#tree) · [按文件找步骤](#plan) · [分节完整代码](#source) · [本章验收](#review) · [七步路线](#route)

## 准备同一条输入

本章每节重新启动网关。前几节重复同一场景，**每次发 POST 都会产生新的 ID**。到 06.4 真正落库后，06.5 将用上一节保存的 ID 查回同一笔。所有命令在同一个 zsh 或 bash 终端执行。

确保 8080、18081～18084 空闲。只在临时 YAML 里把 A 改到没有监听的 18084，B 仍是 18082。`lab_start` 自动构建网关，`lab_stop` 只停网关。要排查启动问题就看 `"$lab_dir/gateway.log"` 和 `"$lab_dir/mock.log"`。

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
lab_fallback() {
  sed 's/127.0.0.1:18081/127.0.0.1:18084/' config.example.yaml >"$lab_dir/a-off.yaml"
  lab_start "$lab_dir/a-off.yaml"
}
lab_mock
```

<a id="s61"></a>

## 06.1　把 attempts++ 换成两条记录

### 先画出 generate 和 tryTarget 各自拥有的数据

```text
generate       rec = {ID: r1, App: writer, Alias: general-chat, Attempts: []}
  tryTarget A    追加第 1 项 → local-a，not_sent，failed
  tryTarget B    追加第 2 项 → local-b，response_received，completed
generate 退出   一次看见两条，len(rec.Attempts) = 2
```

`r1` 是方便讲解的示意值。公开别名在请求到达时已确定，可以放在父记录。真实模型名跟着所选渠道变化，放在子记录。像 Java 里一个对象持有 `List<Attempt>`，Go 这里用 `[]Attempt`。

<a id="w-1-1"></a>

**[1.01　新增 `ledger.go`](#f-1-1)**　只定义 `Record` 和 `Attempt`。这一节还没有数据库接口。`Status` 用 `*int`，A 连响应头都没有，状态码就是 `nil`。

```go
type Attempt struct {
	Number                             int
	Channel, Model, Execution, Outcome string
	Status                             *int
}

type Record struct {
	ID, App, Key, Protocol, Alias string
	Started                       time.Time
	Attempts                      []Attempt
}
```

<a id="w-1-2"></a>

**[1.02　修改 `proxy.go`](#f-1-2)**　找到 `generate` 里 `begin` 成功之后的 `defer s.admission.end(app)`。改为新建父记录、写响应头、登记一个收尾函数，把之前的 `end` 移进这个函数。

```go
who := caller(r)
rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
w.Header().Set("X-Request-ID", rec.ID)
defer func() {
	s.admission.end(app)
	log.Printf("request_id=%s attempts=%d", rec.ID, len(rec.Attempts))
	for _, a := range rec.Attempts {
		log.Printf("request_id=%s attempt=%d channel=%s execution=%s outcome=%s", rec.ID, a.Number, a.Channel, a.Execution, a.Outcome)
	}
}()
```

第一遍读到 `defer` 时先跳过函数体。此时 `Attempts` 还是空的。把原来的计数器删掉，循环条件改用 `len(rec.Attempts) == s.maxAttempts`，调用 `tryTarget` 时最后多传一个 `&rec`。

<a id="w-1-3"></a>

**[1.03　修改 `attempt.go`](#f-1-3)**　为 `tryTarget` 加上参数 `record *Record`。找到 `s.transport.RoundTrip(out)`，就在它前面追加子记录。构建出站请求失败、没有凭证、渠道被熔断或满载时还没走到这里。

```go
record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
	Channel: chosen.channel, Model: chosen.model, Execution: "possibly_sent", Outcome: "failed"})
a := &record.Attempts[len(record.Attempts)-1]
obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
resp, err := s.transport.RoundTrip(out)
```

分三步读 `a := &record.Attempts[len(record.Attempts)-1]`。

1. A 追加完，长度是 1，最后一个下标就是 `1-1=0`。
2. `record.Attempts[0]` 是刚写进去的那个结构体。前面的 `&` 取得它的地址。现在修改 `a.Execution`，父记录的第一项也随之改变。若写成 `a := record.Attempts[0]`，修改的是结构体副本。
3. B 进来时，长度变成 2，它在本次 `tryTarget` 里重新取得下标 1 的地址。两个调用串行执行，没有同时修改同一份切片。

`record` 本身也要传指针。`append` 可能换底层数组，并且一定要更新切片长度。如果把父记录按值传进去，函数内的 `record.Attempts = append(...)` 更新不了外面的长度，连下一轮的次数判断也会错。

把 `obs` 从 `relayPayload` 内部移到 `tryTarget`，再传进去。这样返回以后，同一个观察器还在本次尝试手上。`Execution` 说的是请求有没有发送的证据，`Outcome` 说的是生成结局。

| 时刻 | `len(rec.Attempts)` | A 的状态 | B 的状态 |
| --- | ---: | --- | --- |
| `begin` 成功 | 0 | 尚未创建 | 尚未创建 |
| 准备向 A 发出 | 1 | `possibly_sent` | 尚未创建 |
| 未取得连接，A 返回错误 | 1 | `not_sent / failed` | 尚未创建 |
| B 收到响应头 | 2 | 不变 | `response_received`，状态码 200 |
| B 观察到完成 | 2 | 不变 | `response_received / completed` |

<a id="check61"></a>

### 跑一次，拿响应头去找日志

```sh
lab_fallback
lab_chat -i -d "$hi"
sleep 0.2
grep 'request_id=' "$lab_dir/gateway.log"
lab_stop
kill "$mock_pid"
wait "$mock_pid" 2>/dev/null || true
```

响应头 `X-Request-Id` 的值要和日志里的 `request_id` 一致。核对 `attempts=2`、`attempt=1 channel=local-a execution=not_sent`、`attempt=2 channel=local-b execution=response_received`。如果只有 B，检查 A 是否被禁用了。若连父记录都没有，查请求是否在 `begin` 之前就被拒绝。刚才停掉了 Mock，下一节要让它返回用量。

<a id="s62"></a>

## 06.2　把 usage 填回正确的尝试

### 找到供应商给数字的地方

不需要从提示词长度推算 Token，也不能把 `resp.Body` 读两遍。回到第 04 章，普通 JSON 已经交给 `obs.JSON`，SSE 已经按事件交给 `obs.Event`。这两个入口都可以在检查终态时顺带读用量。

<a id="w-2-1"></a>

**[2.01　修改 `examples/mock_native.py`](#f-2-1)**　在本地 Chat 回复里放入下面的固定用量。对 SSE，只在请求明确要求用量时，在 `[DONE]` 前加一个 `choices: []` 的事件。

```json
{"prompt_tokens":100,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":40}}
```

<a id="w-2-2"></a>

**[2.02　修改 `protocol.go`](#f-2-2)**　在 Chat 的允许字段中加入 `stream_options`，验证它只用于流式请求，且本练习只支持布尔类型的 `include_usage`。

<a id="w-2-3"></a>

**[2.03　新增 `meter.go`](#f-2-3)**　先写 `Tokens`，再写 `count` 和 `openAI`。这一步只负责统一计数口径。先看 `count` 的输出为什么是指针。

```go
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
```

| 上游给的值 | Go 里保存的结果 | 能否拿来计价 |
| --- | --- | --- |
| 没有这个字段或值为 `null` | `nil` | 依赖该字段的费用未知 |
| 明确报告 `0` | 指向 0 的指针 | 可以，确实使用了零个 |
| 负数或格式错误 | `nil` 且 `Invalid=true` | 保留异常状态 |

对上面的 Chat，`u.Input` 指向 100，`u.Read` 指向 40，`u.Uncached` 指向 60，`u.Output` 指向 10。不能把缓存再加到 100 里。

```go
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
```

<a id="w-2-4"></a>

**[2.04　修改 `observation.go`](#f-2-4)**　给每个观察器内嵌一个 `billing meter`。普通 JSON 在 `JSON` 或 `responseEnd` 中提取，流式按下表走。第 04 章用来识别结束的事件现在有了第二个用途。

| 协议 | 哪一次读到用量 | 怎么合并 |
| --- | --- | --- |
| Chat | `[DONE]` 前可能出现单独的 `usage` | `choices=[]` 也要读，缺失或 `null` 不覆盖已有值 |
| Responses | 结束事件里的 `response.usage` | `input_tokens` 同样已包含缓存读 |
| Messages | `message_start.message.usage` 和带停止原因的 `message_delta.usage` | 普通输入、缓存读和写分别相加，输出取最后的累计值 |

例如 Messages 报普通输入 4、缓存读 2、缓存写 3，总输入是 9。如果缓存写又拆成 5 分钟 2 个和 1 小时 1 个，计价按 2 和 1 算，不能再加一遍 3。首帧输出 1、终帧输出 3，最终输出是 3。中途取消可能只知道输入。

<a id="w-2-5"></a>

**[2.05　修改 `ledger.go`](#f-2-5)**　给每个 `Attempt` 加 `Tokens Tokens`。A 没有用量，B 有用量。如果放到父对象，查询时就很难说明这组数字从哪里来。

<a id="w-2-6"></a>

**[2.06　修改 `attempt.go`](#f-2-6)**　在 `tryTarget` 创建 `obs` 后登记 `defer func() { a.Tokens = obs.billing.tokens }()`。要在函数即将退出、观察器已读过正文时再取它的值。

<a id="w-2-7"></a>

**[2.07　修改 `proxy.go`](#f-2-7)**　在 `generate` 的收尾循环里把 `a.Tokens` 编成 JSON 打到本地日志。这是练习的观察窗口，06.4 接上存储后会移除。

<a id="check62"></a>

### 跑一次，用同一个模型先要用量再不要用量

```sh
lab_mock
lab_fallback
with_usage='{"model":"general-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}'
lab_chat -d "$with_usage"
lab_chat -d "$stream"
sleep 0.2
grep 'tokens=' "$lab_dir/gateway.log"
lab_stop
```

按请求 ID 分组。第一组 A 的计数为 `null`，B 的输入、输出、普通输入、缓存读分别为 `100、10、60、40`。第二组 B 也能生成 `hello`，却没有报告用量。若第一条也全是 `null`，先看返回的 `[DONE]` 前有没有 `usage`，再确认已经重启修改后的 Mock。

<a id="s63"></a>

## 06.3　按实际渠道估算费用

先不用看 Go。假设这次 Mock 的输入和输出跟刚才完全一样，价目按每百万 Token 报价，以下均为虚构练习价格，金额是估算值。

| 实际接单的渠道 | 计算式 | 美元 |
| --- | --- | ---: |
| A 的 `openai-demo` | `(60 × 2 + 40 × 0.50 + 10 × 8) / 1000000` | 0.000220000 |
| B 的 `flat-demo` | `(100 × 3 + 10 × 9) / 1000000` | 0.000390000 |

同一个公开别名可以落到不同价目。于是我们要把价格放在**实际执行的候选**上。再走一次 `compileRoutes → chosen → Attempt`，看价格怎么跟过来。

<a id="w-3-1"></a>

**[3.01　修改 `config.example.yaml`](#f-3-1)**　为每个候选增加 `pricing_ref`，新增带版本的 `pricing_profiles`。`code-chat` 故意使用 `no-price`。给 writer 和 observer 的 Key 增加 `usage:read`，供 06.5 测试查询隔离。

<a id="w-3-2"></a>

**[3.02　新增 `pricing.go`](#f-3-2)**　从 `Price.cost` 的前几个返回分支开始写。判断能不能算，再算金额。`Price.valid` 和 `priceIndex` 在启动时就拒绝非法费率或重复 ID。

| 已知事实 | `CostStatus` | `Cost` |
| --- | --- | --- |
| 这次 A 确定没发出，按 Token 计价 | `not_billable` | `0.000000000` |
| B 收到请求后断线，没拿到完整用量 | `unknown_usage` | `nil` |
| 平价且供应商明确报告输入输出都为 0 | `calculated` | `0.000000000` |
| 缓存计价但缺少必需的缓存分项 | `unknown_cache_breakdown` | `nil` |
| 未提供价格，或订阅制 | `unpriced` 或 `subscription` | `nil`，汇总时订阅单列 |

费率在 YAML 里是字符串。`big.Rat.SetString` 读取十进制数，先精确累加，再除以一百万，`FloatString(9)` 在最后一次格式化为 9 位小数。不要先经过 `float64`。上游报告的模型不匹配、服务层级不适用、计数无效时也要保留原因。

<a id="w-3-3"></a>

**[3.03　修改 `config.go`](#f-3-3)**　给 `Config` 加入 `Prices []Price`，标签对应 `pricing_profiles`。

<a id="w-3-4"></a>

**[3.04　修改 `routing.go`](#f-3-4)**　`Candidate` 持有引用名，启动编译时查到具体 `Price` 放进 `target`。同一渠道的不同上游模型也可以有不同价目。

<a id="w-3-5"></a>

**[3.05　修改 `ledger.go`](#f-3-5)**　给 `Attempt` 加入 `Price`、`CostStatus` 和 `*string` 类型的 `Cost`。保存本次用的价格及版本，以后查历史无需读取新价目。

<a id="w-3-6"></a>

**[3.06　修改 `attempt.go`](#f-3-6)**　在 `append` 时复制 `chosen.price`。把 06.2 那个只写 Token 的闭包扩展为下面这样。

```go
record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
	Channel: chosen.channel, Model: chosen.model, Price: chosen.price, Execution: "possibly_sent", Outcome: "failed"})
a := &record.Attempts[len(record.Attempts)-1]
obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
defer func() {
	a.Tokens = obs.billing.tokens
	a.CostStatus, a.Cost = a.Price.cost(obs.billing, input.protocol, a.Model, a.Execution, obs.skipped)
}()
```

闭包写在 `RoundTrip` **之前**，执行却在本次 `tryTarget` **退出时**。到那时 A 已被标成 `not_sent`，B 则已有自己的 `obs.billing`。两次函数调用各有一份 `a` 和 `obs`，互不覆盖。

<a id="w-3-7"></a>

**[3.07　修改 `proxy.go`](#f-3-7)**　在同一个收尾循环中打印价目 ID、原因和金额。`nil` 直接显示为 `unknown`，避免把缺失当成零。

<a id="check63"></a>

### 跑一次，分别让 A、B 接单

```sh
lab_start
lab_chat -d "$hi"
sleep 0.2
grep 'price=' "$lab_dir/gateway.log"
lab_stop
lab_fallback
lab_chat -d "$hi"
sleep 0.2
grep 'price=' "$lab_dir/gateway.log"
lab_stop
```

第一段只有 A 的 `0.000220000`。第二段是 A 的 `not_billable / 0.000000000` 和 B 的 `calculated / 0.000390000`。若 B 的费用仍是 0.000220000，先查 `a.Price` 是否误用了第一个候选的价格。

<a id="s64"></a>

## 06.4　等两次尝试都结束，再开事务

回到 06.3 的 `generate`。刚才打印费用的地方，`rec` 已经完整。这里就可以把它交给存储层。用一个事务把父记录和所有子记录一起提交。实际发起几次传输，就插入几条子记录。

```text
模型调用阶段      A 拨号失败 → B 返回 → 写回客户端
请求收尾阶段      end(app) → Save(rec) → leave(app)
                               │
                               ├─ BEGIN
                               ├─ INSERT practice_requests     r1
                               ├─ INSERT practice_attempts     r1, 1
                               ├─ INSERT practice_attempts     r1, 2
                               └─ COMMIT，任意一步出错则回滚
```

如果 A 刚开始时就开事务，一条长流可能占住连接好几分钟。本练习的连接池最多 4 条连接，4 条慢流就能让查询也排队。现在只有数据整理完才借数据库连接。

### 让存储层只处理已经整理好的对象

<a id="w-4-1"></a>

**[4.01　新增 `migrations/001_practice_usage.sql`](#f-4-1)**　先执行 `mkdir -p migrations`。父表以 `request_id` 为主键，子表用 `(request_id, attempt_no)`。同一请求下不能有两个编号 1，但不同请求都可以从 1 开始。

<a id="w-4-2"></a>

**[4.02　修改 `go.mod`](#f-4-2)**　引入 `github.com/jackc/pgx/v5`。写完本节 Go 文件后再执行 `go mod tidy` 生成 `go.sum`，避免新包还没被引用就被清掉。

<a id="w-4-3"></a>

**[4.03　修改 `ledger.go`](#f-4-3)**　给 `Ledger` 定义 `Save(context.Context, Record) error`。`Store` 持有 `*pgxpool.Pool`，用 `pgx.BeginFunc` 开事务，先插父记录，再循环插入子记录。任一次插入失败都要把错误返回给事务函数。

对照刚才的例子，在 `Save` 里把 `r.ID` 暂时读作 `r1`。第一次 `tx.Exec` 只把 `r1`、`writer`、`general-chat` 等请求级字段写入父表。进入循环后，子表 SQL 的 `$1` 两次都来自 `r.ID`，`$2` 依次来自 `a.Number` 的 1 和 2。连接两张表的是 `request_id`，同一条请求内靠 `attempt_no` 区分渠道尝试。

这里可以借用 Java 的 Mapper 来理解。`Server` 依赖的是能保存一条记录的接口。SQL 和连接池只在具体的 `Store` 中出现。Go 不需要写 `implements`，`*Store` 有匹配的方法就满足接口。启动时 `OpenStore` 用 `LIMIT 0` 核对所需表和列，缺表会在接流量之前暴露。

<a id="w-4-4"></a>

**[4.04　修改 `server.go`](#f-4-4)**　给 `NewServer` 增加 `ledger Ledger` 参数，保存到 `s.ledger`。旧的测试调用也要适配这个签名，06.5 一起接回。

<a id="w-4-5"></a>

**[4.05　修改 `cmd/gateway/main.go`](#f-4-5)**　从环境变量 `PRACTICE_DATABASE_URL` 创建存储，调用 `gateway.NewServer(cfg, ledger)`。这个练习用独立数据库，表结构和完整仓库的迁移不通用。

<a id="w-4-6"></a>

**[4.06　修改 `proxy.go`](#f-4-6)**　去掉本地逐条打印，保留创建父记录和传递 `&rec` 的逻辑。只替换 `generate` 收尾时执行的内容。

```go
defer func() {
	s.admission.end(app)
	persist, stop := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer stop()
	if err := s.ledger.Save(persist, rec); err != nil {
		log.Printf("usage_persist_failed request_id=%s application=%s attempts=%d: %v", rec.ID, rec.App, len(rec.Attempts), err)
	}
}()
```

把前面三个 `defer` 按真正执行的时间排一遍。

1. 每次离开 `tryTarget` 都先把该次用量和费用补进 `Attempt`，归还渠道资源。此时还可能有下一个候选。
2. `generate` 准备退出，释放模型名额。`WithoutCancel` 保留请求值、脱离来访者取消信号，再用 `WithTimeout` 给保存动作单独的 3 秒上限。这样客户端中途退出也有机会记下已发生的尝试。
3. `Save` 结束，最早登记的 `leave` 归还 Handler 名额。现在如果观察到模型并发为 0、Handler 还有 1，可能只是正在等数据库。

**注意两个完成时刻。** 客户端可能先读到答案，事务随后才提交。保存失败无法撤回已发送的模型结果，也不应重发给另一家。日志 `usage_persist_failed` 说明需要按 ID 查库核对。练习没有持久重试队列。

<a id="check64"></a>

### 跑一次，保存一笔 A 连接失败、B 成功的真实 HTTP 调用

先建立全新的本地练习库。使用 Docker 的随机回环端口和临时密码。只给本次容器执行迁移，不要把 URL 指向已有数据库。先确认 Docker 可用，若某条命令报错就停下排查。

```sh
go mod tidy
go build ./...
```

```sh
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

保持 06.2 启动的 Mock 在运行。下面从**响应头**取 ID，并在这次新建的练习库里等到父记录可见。

```sh
lab_fallback
lab_chat -D "$lab_dir/headers" -d "$hi"
saved_id="$(awk 'tolower($1)=="x-request-id:" {gsub(/\r/,"",$2); print $2}' "$lab_dir/headers")"
printf '\n本次请求 %s\n' "$saved_id"
for n in $(seq 1 50); do
  rows="$(docker exec -i "$practice_db" psql -XAt -v ON_ERROR_STOP=1 -U postgres \
    -v rid="$saved_id" <<'SQL'
SELECT count(*) FROM practice_requests WHERE request_id = :'rid';
SQL
)"
  if test "$rows" = 1; then break; fi
  sleep 0.1
done
docker exec -i "$practice_db" psql -X -v ON_ERROR_STOP=1 -U postgres -v rid="$saved_id" <<'SQL'
SELECT request_id, application_id, alias FROM practice_requests WHERE request_id = :'rid';
SELECT attempt_no, channel, execution_state, outcome,
       tokens->>'input_total' AS input, tokens->>'output_total' AS output,
       pricing->>'id' AS price_id, pricing->>'version' AS version, cost_status, cost
FROM practice_attempts WHERE request_id = :'rid' ORDER BY attempt_no;
SQL
lab_stop
```

第一张结果应只有一行，应用是 `writer`，别名是 `general-chat`。第二张结果的关键列应如下。

| 序号 | 渠道 | 传输 | 结局 | 输入 / 输出 | 价目 | 金额 |
| --- | --- | --- | --- | --- | --- | ---: |
| 1 | local-a | not_sent | failed | 空 / 空 | openai-demo v1 | 0.000000000 |
| 2 | local-b | response_received | completed | 100 / 10 | flat-demo v1 | 0.000390000 |

如果第一张表一直是空的，先确认 `saved_id` 有值，再看 `"$lab_dir/gateway.log"` 是否出现 `usage_persist_failed`。**保持当前终端、数据库和 Mock 不变**，下一节只重启网关。

<a id="s65"></a>

## 06.5　用另一个 HTTP 请求查回这一笔

先想清楚两次 HTTP 请求的关系。生成时的 `rec` 是函数内局部变量，上一节已经停掉网关。现在收到 GET 的进程手里只有两个有用的值，认证后的应用 ID 和路径里的请求 ID。

```text
GET /gateway/v1/requests/{id}
  → requireScope("usage:read")
  → readUsage
      app = caller(r).appID          由凭证决定
      id  = 去掉固定路径前缀后的值     由来访者指定
  → Ledger.Detail(ctx, app, id)
  → SQL 同时匹配 application_id 和 request_id
```

<a id="w-5-1"></a>

**[5.01　修改 `ledger.go`](#f-5-1)**　给接口和 `Store` 增加 `Detail` 和 `Summary`。先读 `Detail` 最后一行 `WHERE r.application_id=$1 AND r.request_id=$2`，再向上看子查询按 `attempt_no` 聚合。已准入但没有尝试的父记录会得到空数组。

汇总先选定当前应用最近 24 小时的父记录，单独数请求。然后才关联尝试并按计费依据和币种分组。直接对关联后的行做 `count(*)` 会把这次调用当成两条请求。未定价的金额保留 `null`，不能和 USD 混成一个合计。

<a id="w-5-2"></a>

**[5.02　新增 `usage_http.go`](#f-5-2)**　`readUsage` 从 Context 取应用 ID，详情没找到映射为 404，数据库不可用映射为 503。即使 observer 猜对请求 ID，也无法通过 SQL 的应用条件。

<a id="w-5-3"></a>

**[5.03　修改 `server.go`](#f-5-3)**　把两个 GET 入口用 `usage:read` 包住。它们不走 `generate`，因此读一次账单不会再增加一条模型调用。

<a id="check65"></a>

### 跑一次，重启网关，先查旧 ID

```sh
lab_start
details="$GATEWAY_ORIGIN/gateway/v1/requests/$saved_id"
curl -fsS "$details" -H "Authorization: Bearer $PRACTICE_WRITER_KEY" | python3 -m json.tool
curl -sS -i "$details" -H "Authorization: Bearer $PRACTICE_OBSERVER_KEY"
curl -fsS "$GATEWAY_ORIGIN/gateway/v1/usage" \
  -H "Authorization: Bearer $PRACTICE_WRITER_KEY" | python3 -m json.tool
```

新库按本章执行一次，writer 看到原 ID、两次尝试和 B 的 `0.000390000`，observer 返回 404。汇总的 `requests=1`、`attempts=2`、`not_sent_attempts=1`。至此开头那道题已经用 HTTP 和 SQL 各核对过一次。后面的八条调用专门检验其他协议和计费边界。

### 再检查最容易漏掉的分支

<a id="w-5-4"></a>

**[5.04　修改 `auth_test.go`](#f-5-4)**　把旧测试里的 `NewServer(cfg)` 改为传入练习的内存实现 `testLedger`，已有网络和权限用例仍然无需连接数据库。

<a id="w-5-5"></a>

**[5.05　修改 `routing_test.go`](#f-5-5)**　同步工厂签名，让无效路由测试仍然停在路由校验。

<a id="w-5-6"></a>

**[5.06　新增 `billing_test.go`](#f-5-6)**　`TestMeteredFallback` 检查传给存储的内存对象。`TestPostgresLedger` 则让第二条尝试使用重复序号，确认整个事务回滚，再验证正常提交和应用隔离。

<a id="w-5-7"></a>

**[5.07　新增 `examples/check_usage.py`](#f-5-7)**　脚本用正常配置访问 A、B、C。先读取旧汇总，再发八次调用，比较前后差值。脚本每次按响应 ID 轮询详情，允许网络响应先于事务可见。

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
go test -v -count=1 ./internal/gateway -run '^Test(PriceEvidence|MeteredFallback|PostgresLedger|PersistAfterDisconnect)$'
python3 examples/check_usage.py
```

留意 `PASS: TestPostgresLedger`。如果显示 `SKIP`，说明这次没有验证 PostgreSQL 的事务行为，回到 06.4 检查 `PRACTICE_TEST_DATABASE_URL` 是否仍在当前终端。

| 正常配置新增的场景 | 次数 | 每次预期的美元金额或原因 |
| --- | ---: | --- |
| Chat 普通与流式 | 2 | 0.000220000 |
| Responses 普通与流式 | 2 | 0.000030000 |
| Messages 普通与流式 | 2 | 0.000057600 |
| Chat 流未请求 usage | 1 | `unknown_usage`，金额空 |
| `code-chat` 有用量但没定价 | 1 | `unpriced`，金额空 |

这八次新增 8 个父记录、8 个尝试，已知金额增加 `0.000615200 USD`。加上 06.4 保存的一笔，新库首次完整运行后 writer 是 **9 条请求、10 次尝试**，已知合计 **0.001005200 USD**。重跑脚本会继续累积。最后再看一次库内明细。

```sh
docker exec -i "$practice_db" psql -X -v ON_ERROR_STOP=1 -U postgres <<'SQL'
SELECT r.request_id, r.alias, a.attempt_no, a.channel, a.execution_state,
       a.pricing->>'id' AS price_id, a.cost_status, a.cost
FROM practice_requests r LEFT JOIN practice_attempts a USING (request_id)
WHERE r.application_id='writer' ORDER BY r.started_at, a.attempt_no;
SQL
```

结束本章。`docker stop` 会删除刚才用 `--rm` 启动的临时容器和练习数据。若想保留数据，先不要执行这一行。07 会另建独立环境。

```sh
lab_stop
kill "$mock_pid"
wait "$mock_pid" 2>/dev/null || true
docker stop "$practice_db"
unset practice_db POSTGRES_PASSWORD PRACTICE_DATABASE_URL PRACTICE_TEST_DATABASE_URL
```

<a id="review"></a>

## 合上代码，沿着一笔费用往回找

- [ ] 从 `cost=0.000390000` 往回找，能指出 B 的单价来自哪个候选、06.4 这笔调用的计数来自哪份响应、计算发生在哪个 `defer` 吗？
- [ ] A 被熔断跳过、A 拨号失败、A 收完正文后断线，分别有没有 A 的子记录，金额能否写成零？
- [ ] 如果写第二条子记录失败，为什么查询不会只看到第一条？
- [ ] 刚收到模型回答就查到 404、持续查到 404、得到 503，排查顺序有什么不同？

<details><summary>先自己答，再展开核对</summary>

1. 06.4 发的是 `$hi`，所以 `obs.JSON` 从 B 的普通 JSON 的 `usage` 读到输入 100、输出 10。`chosen.price` 携带 B 的 `flat-demo v1`。退出 `tryTarget` 时，闭包调用 `a.Price.cost` 得到 `(100 × 3 + 10 × 9) / 1000000 = 0.000390000`。
2. 熔断跳过 A，不产生 A 的子记录。拨号失败有一条 `not_sent`，本例按 Token 计价，金额为零。收完正文后断线也有一条尝试，但缺少用量，金额留空。
3. 父记录和所有尝试用同一个事务。第二次 INSERT 返回错误后，`pgx.BeginFunc` 回滚，第一条子记录和父记录也一起撤销。
4. 刚收到回答时只重查详情，给提交留出时间。持续 404 先核对应用和请求 ID，再按 ID 查保存错误。503 表示查询没能执行成功，先查存储状态。

</details>

**对照仓库源码**　参考版本 `2e7d5ae`。在 [usage.go](../internal/gateway/usage.go#L163) 找 `Attempt`、`Record` 和 `observer`，在 [pricing.go](../internal/gateway/pricing.go) 找价目适用条件，再从 [persist](../internal/gateway/server.go#L325) 跟到 [Store.Save](../internal/gateway/store.go#L52)。练习的 `Detail / Summary` 对应仓库 `Request / Summarize`，练习只做当前应用详情和近 24 小时汇总。按 run、自定义时间范围与运维侧查询要到完整仓库里看。

**本章实测**　本地 Mock 和 PostgreSQL 16.16 上，按 ID 查到 1 条请求和 2 次尝试。重启网关后 writer 仍能查到，observer 得到 404。再执行一次八条调用的脚本，汇总为 9 条请求、10 次尝试、已知估算费用 0.001005200 USD。构建、`go vet` 和整章竞态测试最终通过。

验证中 `TestPostgresLedger` 曾有一次详情可查、汇总为零。单独复跑 20 次及重新执行全章均未复现，原因未确认。遇到类似情况时，先比较 `Detail` 的应用和 ID 条件与 `Summary` 的近 24 小时时间条件，再判断是否漏写。

下一步进入 [07　网关可观测性与生产部署](07-网关可观测性与生产部署.md)。如果生成已经回了 200，保存却失败，怎么区分这两件事？

<a id="route"></a>

## 七步学习路线

1. [工程骨架与 HTTP 反向代理](01-工程骨架与HTTP反向代理.md)
2. [配置管理与应用鉴权](02-配置管理与应用鉴权.md)
3. [多渠道管理与模型路由](03-多渠道管理与模型路由.md)
4. [多协议适配与 SSE 流式转发](04-多协议适配与SSE流式转发.md)
5. [限流与熔断及故障处理](05-限流与熔断及故障处理.md)
6. **Token 计量与成本持久化（本章）**
7. [网关可观测性与生产部署](07-网关可观测性与生产部署.md)

<a id="tree"></a>

## 本步完成后的项目文件树

路径旁的编号按实际动手顺序排列。这里只列练习项目的文件，临时日志和自动生成的依赖目录不列入。

```text
go-gateway-practice/
├── config.example.yaml                 # 修改 · 3.01
├── go.mod                              # 修改 · 4.02
├── go.sum                              # go mod tidy 生成
├── cmd/gateway/
│   └── main.go                         # 修改 · 4.05
├── cmd/mockupstream/
│   └── main.go                         # 沿用
├── examples/
│   ├── check_usage.py                  # 新增 · 5.07
│   ├── mock_native.py                  # 修改 · 2.01
│   └── tools_demo.py                   # 沿用
├── internal/gateway/
│   ├── admission.go                    # 沿用
│   ├── attempt.go                      # 修改 · 1.03、2.06、3.06
│   ├── auth.go                         # 沿用
│   ├── auth_test.go                    # 修改 · 5.04
│   ├── billing_test.go                 # 新增 · 5.06
│   ├── breaker.go                      # 沿用
│   ├── config.go                       # 修改 · 3.03
│   ├── errors.go                       # 沿用
│   ├── ledger.go                       # 新增 · 1.01，修改 · 2.05、3.05、4.03、5.01
│   ├── meter.go                        # 新增 · 2.03
│   ├── observation.go                  # 修改 · 2.04
│   ├── pricing.go                      # 新增 · 3.02
│   ├── protocol.go                     # 修改 · 2.02
│   ├── proxy.go                        # 修改 · 1.02、2.07、3.07、4.06
│   ├── proxy_test.go                   # 沿用
│   ├── request.go                      # 沿用
│   ├── resilience_test.go              # 沿用
│   ├── routing.go                      # 修改 · 3.04
│   ├── routing_test.go                 # 修改 · 5.05
│   ├── server.go                       # 修改 · 4.04、5.03
│   ├── stream.go                       # 沿用
│   ├── stream_test.go                  # 沿用
│   ├── timeouts.go                     # 沿用
│   └── usage_http.go                   # 新增 · 5.02
└── migrations/
    └── 001_practice_usage.sql          # 新增 · 4.01
```

<a id="plan"></a>

## 今天写哪些文件

按行从上往下，每行从左到右。链接回到正文的修改位置，正文中带编号的文件名再跳到该节的完整代码。

| 小节 | 按动手顺序找文件 |
| --- | --- |
| [06.1　把 attempts++ 换成两条记录](#s61) | [ledger.go](#w-1-1)、[proxy.go](#w-1-2)、[attempt.go](#w-1-3) |
| [06.2　把 usage 填回正确的尝试](#s62) | [examples/mock_native.py](#w-2-1)、[protocol.go](#w-2-2)、[meter.go](#w-2-3)、[observation.go](#w-2-4)、[ledger.go](#w-2-5)、[attempt.go](#w-2-6)、[proxy.go](#w-2-7) |
| [06.3　按实际渠道估算费用](#s63) | [config.example.yaml](#w-3-1)、[pricing.go](#w-3-2)、[config.go](#w-3-3)、[routing.go](#w-3-4)、[ledger.go](#w-3-5)、[attempt.go](#w-3-6)、[proxy.go](#w-3-7) |
| [06.4　等两次尝试都结束，再开事务](#s64) | [migrations/001_practice_usage.sql](#w-4-1)、[go.mod](#w-4-2)、[ledger.go](#w-4-3)、[server.go](#w-4-4)、[cmd/gateway/main.go](#w-4-5)、[proxy.go](#w-4-6) |
| [06.5　用另一个 HTTP 请求查回这一笔](#s65) | [ledger.go](#w-5-1)、[usage_http.go](#w-5-2)、[server.go](#w-5-3)、[auth_test.go](#w-5-4)、[routing_test.go](#w-5-5)、[billing_test.go](#w-5-6)、[examples/check_usage.py](#w-5-7) |

<a id="source"></a>

## 分节完整代码

每个编号对应当时的完整文件。只写当前小节涉及的文件。重复出现的路径表示在上一版上继续改，展开后可以整份核对。

<a id="files61"></a>

### 06.1　把 attempts++ 换成两条记录

[回到本节](#s61)

<a id="f-1-1"></a>

#### 1.01　新增 `internal/gateway/ledger.go`

[回到动手处](#w-1-1) · [运行本节](#check61)

<details><summary>展开 06.1 的完整文件</summary>

```go
package gateway

import "time"

type Attempt struct {
	Number                             int
	Channel, Model, Execution, Outcome string
	Status                             *int
}

type Record struct {
	ID, App, Key, Protocol, Alias string
	Started                       time.Time
	Attempts                      []Attempt
}
```

[回到 1.01 动手处](#w-1-1) · [运行本节](#check61)

</details>

<a id="f-1-2"></a>

#### 1.02　修改 `internal/gateway/proxy.go`

[回到动手处](#w-1-2) · [运行本节](#check61)

<details><summary>展开 06.1 的完整文件</summary>

```go
package gateway

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	app := s.admission.apps[caller(r).appID]
	if reason := s.admission.enter(app); reason != "" {
		writeError(w, 429, reason, "too many active requests")
		return
	}
	defer s.admission.leave(app)
	input := s.readRequest(w, r)
	if input == nil {
		return
	}
	budget := s.timeouts.JSONTotal
	if input.stream {
		budget = s.timeouts.StreamTotal
	}
	ctx, cancel := context.WithDeadline(r.Context(), start.Add(budget))
	defer cancel()
	if err := ctx.Err(); err != nil {
		writeTransportError(w, r, err)
		return
	}
	if reason, wait := s.admission.begin(app); reason != "" {
		if wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(wait))
		}
		writeError(w, 429, reason, "model request limit reached")
		return
	}
	who := caller(r)
	rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
	w.Header().Set("X-Request-ID", rec.ID)
	defer func() {
		s.admission.end(app)
		log.Printf("request_id=%s attempts=%d", rec.ID, len(rec.Attempts))
		for _, a := range rec.Attempts {
			log.Printf("request_id=%s attempt=%d channel=%s execution=%s outcome=%s", rec.ID, a.Number, a.Channel, a.Execution, a.Outcome)
		}
	}()

	capacity := false
	var connectErr error
	for _, chosen := range input.route.targets {
		if ctx.Err() != nil || len(rec.Attempts) == s.maxAttempts {
			break
		}
		if !chosen.enabled || s.channelKeys[chosen.channel] == "" ||
			(input.protocol == messagesProtocol && input.version == "" && chosen.version == "") {
			continue
		}
		ch := s.channels[chosen.channel]
		epoch, reason := ch.acquire(time.Now())
		if reason != "" {
			capacity = capacity || reason == "channel_capacity"
			continue
		}
		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch, &rec)
		if connectErr == nil {
			return
		}
	}
	switch {
	case ctx.Err() != nil:
		writeTransportError(w, r, ctx.Err())
	case connectErr != nil:
		writeTransportError(w, r, connectErr)
	case capacity:
		writeError(w, 429, "channel_capacity", "eligible channels are at capacity")
	default:
		writeError(w, 503, "channel_unavailable", "no channel available for this model")
	}
}

func (s *Server) relayStatus(w http.ResponseWriter, resp *http.Response) (healthResult, time.Duration) {
	status := resp.StatusCode
	code, result := "invalid_request", neutral
	var delay time.Duration
	switch {
	case status < 400:
		status, code, result = 502, "upstream_protocol", failed
	case status == 401:
		status, code, result = 503, "upstream_auth", badCredential
	case status == 403:
		code = "upstream_permission_denied"
	case status == 429:
		code, result = "upstream_rate_limit", rateLimited
		var valid bool
		delay, valid = s.breaker.retryDelay(resp.Header.Get("Retry-After"), time.Now())
		if valid {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(delay.Seconds()))))
		}
	case status >= 500:
		code, result = "upstream_server", failed
	}
	writeError(w, status, code, "upstream rejected request")
	return result, delay
}

// abort is true when a committed response has to be truncated.
func (s *Server) relayPayload(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, resp *http.Response, src io.Reader, obs *observation) (result healthResult, abort bool) {
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	expected := "application/json"
	if input.stream {
		expected = "text/event-stream"
	}
	enc := resp.Header.Values("Content-Encoding")
	if mediaType != expected || len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		writeError(w, 502, "upstream_protocol", "unexpected upstream content type or encoding")
		return failed, false
	}
	deadline, _ := ctx.Deadline()
	out := &payloadWriter{ResponseWriter: w, timeout: s.timeouts.Write, total: deadline}
	if input.stream {
		out.Header().Set("Content-Type", mediaType)
		out.Header().Set("Cache-Control", "no-cache")
		out.Header().Set("X-Accel-Buffering", "no")
		out.WriteHeader(resp.StatusCode)
		if err := relaySSE(out, src, obs, maxEventBytes, maxStreamBytes, maxObserveBytes); err != nil {
			log.Printf("protocol=%s stream ended: %v", input.protocol, err)
			if out.err != nil || r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, true
			}
			return failed, true
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(src, maxResponseBytes+1))
		if err != nil {
			writeTransportError(w, r, err)
			if r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, false
			}
			return failed, false
		}
		if len(body) > maxResponseBytes {
			writeError(w, 502, "response_too_large", "upstream JSON exceeds 16 MiB")
			return failed, false
		}
		if err := obs.JSON(body); err != nil {
			writeError(w, 502, "upstream_protocol", "invalid upstream JSON or terminal state")
			return failed, false
		}
		out.Header().Set("Content-Type", mediaType)
		out.WriteHeader(resp.StatusCode)
		if _, err := out.Write(body); err != nil || out.FlushError() != nil {
			return neutral, true
		}
	}
	log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
	switch obs.Outcome() {
	case "completed", "incomplete":
		return healthy, false
	default:
		return neutral, false
	}
}

func writeTransportError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	var ne net.Error
	if errors.Is(err, errUpstreamIdle) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
		writeError(w, 504, "upstream_timeout", "upstream timed out")
		return
	}
	writeError(w, 502, "upstream_unavailable", "could not complete upstream request")
}
```

[回到 1.02 动手处](#w-1-2) · [运行本节](#check61)

</details>

<a id="f-1-3"></a>

#### 1.03　修改 `internal/gateway/attempt.go`

[回到动手处](#w-1-3) · [运行本节](#check61)

<details><summary>展开 06.1 的完整文件</summary>

```go
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"
)

// Only a proven pre-connection failure is returned to the candidate loop.
// All other paths finish the current logical request here.
func (s *Server) tryTarget(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, chosen target, ch *channelState, epoch uint64, record *Record) error {
	result := neutral
	var delay time.Duration
	defer func() { ch.release(epoch, result, delay, time.Now()) }()

	input.fields["model"], _ = json.Marshal(chosen.model)
	body, err := json.Marshal(input.fields)
	if err != nil {
		writeError(w, 500, "request_encoding", "could not build upstream JSON")
		return nil
	}
	var requested, acquired atomic.Bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { requested.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { acquired.Store(true) },
	}
	ctx, cancel := context.WithCancelCause(httptrace.WithClientTrace(ctx, trace))
	defer cancel(nil)
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return nil
	}
	out.GetBody = nil
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Accept-Encoding", "identity")
	out.Header.Set("Accept", "application/json")
	if input.stream {
		out.Header.Set("Accept", "text/event-stream")
	}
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

	record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
		Channel: chosen.channel, Model: chosen.model, Execution: "possibly_sent", Outcome: "failed"})
	a := &record.Attempts[len(record.Attempts)-1]
	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
	resp, err := s.transport.RoundTrip(out)
	if err != nil {
		if requested.Load() && !acquired.Load() {
			a.Execution = "not_sent"
		}
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		if ctx.Err() == nil {
			result = failed
			if a.Execution == "not_sent" {
				return err
			}
		}
		writeTransportError(w, r, err)
		return nil
	}
	a.Execution, a.Status = "response_received", &resp.StatusCode
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result, delay = s.relayStatus(w, resp)
		return nil
	}
	src := &idleReader{Reader: resp.Body, idle: s.timeouts.Idle, cancel: cancel}
	var abort bool
	result, abort = s.relayPayload(w, r, ctx, input, resp, src, obs)
	if obs.Outcome() != "" {
		a.Outcome = obs.Outcome()
	} else if r.Context().Err() != nil {
		a.Outcome = "cancelled"
	}
	if abort {
		a.Outcome = "interrupted"
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		panic(http.ErrAbortHandler)
	}
	return nil
}
```

[回到 1.03 动手处](#w-1-3) · [运行本节](#check61)

</details>

<a id="files62"></a>

### 06.2　把 usage 填回正确的尝试

[回到本节](#s62)

<a id="f-2-1"></a>

#### 2.01　修改 `examples/mock_native.py`

[回到动手处](#w-2-1) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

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
        usage = {"prompt_tokens": 100, "completion_tokens": 10, "prompt_tokens_details": {"cached_tokens": 40}}
        if not stream:
            self.emit({**base, "usage": usage, "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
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
        if body.get("stream_options", {}).get("include_usage"):
            self.emit({**base, "choices": [], "usage": usage}, True)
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

[回到 2.01 动手处](#w-2-1) · [运行本节](#check62)

</details>

<a id="f-2-2"></a>

#### 2.02　修改 `internal/gateway/protocol.go`

[回到动手处](#w-2-2) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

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
		allowed += " messages n max_tokens max_completion_tokens stream_options"
		if raw := f["stream_options"]; raw != nil {
			var opts object
			if string(f["stream"]) != "true" || json.Unmarshal(raw, &opts) != nil || opts == nil || !onlyKeys(opts, "include_usage") {
				return fmt.Errorf("stream_options requires a Chat stream and accepts only include_usage")
			}
			if v := opts["include_usage"]; v != nil && string(v) != "true" && string(v) != "false" {
				return fmt.Errorf("include_usage must be boolean")
			}
		}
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

[回到 2.02 动手处](#w-2-2) · [运行本节](#check62)

</details>

<a id="f-2-3"></a>

#### 2.03　新增 `internal/gateway/meter.go`

[回到动手处](#w-2-3) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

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

[回到 2.03 动手处](#w-2-3) · [运行本节](#check62)

</details>

<a id="f-2-4"></a>

#### 2.04　修改 `internal/gateway/observation.go`

[回到动手处](#w-2-4) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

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
	billing                         meter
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
		usageEnvelope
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
	o.billing.openAI(v.usageEnvelope, false)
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
			usageEnvelope
			Type, Role string
			Content    []object
			Stop       string `json:"stop_reason"`
		}
		if json.Unmarshal(body, &m) != nil || m.Type != "message" || m.Role != "assistant" || m.Content == nil {
			return errors.New("invalid Messages reply")
		}
		o.billing.messages(m.usageEnvelope, true)
		return o.finish(m.Stop)
	default:
		var v struct {
			usageEnvelope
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
		o.billing.openAI(v.usageEnvelope, true)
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
		usageEnvelope
		Message         usageEnvelope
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
		o.billing.openAI(v.usageEnvelope, true)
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
			o.billing.messages(v.Message, false)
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
			o.billing.messages(v.usageEnvelope, delta.Stop != "")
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

[回到 2.04 动手处](#w-2-4) · [运行本节](#check62)

</details>

<a id="f-2-5"></a>

#### 2.05　修改 `internal/gateway/ledger.go`

[回到动手处](#w-2-5) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

```go
package gateway

import "time"

type Attempt struct {
	Number                             int
	Channel, Model, Execution, Outcome string
	Status                             *int
	Tokens                             Tokens
}

type Record struct {
	ID, App, Key, Protocol, Alias string
	Started                       time.Time
	Attempts                      []Attempt
}
```

[回到 2.05 动手处](#w-2-5) · [运行本节](#check62)

</details>

<a id="f-2-6"></a>

#### 2.06　修改 `internal/gateway/attempt.go`

[回到动手处](#w-2-6) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

```go
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"
)

// Only a proven pre-connection failure is returned to the candidate loop.
// All other paths finish the current logical request here.
func (s *Server) tryTarget(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, chosen target, ch *channelState, epoch uint64, record *Record) error {
	result := neutral
	var delay time.Duration
	defer func() { ch.release(epoch, result, delay, time.Now()) }()

	input.fields["model"], _ = json.Marshal(chosen.model)
	body, err := json.Marshal(input.fields)
	if err != nil {
		writeError(w, 500, "request_encoding", "could not build upstream JSON")
		return nil
	}
	var requested, acquired atomic.Bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { requested.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { acquired.Store(true) },
	}
	ctx, cancel := context.WithCancelCause(httptrace.WithClientTrace(ctx, trace))
	defer cancel(nil)
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return nil
	}
	out.GetBody = nil
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Accept-Encoding", "identity")
	out.Header.Set("Accept", "application/json")
	if input.stream {
		out.Header.Set("Accept", "text/event-stream")
	}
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

	record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
		Channel: chosen.channel, Model: chosen.model, Execution: "possibly_sent", Outcome: "failed"})
	a := &record.Attempts[len(record.Attempts)-1]
	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
	defer func() {
		a.Tokens = obs.billing.tokens
	}()
	resp, err := s.transport.RoundTrip(out)
	if err != nil {
		if requested.Load() && !acquired.Load() {
			a.Execution = "not_sent"
		}
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		if ctx.Err() == nil {
			result = failed
			if a.Execution == "not_sent" {
				return err
			}
		}
		writeTransportError(w, r, err)
		return nil
	}
	a.Execution, a.Status = "response_received", &resp.StatusCode
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result, delay = s.relayStatus(w, resp)
		return nil
	}
	src := &idleReader{Reader: resp.Body, idle: s.timeouts.Idle, cancel: cancel}
	var abort bool
	result, abort = s.relayPayload(w, r, ctx, input, resp, src, obs)
	if obs.Outcome() != "" {
		a.Outcome = obs.Outcome()
	} else if r.Context().Err() != nil {
		a.Outcome = "cancelled"
	}
	if abort {
		a.Outcome = "interrupted"
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		panic(http.ErrAbortHandler)
	}
	return nil
}
```

[回到 2.06 动手处](#w-2-6) · [运行本节](#check62)

</details>

<a id="f-2-7"></a>

#### 2.07　修改 `internal/gateway/proxy.go`

[回到动手处](#w-2-7) · [运行本节](#check62)

<details><summary>展开 06.2 的完整文件</summary>

```go
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	app := s.admission.apps[caller(r).appID]
	if reason := s.admission.enter(app); reason != "" {
		writeError(w, 429, reason, "too many active requests")
		return
	}
	defer s.admission.leave(app)
	input := s.readRequest(w, r)
	if input == nil {
		return
	}
	budget := s.timeouts.JSONTotal
	if input.stream {
		budget = s.timeouts.StreamTotal
	}
	ctx, cancel := context.WithDeadline(r.Context(), start.Add(budget))
	defer cancel()
	if err := ctx.Err(); err != nil {
		writeTransportError(w, r, err)
		return
	}
	if reason, wait := s.admission.begin(app); reason != "" {
		if wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(wait))
		}
		writeError(w, 429, reason, "model request limit reached")
		return
	}
	who := caller(r)
	rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
	w.Header().Set("X-Request-ID", rec.ID)
	defer func() {
		s.admission.end(app)
		log.Printf("request_id=%s attempts=%d", rec.ID, len(rec.Attempts))
		for _, a := range rec.Attempts {
			log.Printf("request_id=%s attempt=%d channel=%s execution=%s outcome=%s", rec.ID, a.Number, a.Channel, a.Execution, a.Outcome)
			tokens, err := json.Marshal(a.Tokens)
			if err != nil {
				log.Printf("encode token counts: %v", err)
				continue
			}
			log.Printf("request_id=%s attempt=%d tokens=%s", rec.ID, a.Number, tokens)
		}
	}()

	capacity := false
	var connectErr error
	for _, chosen := range input.route.targets {
		if ctx.Err() != nil || len(rec.Attempts) == s.maxAttempts {
			break
		}
		if !chosen.enabled || s.channelKeys[chosen.channel] == "" ||
			(input.protocol == messagesProtocol && input.version == "" && chosen.version == "") {
			continue
		}
		ch := s.channels[chosen.channel]
		epoch, reason := ch.acquire(time.Now())
		if reason != "" {
			capacity = capacity || reason == "channel_capacity"
			continue
		}
		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch, &rec)
		if connectErr == nil {
			return
		}
	}
	switch {
	case ctx.Err() != nil:
		writeTransportError(w, r, ctx.Err())
	case connectErr != nil:
		writeTransportError(w, r, connectErr)
	case capacity:
		writeError(w, 429, "channel_capacity", "eligible channels are at capacity")
	default:
		writeError(w, 503, "channel_unavailable", "no channel available for this model")
	}
}

func (s *Server) relayStatus(w http.ResponseWriter, resp *http.Response) (healthResult, time.Duration) {
	status := resp.StatusCode
	code, result := "invalid_request", neutral
	var delay time.Duration
	switch {
	case status < 400:
		status, code, result = 502, "upstream_protocol", failed
	case status == 401:
		status, code, result = 503, "upstream_auth", badCredential
	case status == 403:
		code = "upstream_permission_denied"
	case status == 429:
		code, result = "upstream_rate_limit", rateLimited
		var valid bool
		delay, valid = s.breaker.retryDelay(resp.Header.Get("Retry-After"), time.Now())
		if valid {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(delay.Seconds()))))
		}
	case status >= 500:
		code, result = "upstream_server", failed
	}
	writeError(w, status, code, "upstream rejected request")
	return result, delay
}

// abort is true when a committed response has to be truncated.
func (s *Server) relayPayload(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, resp *http.Response, src io.Reader, obs *observation) (result healthResult, abort bool) {
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	expected := "application/json"
	if input.stream {
		expected = "text/event-stream"
	}
	enc := resp.Header.Values("Content-Encoding")
	if mediaType != expected || len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		writeError(w, 502, "upstream_protocol", "unexpected upstream content type or encoding")
		return failed, false
	}
	deadline, _ := ctx.Deadline()
	out := &payloadWriter{ResponseWriter: w, timeout: s.timeouts.Write, total: deadline}
	if input.stream {
		out.Header().Set("Content-Type", mediaType)
		out.Header().Set("Cache-Control", "no-cache")
		out.Header().Set("X-Accel-Buffering", "no")
		out.WriteHeader(resp.StatusCode)
		if err := relaySSE(out, src, obs, maxEventBytes, maxStreamBytes, maxObserveBytes); err != nil {
			log.Printf("protocol=%s stream ended: %v", input.protocol, err)
			if out.err != nil || r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, true
			}
			return failed, true
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(src, maxResponseBytes+1))
		if err != nil {
			writeTransportError(w, r, err)
			if r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, false
			}
			return failed, false
		}
		if len(body) > maxResponseBytes {
			writeError(w, 502, "response_too_large", "upstream JSON exceeds 16 MiB")
			return failed, false
		}
		if err := obs.JSON(body); err != nil {
			writeError(w, 502, "upstream_protocol", "invalid upstream JSON or terminal state")
			return failed, false
		}
		out.Header().Set("Content-Type", mediaType)
		out.WriteHeader(resp.StatusCode)
		if _, err := out.Write(body); err != nil || out.FlushError() != nil {
			return neutral, true
		}
	}
	log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
	switch obs.Outcome() {
	case "completed", "incomplete":
		return healthy, false
	default:
		return neutral, false
	}
}

func writeTransportError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	var ne net.Error
	if errors.Is(err, errUpstreamIdle) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
		writeError(w, 504, "upstream_timeout", "upstream timed out")
		return
	}
	writeError(w, 502, "upstream_unavailable", "could not complete upstream request")
}
```

[回到 2.07 动手处](#w-2-7) · [运行本节](#check62)

</details>

<a id="files63"></a>

### 06.3　按实际渠道估算费用

[回到本节](#s63)

<a id="f-3-1"></a>

#### 3.01　修改 `config.example.yaml`

[回到动手处](#w-3-1) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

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

[回到 3.01 动手处](#w-3-1) · [运行本节](#check63)

</details>

<a id="f-3-2"></a>

#### 3.02　新增 `internal/gateway/pricing.go`

[回到动手处](#w-3-2) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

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

[回到 3.02 动手处](#w-3-2) · [运行本节](#check63)

</details>

<a id="f-3-3"></a>

#### 3.03　修改 `internal/gateway/config.go`

[回到动手处](#w-3-3) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

```go
package gateway

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"
)

type Config struct {
	Prices   []Price       `yaml:"pricing_profiles"`
	Limits   Limits        `yaml:"limits"`
	Timeouts Timeouts      `yaml:"timeouts"`
	Breaker  BreakerPolicy `yaml:"breaker"`
	Retry    struct {
		MaxAttempts int    `yaml:"max_attempts"`
		Policy      string `yaml:"policy"`
	} `yaml:"retry"`
	Server struct {
		Listen string `yaml:"listen"`
	} `yaml:"server"`
	Channels []Channel `yaml:"channels"`
	Routes   []Route   `yaml:"routes"`
	Admin    struct {
		ReadKeyEnv string `yaml:"read_key_env"`
	} `yaml:"admin"`
	Applications []Application `yaml:"applications"`
	GatewayKeys  []GatewayKey  `yaml:"gateway_keys"`
}

type Application struct {
	Limits Limits   `yaml:"limits"`
	ID     string   `yaml:"id"`
	Models []string `yaml:"allowed_models"`
}

type GatewayKey struct {
	ID      string     `yaml:"id"`
	App     string     `yaml:"application_id"`
	Env     string     `yaml:"secret_env"`
	Enabled *bool      `yaml:"enabled"`
	Expires *time.Time `yaml:"expires_at"`
	Models  []string   `yaml:"allowed_models"`
	Scopes  []string   `yaml:"scopes"`
}

func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	var cfg Config
	cfg.Server.Listen = "127.0.0.1:8080"
	dec := yaml.NewDecoder(file)
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("decode trailing YAML: %w", err)
		}
		return nil, errors.New("expected one YAML document")
	}
	return &cfg, nil
}

var envName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$`)

func (cfg *Config) validate(routes routeIndex) error {
	if !cfg.Limits.valid() || !cfg.Timeouts.valid() {
		return errors.New("limits and timeouts must be positive")
	}
	if cfg.Retry.Policy != "only_proven_not_sent" || cfg.Retry.MaxAttempts < 1 || cfg.Retry.MaxAttempts > 2 {
		return errors.New("retry requires only_proven_not_sent and 1 or 2 attempts")
	}
	p := cfg.Breaker
	if p.Failures < 1 || p.OpenFor <= 0 || p.DefaultCooldown <= 0 || p.MaxCooldown < p.DefaultCooldown {
		return errors.New("invalid breaker threshold or cooldown")
	}
	listen, err := netip.ParseAddrPort(cfg.Server.Listen)
	if err != nil || !listen.Addr().IsLoopback() || listen.Port() == 0 {
		return errors.New("server.listen must be a loopback IP and a nonzero port")
	}
	if len(cfg.Applications) == 0 || len(cfg.GatewayKeys) == 0 {
		return errors.New("applications and gateway_keys are required")
	}
	runtimeNames := []string{cfg.Admin.ReadKeyEnv}
	apps := make(map[string]bool)
	for _, a := range cfg.Applications {
		if !a.Limits.valid() {
			return fmt.Errorf("application %s: limits must be positive", a.ID)
		}
		if !identifier.MatchString(a.ID) || apps[a.ID] || a.Models == nil {
			return fmt.Errorf("invalid application %q: check ID and allowed_models", a.ID)
		}
		if err := routes.checkModels(a.ID, a.Models); err != nil {
			return err
		}
		apps[a.ID] = true
	}
	keys := make(map[string]bool)
	for _, k := range cfg.GatewayKeys {
		if !identifier.MatchString(k.ID) || keys[k.ID] || apps[k.ID] || !apps[k.App] || k.Enabled == nil || k.Scopes == nil {
			return fmt.Errorf("invalid gateway key %q: check ID, application_id, enabled and scopes", k.ID)
		}
		for _, scope := range k.Scopes {
			if scope != "inference:invoke" && scope != "usage:read" {
				return fmt.Errorf("key %s: unknown scope %q", k.ID, scope)
			}
		}
		if err := routes.checkModels(k.ID, k.Models); err != nil {
			return err
		}
		keys[k.ID] = true
		runtimeNames = append(runtimeNames, k.Env)
	}
	seen := make(map[string]bool)
	for _, name := range runtimeNames {
		if !envName.MatchString(name) || seen[name] {
			return errors.New("secret environment names must be valid and distinct")
		}
		seen[name] = true
	}
	for _, ch := range cfg.Channels {
		if ch.MaxInflight <= 0 {
			return fmt.Errorf("channel %s: max_inflight must be positive", ch.ID)
		}
		if !envName.MatchString(ch.Credentials.SecretEnv) || seen[ch.Credentials.SecretEnv] {
			return fmt.Errorf("channel %s: invalid or conflicting secret_env", ch.ID)
		}
	}
	return nil
}
```

[回到 3.03 动手处](#w-3-3) · [运行本节](#check63)

</details>

<a id="f-3-4"></a>

#### 3.04　修改 `internal/gateway/routing.go`

[回到动手处](#w-3-4) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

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
	MaxInflight int      `yaml:"max_inflight"`
	ID          string   `yaml:"id"`
	Provider    string   `yaml:"provider"`
	Protocols   []string `yaml:"protocols"`
	BaseURL     string   `yaml:"base_url"`
	Options     struct {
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
	PriceRef     string   `yaml:"pricing_ref"`
	Capabilities []string `yaml:"capabilities"`
	Channel      string   `yaml:"channel"`
	Model        string   `yaml:"upstream_model"`
}

type routeKey struct{ protocol, alias string }

type target struct {
	price                        Price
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
	prices, err := cfg.priceIndex()
	if err != nil {
		return nil, err
	}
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
			price, ok := prices[candidate.PriceRef]
			if !ok || price.Strategy == "anthropic_cache" && r.Protocol != messagesProtocol ||
				price.Strategy == "openai_cache" && r.Protocol == messagesProtocol {
				return nil, fmt.Errorf("route %s channel %s: incompatible or missing pricing_ref %q", r.Alias, ch.ID, candidate.PriceRef)
			}
			seen[ch.ID] = true
			route.targets = append(route.targets, target{
				channel: ch.ID, url: ch.BaseURL + suffix[r.Protocol], version: ch.Options.DefaultVersion,
				model: candidate.Model, enabled: ch.Enabled, price: price,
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
```

[回到 3.04 动手处](#w-3-4) · [运行本节](#check63)

</details>

<a id="f-3-5"></a>

#### 3.05　修改 `internal/gateway/ledger.go`

[回到动手处](#w-3-5) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

```go
package gateway

import "time"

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
```

[回到 3.05 动手处](#w-3-5) · [运行本节](#check63)

</details>

<a id="f-3-6"></a>

#### 3.06　修改 `internal/gateway/attempt.go`

[回到动手处](#w-3-6) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

```go
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"
)

// Only a proven pre-connection failure is returned to the candidate loop.
// All other paths finish the current logical request here.
func (s *Server) tryTarget(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, chosen target, ch *channelState, epoch uint64, record *Record) error {
	result := neutral
	var delay time.Duration
	defer func() { ch.release(epoch, result, delay, time.Now()) }()

	input.fields["model"], _ = json.Marshal(chosen.model)
	body, err := json.Marshal(input.fields)
	if err != nil {
		writeError(w, 500, "request_encoding", "could not build upstream JSON")
		return nil
	}
	var requested, acquired atomic.Bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { requested.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { acquired.Store(true) },
	}
	ctx, cancel := context.WithCancelCause(httptrace.WithClientTrace(ctx, trace))
	defer cancel(nil)
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, chosen.url, bytes.NewReader(body))
	if err != nil {
		writeError(w, 500, "invalid_upstream", "invalid upstream configuration")
		return nil
	}
	out.GetBody = nil
	out.Header.Set("Content-Type", "application/json")
	out.Header.Set("Accept-Encoding", "identity")
	out.Header.Set("Accept", "application/json")
	if input.stream {
		out.Header.Set("Accept", "text/event-stream")
	}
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

	record.Attempts = append(record.Attempts, Attempt{Number: len(record.Attempts) + 1,
		Channel: chosen.channel, Model: chosen.model, Price: chosen.price, Execution: "possibly_sent", Outcome: "failed"})
	a := &record.Attempts[len(record.Attempts)-1]
	obs := &observation{protocol: input.protocol, toolBytesLeft: maxObserveBytes}
	defer func() {
		a.Tokens = obs.billing.tokens
		a.CostStatus, a.Cost = a.Price.cost(obs.billing, input.protocol, a.Model, a.Execution, obs.skipped)
	}()
	resp, err := s.transport.RoundTrip(out)
	if err != nil {
		if requested.Load() && !acquired.Load() {
			a.Execution = "not_sent"
		}
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		if ctx.Err() == nil {
			result = failed
			if a.Execution == "not_sent" {
				return err
			}
		}
		writeTransportError(w, r, err)
		return nil
	}
	a.Execution, a.Status = "response_received", &resp.StatusCode
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result, delay = s.relayStatus(w, resp)
		return nil
	}
	src := &idleReader{Reader: resp.Body, idle: s.timeouts.Idle, cancel: cancel}
	var abort bool
	result, abort = s.relayPayload(w, r, ctx, input, resp, src, obs)
	if obs.Outcome() != "" {
		a.Outcome = obs.Outcome()
	} else if r.Context().Err() != nil {
		a.Outcome = "cancelled"
	}
	if abort {
		a.Outcome = "interrupted"
		if r.Context().Err() != nil {
			a.Outcome = "cancelled"
		}
		panic(http.ErrAbortHandler)
	}
	return nil
}
```

[回到 3.06 动手处](#w-3-6) · [运行本节](#check63)

</details>

<a id="f-3-7"></a>

#### 3.07　修改 `internal/gateway/proxy.go`

[回到动手处](#w-3-7) · [运行本节](#check63)

<details><summary>展开 06.3 的完整文件</summary>

```go
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	app := s.admission.apps[caller(r).appID]
	if reason := s.admission.enter(app); reason != "" {
		writeError(w, 429, reason, "too many active requests")
		return
	}
	defer s.admission.leave(app)
	input := s.readRequest(w, r)
	if input == nil {
		return
	}
	budget := s.timeouts.JSONTotal
	if input.stream {
		budget = s.timeouts.StreamTotal
	}
	ctx, cancel := context.WithDeadline(r.Context(), start.Add(budget))
	defer cancel()
	if err := ctx.Err(); err != nil {
		writeTransportError(w, r, err)
		return
	}
	if reason, wait := s.admission.begin(app); reason != "" {
		if wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(wait))
		}
		writeError(w, 429, reason, "model request limit reached")
		return
	}
	who := caller(r)
	rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
	w.Header().Set("X-Request-ID", rec.ID)
	defer func() {
		s.admission.end(app)
		log.Printf("request_id=%s attempts=%d", rec.ID, len(rec.Attempts))
		for _, a := range rec.Attempts {
			log.Printf("request_id=%s attempt=%d channel=%s execution=%s outcome=%s", rec.ID, a.Number, a.Channel, a.Execution, a.Outcome)
			tokens, err := json.Marshal(a.Tokens)
			if err != nil {
				log.Printf("encode token counts: %v", err)
				continue
			}
			log.Printf("request_id=%s attempt=%d tokens=%s", rec.ID, a.Number, tokens)
			cost := "unknown"
			if a.Cost != nil {
				cost = *a.Cost
			}
			log.Printf("request_id=%s attempt=%d price=%s status=%s cost=%s", rec.ID, a.Number, a.Price.ID, a.CostStatus, cost)
		}
	}()

	capacity := false
	var connectErr error
	for _, chosen := range input.route.targets {
		if ctx.Err() != nil || len(rec.Attempts) == s.maxAttempts {
			break
		}
		if !chosen.enabled || s.channelKeys[chosen.channel] == "" ||
			(input.protocol == messagesProtocol && input.version == "" && chosen.version == "") {
			continue
		}
		ch := s.channels[chosen.channel]
		epoch, reason := ch.acquire(time.Now())
		if reason != "" {
			capacity = capacity || reason == "channel_capacity"
			continue
		}
		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch, &rec)
		if connectErr == nil {
			return
		}
	}
	switch {
	case ctx.Err() != nil:
		writeTransportError(w, r, ctx.Err())
	case connectErr != nil:
		writeTransportError(w, r, connectErr)
	case capacity:
		writeError(w, 429, "channel_capacity", "eligible channels are at capacity")
	default:
		writeError(w, 503, "channel_unavailable", "no channel available for this model")
	}
}

func (s *Server) relayStatus(w http.ResponseWriter, resp *http.Response) (healthResult, time.Duration) {
	status := resp.StatusCode
	code, result := "invalid_request", neutral
	var delay time.Duration
	switch {
	case status < 400:
		status, code, result = 502, "upstream_protocol", failed
	case status == 401:
		status, code, result = 503, "upstream_auth", badCredential
	case status == 403:
		code = "upstream_permission_denied"
	case status == 429:
		code, result = "upstream_rate_limit", rateLimited
		var valid bool
		delay, valid = s.breaker.retryDelay(resp.Header.Get("Retry-After"), time.Now())
		if valid {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(delay.Seconds()))))
		}
	case status >= 500:
		code, result = "upstream_server", failed
	}
	writeError(w, status, code, "upstream rejected request")
	return result, delay
}

// abort is true when a committed response has to be truncated.
func (s *Server) relayPayload(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, resp *http.Response, src io.Reader, obs *observation) (result healthResult, abort bool) {
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	expected := "application/json"
	if input.stream {
		expected = "text/event-stream"
	}
	enc := resp.Header.Values("Content-Encoding")
	if mediaType != expected || len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		writeError(w, 502, "upstream_protocol", "unexpected upstream content type or encoding")
		return failed, false
	}
	deadline, _ := ctx.Deadline()
	out := &payloadWriter{ResponseWriter: w, timeout: s.timeouts.Write, total: deadline}
	if input.stream {
		out.Header().Set("Content-Type", mediaType)
		out.Header().Set("Cache-Control", "no-cache")
		out.Header().Set("X-Accel-Buffering", "no")
		out.WriteHeader(resp.StatusCode)
		if err := relaySSE(out, src, obs, maxEventBytes, maxStreamBytes, maxObserveBytes); err != nil {
			log.Printf("protocol=%s stream ended: %v", input.protocol, err)
			if out.err != nil || r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, true
			}
			return failed, true
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(src, maxResponseBytes+1))
		if err != nil {
			writeTransportError(w, r, err)
			if r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, false
			}
			return failed, false
		}
		if len(body) > maxResponseBytes {
			writeError(w, 502, "response_too_large", "upstream JSON exceeds 16 MiB")
			return failed, false
		}
		if err := obs.JSON(body); err != nil {
			writeError(w, 502, "upstream_protocol", "invalid upstream JSON or terminal state")
			return failed, false
		}
		out.Header().Set("Content-Type", mediaType)
		out.WriteHeader(resp.StatusCode)
		if _, err := out.Write(body); err != nil || out.FlushError() != nil {
			return neutral, true
		}
	}
	log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
	switch obs.Outcome() {
	case "completed", "incomplete":
		return healthy, false
	default:
		return neutral, false
	}
}

func writeTransportError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	var ne net.Error
	if errors.Is(err, errUpstreamIdle) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
		writeError(w, 504, "upstream_timeout", "upstream timed out")
		return
	}
	writeError(w, 502, "upstream_unavailable", "could not complete upstream request")
}
```

[回到 3.07 动手处](#w-3-7) · [运行本节](#check63)

</details>

<a id="files64"></a>

### 06.4　等两次尝试都结束，再开事务

[回到本节](#s64)

<a id="f-4-1"></a>

#### 4.01　新增 `migrations/001_practice_usage.sql`

[回到动手处](#w-4-1) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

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

[回到 4.01 动手处](#w-4-1) · [运行本节](#check64)

</details>

<a id="f-4-2"></a>

#### 4.02　修改 `go.mod`

[回到动手处](#w-4-2) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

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

[回到 4.02 动手处](#w-4-2) · [运行本节](#check64)

</details>

<a id="f-4-3"></a>

#### 4.03　修改 `internal/gateway/ledger.go`

[回到动手处](#w-4-3) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

```go
package gateway

import (
	"context"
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
```

[回到 4.03 动手处](#w-4-3) · [运行本节](#check64)

</details>

<a id="f-4-4"></a>

#### 4.04　修改 `internal/gateway/server.go`

[回到动手处](#w-4-4) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

```go
package gateway

import (
	"errors"
	"maps"
	"net/http"
	"slices"
)

const chatPath = "/v1/chat/completions"

type Server struct {
	ledger      Ledger
	routes      routeIndex
	admission   *admission
	channels    map[string]*channelState
	transport   *http.Transport
	timeouts    Timeouts
	breaker     BreakerPolicy
	maxAttempts int
	credentials []credential
	channelKeys map[string]string
}

func NewServer(cfg *Config, ledger Ledger) (*Server, error) {
	if ledger == nil {
		return nil, errors.New("usage ledger is required")
	}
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
	channels := make(map[string]*channelState)
	for _, ch := range cfg.Channels {
		channels[ch.ID] = &channelState{capacity: ch.MaxInflight, policy: cfg.Breaker}
	}
	return &Server{
		ledger:      ledger,
		routes:      routes,
		credentials: credentials,
		channelKeys: channelKeys,
		admission:   newAdmission(cfg),
		channels:    channels,
		transport:   newTransport(cfg.Timeouts),
		timeouts:    cfg.Timeouts,
		breaker:     cfg.Breaker,
		maxAttempts: cfg.Retry.MaxAttempts,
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

[回到 4.04 动手处](#w-4-4) · [运行本节](#check64)

</details>

<a id="f-4-5"></a>

#### 4.05　修改 `cmd/gateway/main.go`

[回到动手处](#w-4-5) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

```go
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"go_gateway/internal/gateway"
)

func main() {
	configPath := flag.String("config", "config.example.yaml", "path to gateway YAML")
	flag.Parse()
	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	ledger, err := gateway.OpenStore(ctx, os.Getenv("PRACTICE_DATABASE_URL"))
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	defer ledger.Close()
	app, err := gateway.NewServer(cfg, ledger)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           app.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       cfg.Timeouts.RequestBody,
	}
	log.Printf("gateway listening on %s", server.Addr)
	log.Fatal(server.ListenAndServe())
}
```

[回到 4.05 动手处](#w-4-5) · [运行本节](#check64)

</details>

<a id="f-4-6"></a>

#### 4.06　修改 `internal/gateway/proxy.go`

[回到动手处](#w-4-6) · [运行本节](#check64)

<details><summary>展开 06.4 的完整文件</summary>

```go
package gateway

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxResponseBytes = 16 << 20

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	app := s.admission.apps[caller(r).appID]
	if reason := s.admission.enter(app); reason != "" {
		writeError(w, 429, reason, "too many active requests")
		return
	}
	defer s.admission.leave(app)
	input := s.readRequest(w, r)
	if input == nil {
		return
	}
	budget := s.timeouts.JSONTotal
	if input.stream {
		budget = s.timeouts.StreamTotal
	}
	ctx, cancel := context.WithDeadline(r.Context(), start.Add(budget))
	defer cancel()
	if err := ctx.Err(); err != nil {
		writeTransportError(w, r, err)
		return
	}
	if reason, wait := s.admission.begin(app); reason != "" {
		if wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(wait))
		}
		writeError(w, 429, reason, "model request limit reached")
		return
	}
	who := caller(r)
	rec := Record{ID: rand.Text(), App: who.appID, Key: who.keyID, Protocol: input.protocol, Alias: input.alias, Started: start}
	w.Header().Set("X-Request-ID", rec.ID)
	defer func() {
		s.admission.end(app)
		persist, stop := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		defer stop()
		if err := s.ledger.Save(persist, rec); err != nil {
			log.Printf("usage_persist_failed request_id=%s application=%s attempts=%d: %v", rec.ID, rec.App, len(rec.Attempts), err)
		}
	}()

	capacity := false
	var connectErr error
	for _, chosen := range input.route.targets {
		if ctx.Err() != nil || len(rec.Attempts) == s.maxAttempts {
			break
		}
		if !chosen.enabled || s.channelKeys[chosen.channel] == "" ||
			(input.protocol == messagesProtocol && input.version == "" && chosen.version == "") {
			continue
		}
		ch := s.channels[chosen.channel]
		epoch, reason := ch.acquire(time.Now())
		if reason != "" {
			capacity = capacity || reason == "channel_capacity"
			continue
		}
		connectErr = s.tryTarget(w, r, ctx, input, chosen, ch, epoch, &rec)
		if connectErr == nil {
			return
		}
	}
	switch {
	case ctx.Err() != nil:
		writeTransportError(w, r, ctx.Err())
	case connectErr != nil:
		writeTransportError(w, r, connectErr)
	case capacity:
		writeError(w, 429, "channel_capacity", "eligible channels are at capacity")
	default:
		writeError(w, 503, "channel_unavailable", "no channel available for this model")
	}
}

func (s *Server) relayStatus(w http.ResponseWriter, resp *http.Response) (healthResult, time.Duration) {
	status := resp.StatusCode
	code, result := "invalid_request", neutral
	var delay time.Duration
	switch {
	case status < 400:
		status, code, result = 502, "upstream_protocol", failed
	case status == 401:
		status, code, result = 503, "upstream_auth", badCredential
	case status == 403:
		code = "upstream_permission_denied"
	case status == 429:
		code, result = "upstream_rate_limit", rateLimited
		var valid bool
		delay, valid = s.breaker.retryDelay(resp.Header.Get("Retry-After"), time.Now())
		if valid {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(delay.Seconds()))))
		}
	case status >= 500:
		code, result = "upstream_server", failed
	}
	writeError(w, status, code, "upstream rejected request")
	return result, delay
}

// abort is true when a committed response has to be truncated.
func (s *Server) relayPayload(w http.ResponseWriter, r *http.Request, ctx context.Context,
	input *generationRequest, resp *http.Response, src io.Reader, obs *observation) (result healthResult, abort bool) {
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	expected := "application/json"
	if input.stream {
		expected = "text/event-stream"
	}
	enc := resp.Header.Values("Content-Encoding")
	if mediaType != expected || len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		writeError(w, 502, "upstream_protocol", "unexpected upstream content type or encoding")
		return failed, false
	}
	deadline, _ := ctx.Deadline()
	out := &payloadWriter{ResponseWriter: w, timeout: s.timeouts.Write, total: deadline}
	if input.stream {
		out.Header().Set("Content-Type", mediaType)
		out.Header().Set("Cache-Control", "no-cache")
		out.Header().Set("X-Accel-Buffering", "no")
		out.WriteHeader(resp.StatusCode)
		if err := relaySSE(out, src, obs, maxEventBytes, maxStreamBytes, maxObserveBytes); err != nil {
			log.Printf("protocol=%s stream ended: %v", input.protocol, err)
			if out.err != nil || r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, true
			}
			return failed, true
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(src, maxResponseBytes+1))
		if err != nil {
			writeTransportError(w, r, err)
			if r.Context().Err() != nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return neutral, false
			}
			return failed, false
		}
		if len(body) > maxResponseBytes {
			writeError(w, 502, "response_too_large", "upstream JSON exceeds 16 MiB")
			return failed, false
		}
		if err := obs.JSON(body); err != nil {
			writeError(w, 502, "upstream_protocol", "invalid upstream JSON or terminal state")
			return failed, false
		}
		out.Header().Set("Content-Type", mediaType)
		out.WriteHeader(resp.StatusCode)
		if _, err := out.Write(body); err != nil || out.FlushError() != nil {
			return neutral, true
		}
	}
	log.Printf("protocol=%s outcome=%s", input.protocol, obs.Outcome())
	switch obs.Outcome() {
	case "completed", "incomplete":
		return healthy, false
	default:
		return neutral, false
	}
}

func writeTransportError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	var ne net.Error
	if errors.Is(err, errUpstreamIdle) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
		writeError(w, 504, "upstream_timeout", "upstream timed out")
		return
	}
	writeError(w, 502, "upstream_unavailable", "could not complete upstream request")
}
```

[回到 4.06 动手处](#w-4-6) · [运行本节](#check64)

</details>

<a id="files65"></a>

### 06.5　用另一个 HTTP 请求查回这一笔

[回到本节](#s65)

<a id="f-5-1"></a>

#### 5.01　修改 `internal/gateway/ledger.go`

[回到动手处](#w-5-1) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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

[回到 5.01 动手处](#w-5-1) · [运行本节](#check65)

</details>

<a id="f-5-2"></a>

#### 5.02　新增 `internal/gateway/usage_http.go`

[回到动手处](#w-5-2) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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

[回到 5.02 动手处](#w-5-2) · [运行本节](#check65)

</details>

<a id="f-5-3"></a>

#### 5.03　修改 `internal/gateway/server.go`

[回到动手处](#w-5-3) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

```go
package gateway

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
)

const chatPath = "/v1/chat/completions"

type Server struct {
	ledger      Ledger
	routes      routeIndex
	admission   *admission
	channels    map[string]*channelState
	transport   *http.Transport
	timeouts    Timeouts
	breaker     BreakerPolicy
	maxAttempts int
	credentials []credential
	channelKeys map[string]string
}

func NewServer(cfg *Config, ledger Ledger) (*Server, error) {
	if ledger == nil {
		return nil, errors.New("usage ledger is required")
	}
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
	channels := make(map[string]*channelState)
	for _, ch := range cfg.Channels {
		channels[ch.ID] = &channelState{capacity: ch.MaxInflight, policy: cfg.Breaker}
	}
	return &Server{
		ledger:      ledger,
		routes:      routes,
		credentials: credentials,
		channelKeys: channelKeys,
		admission:   newAdmission(cfg),
		channels:    channels,
		transport:   newTransport(cfg.Timeouts),
		timeouts:    cfg.Timeouts,
		breaker:     cfg.Breaker,
		maxAttempts: cfg.Retry.MaxAttempts,
	}, nil
}

func (s *Server) Handler() http.Handler {
	generate := s.requireScope("inference:invoke", http.HandlerFunc(s.generate))
	usage := s.requireScope("usage:read", http.HandlerFunc(s.readUsage))
	models := s.requireScope("inference:invoke", http.HandlerFunc(s.listModels))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/messages" {
			w = &messagesWriter{w}
		}
		if r.URL.Path == "/gateway/v1/usage" || strings.HasPrefix(r.URL.Path, requestPrefix) {
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				writeError(w, 405, "method_not_allowed", "use GET")
				return
			}
			usage.ServeHTTP(w, r)
			return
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

[回到 5.03 动手处](#w-5-3) · [运行本节](#check65)

</details>

<a id="f-5-4"></a>

#### 5.04　修改 `internal/gateway/auth_test.go`

[回到动手处](#w-5-4) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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
	s, err := NewServer(cfg, &testLedger{})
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
	s, err := NewServer(cfg, &testLedger{})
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
			if _, err := NewServer(cfg, &testLedger{}); err == nil {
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

[回到 5.04 动手处](#w-5-4) · [运行本节](#check65)

</details>

<a id="f-5-5"></a>

#### 5.05　修改 `internal/gateway/routing_test.go`

[回到动手处](#w-5-5) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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
		{"connect-failure", "general-chat", "stop-a", 200, 0, 1, "mock-b-general"},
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
			if _, err := NewServer(cfg, &testLedger{}); err == nil {
				t.Fatal("expected startup failure")
			}
		})
	}
}
```

[回到 5.05 动手处](#w-5-5) · [运行本节](#check65)

</details>

<a id="f-5-6"></a>

#### 5.06　新增 `internal/gateway/billing_test.go`

[回到动手处](#w-5-6) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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

[回到 5.06 动手处](#w-5-6) · [运行本节](#check65)

</details>

<a id="f-5-7"></a>

#### 5.07　新增 `examples/check_usage.py`

[回到动手处](#w-5-7) · [运行本节](#check65)

<details><summary>展开 06.5 的完整文件</summary>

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

[回到 5.07 动手处](#w-5-7) · [运行本节](#check65)

</details>
