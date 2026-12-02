# A0：Theta 接入契约

核对日期：2026-12-02。用户指定客户端 `/Users/jquery/ts_files/Theta`，首个上游选择 **OpenAI Codex OAuth**，并明确要求先写好登录代码，不要求用户现在登录。其他供应商采用 API Key。

## 读取到的客户端事实

- Theta commit：`4f145a7a22b87b41fd47506195b8ba83e4bea612`；`package.json` 使用 Bun 1.4.5、`@langchain/openai` 1.6.2、`@earendil-works/pi-ai` 和 pi-coding-agent 1.5.2。
- `src/models/openai-model.ts` 原环境模式固定 Chat Completions，`maxRetries:0`、60 秒超时、传递 AbortSignal，支持普通和流式工具调用。
- `src/models/catalog-model.ts` 使用 pi，设置 `maxRetries:0`，但未固定 transport。安装依赖的 Codex 适配器默认为 auto，会走 WebSocket，并存在独立的恢复/回退分支。
- Codex 适配器请求 `https://chatgpt.com/backend-api/codex/responses`，上游 `stream=true`、`store=false`；需要 Bearer access token、chatgpt-account-id、OpenAI-Beta 等 Header。
- Theta 代理循环在普通模式也可以接收聚合后的模型消息。工具执行和工具结果回传由原来的 Agent 循环处理。
- 截至检查时没有默认 Codex 登录记录。本次没有读取或复制现有账号的 token 值，没有执行登录或真实模型请求。

## 已实现的接入选择

1. Go 网关独立执行设备码授权、令牌交换、持久化与刷新，沿用相同 Codex OAuth 协议和账号类型，不共享 Theta 凭据文件。
2. Theta 补丁显式增加网关环境变量路径，使用现有 LangChain Responses 客户端。服务 Key 不伪装成 JWT，也不会传到供应商。
3. HTTP/SSE 原生 Responses；不启用 WebSocket，不跨协议翻译成 Chat Completions。非流式仅收集 Responses 的终态对象。
4. 客户端请求中保留工具调用、工具结果、reasoning.encrypted_content。结构化输出暂不开启；无内置收费工具。真实工具闭环仍待供应商验收。
5. 客户端 60 秒、网关默认 55 秒总超时；请求取消向上游传播。任务剩余预算由 Theta 的 AbortSignal 表达，未增加新的任务调度层。
6. 示例模型来自本地依赖目录，不是用户账号可用性确认。订阅模式只记录 Token，费用保持 unknown。没有假设订阅按 API 单价结算。

## 协议实现参考

设备码协议和刷新实现依据本次读取的本地安装源码：

- `Theta/node_modules/@earendil-works/pi-ai/dist/auth/oauth/openai-codex.js`
- `Theta/node_modules/@earendil-works/pi-ai/dist/auth/oauth/device-code.js`
- `Theta/node_modules/@earendil-works/pi-ai/dist/api/openai-codex-responses.js`
- `Theta/node_modules/@langchain/openai/dist/chat_models/responses.js`

这些是版本相关的实现证据，不是接口永久稳定性的承诺。升级依赖或供应商协议后重新核对。

HTTP 转发与 deadline 语义参考 [Go ReverseProxy](https://pkg.go.dev/net/http/httputil#ReverseProxy)、[Go HTTP](https://pkg.go.dev/net/http#ResponseController.SetWriteDeadline)；存储使用 [pgxpool](https://pkg.go.dev/github.com/jackc/pgx/v5/pgxpool)。
