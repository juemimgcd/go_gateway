# 协议与渠道兼容矩阵

本表区分 SDK 经真实回环 HTTP 连接网关的契约验证，以及实际供应商账号的验证。示例价目均为 unpriced。

| 入口 | 本地证据 | 真实渠道 |
| --- | --- | --- |
| Chat Completions | Python OpenAI 1.109.1 的 JSON/SSE 函数调用及结果回传；TypeScript OpenAI 5.23.2 的 JSON/SSE 和 AbortSignal；原生单 choice 终态 | NOT RUN |
| Responses | Python OpenAI 1.109.1 的 JSON/SSE、完整内联 function_call 与 function_call_output，自动 store:false；可选推理历史独立 Go 用例 | NOT RUN |
| Anthropic Messages | Python Anthropic 0.69.0，2023-06-01；JSON/SSE，两项客户端工具、分片参数、逐项 tool_use_id 和缓存用量 | NOT RUN |
| 模型目录 | OpenAI list 形状，按应用和 Key 交集过滤 Chat/Responses 别名 | 本地权限测试 PASS |
| Codex OAuth | 可选 Responses 适配；临时凭证、模拟刷新、终态规范化与有界聚合 | 默认关闭，真实账号 NOT APPLICABLE |

Messages 本轮固定使用 2023-06-01。客户端省略版本头时，网关只选择配置了默认版本的已启用候选，并使用实际转发渠道的默认版本。配置和 SDK 示例都显式限定版本；其他版本和 Beta Header 在调用上游前拒绝。2026-10-21 是另一版本，需要单独验收其报文和用量差异。[Anthropic 版本说明](https://platform.claude.com/docs/en/api/versioning)

OpenAI-compatible 渠道使用含版本前缀的 base_url，以 /responses 或 /chat/completions 拼接。Anthropic 渠道配置 origin，可带代理前缀，网关追加 /v1/messages。候选模型与价格可以不同，管理员应核对每个实际 binding。配置示例没有承诺真实模型名称或服务等级。

Chat 限 n=1。Responses 拒绝 store:true、后台执行和非空的远程历史引用。Files、Embeddings、图像、托管搜索、远程 MCP、WebSocket、响应查询/取消和 Messages count_tokens 在本版本之外。客户端需支持修改服务地址。依赖 Anthropic Models 或 token counting 的客户端目前受限。

Codex 渠道使用 subscription 价目。需要传递加密推理历史的 Codex 客户端（包括 Theta 集成）应在路由和候选中声明 reasoning_passthrough。Codex 供应商取消生成时，对外返回 failed 终态，内部调用记录保留 cancelled。

可选能力由路由及每个候选同时声明。reasoning_passthrough 限单候选，防止跨凭证域回传签名或密文。structured_output 仅在显式声明的 Chat/Responses 路由开放。上游对 Schema、推理参数、上下文容量及供应商自有扩展的具体限制仍由账号和模型决定。候选可以通过 max_output_tokens 声明已知输出上限。请求显式指定的上限超过某一候选时会跳过该候选，全部候选不满足时在调用上游前返回 400。网关未内置精确 tokenizer。

普通扩展按入口白名单原样转发。例如三种入口接受 metadata，Chat 与 Responses 接受 user，Chat 接受 stream_options，Messages 接受 stop_sequences。top_p、temperature 等参数按入口校验，上游仍可能因模型限制返回原生参数错误。完整顶层白名单见 internal/gateway/protocol.go 的 validateFields。函数输入和输出、Schema 以及业务 metadata 内部的键名按业务数据保留。上游原生成功响应中的模型名、调用 ID 和 SSE 顺序保留。
