# 客户端接入

配置本机或部署环境提供的 origin、应用 Key 和公开别名。上游 Key 仅由网关加载。OpenAI SDK 的 base URL 包含 /v1；Anthropic SDK 使用 origin 并自行追加 /v1/messages。示例使用配置文件中的三个公开别名，可通过 CHAT_MODEL、RESPONSES_MODEL 和 MESSAGES_MODEL 覆盖。

```sh
export GATEWAY_ORIGIN=http://127.0.0.1:8080
# 在当前环境中提供 DEMO_GATEWAY_KEY
uv sync --project examples/python --locked --python 3.13
uv run --project examples/python --locked python examples/python/openai_client.py
uv run --project examples/python --locked python examples/python/messages_client.py
npm ci --prefix examples/typescript
npm start --prefix examples/typescript
sh examples/http.sh
```

这些命令连接环境指定的网关，实际渠道可能产生费用。纯 HTTP 示例不带 run ID。带 run 的调用在请求选项里设置 X-Run-ID；同一应用的多个 Key 可以查询该应用已保存的同名任务。字段长度为 1 至 128 字符，可用 ASCII 字母、数字、点、下划线、冒号、连字符。复用 run ID 会产生新的调用。

Python 示例在本地执行有限的示例工具。Chat 保留 assistant 消息及每个 tool_call_id。Responses 回传完整 output items 后用 call_id 添加函数结果。Messages 保留所有内容块并使用 tool_use_id 逐项回传。只有模型完整返回工具请求后才执行工具。应用负责检查工具名称、参数和权限。含加密或签名推理项的模型需要配置已验收的单候选路由。在 Responses 路由和候选都启用 `reasoning_passthrough` 后，设置 `RESPONSES_REASONING=1` 运行 Python 示例；示例会显式请求 `reasoning.encrypted_content`，并在下一轮回传加密推理项。

SDK 示例将重试设为零、超时设为 200 秒，对应默认路由 180 秒。外部客户端可有其他重试策略，每个新 HTTP 调用单独计量。TypeScript 示例响应 SIGINT；`npm start --prefix examples/typescript -- --cancel` 在第一个 SSE 增量后主动取消，适合接入验证。

原生错误示例可在任意本地 Messages 路由上复核。带未验收版本的请求返回 HTTP 400 和顶层 type=error。返回头 X-Request-ID 可用于关联诊断。

```sh
curl -i "$GATEWAY_ORIGIN/v1/messages" -H "x-api-key: $DEMO_GATEWAY_KEY" \
  -H 'anthropic-version: unsupported' -H 'Content-Type: application/json' \
  -d '{"model":"claude-text","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}'
```

可选的 integrations/theta.patch 对应历史 Theta 基线 4f145a7a22b87b41fd47506195b8ba83e4bea612；历史验证见 docs/history/single-application-validation.md。标准接口不依赖补丁。
