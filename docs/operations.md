# 部署与运维

## 启动与升级

宿主机原生配置使用 config.example.yaml，默认监听 127.0.0.1:8080。Compose 使用 config.container.yaml，容器内监听 :8080，宿主发布 127.0.0.1:8080。修改容器配置中的占位模型，并按部署环境注入应用、运维、上游和数据库环境变量。若增加应用或渠道，Compose 的 environment 也要增加相应变量。数据库地址应能从容器访问。

```sh
export GATEWAY_IMAGE=go-gateway:universal-local
docker build -t "$GATEWAY_IMAGE" .
docker compose config -q
docker compose run --rm gateway check -config /app/config.yaml
docker compose run --rm gateway migrate -config /app/config.yaml
docker compose run --rm gateway check -env -config /app/config.yaml
docker compose up -d --no-build
```

运行用户 UID 为 10001。配置只读挂载，镜像包含 CA 和网关二进制。默认 Compose 无 OAuth 卷。跨主机访问应经过 HTTPS 入口，按路由 total 调整代理超时并关闭 SSE 响应缓冲。部署前保存 YAML、镜像 digest 与数据库备份，记录配置 SHA-256。镜像默认将编译输入摘要写入启动日志的 build_version，也可在构建时传入 GATEWAY_BUILD_VERSION。

## 健康和信号

| 信号 | 含义及操作 |
| --- | --- |
| /healthz | 进程可响应。无需凭证。 |
| /readyz | 运维 Key 可读取本地渠道和 drain 状态。满载会拒绝单个请求。暂时 DB 断开时可继续生成，statistics_degraded 会反映已探测的故障。 |
| gateway_inflight、gateway_active_handlers、gateway_channel_inflight | 分别观察模型调用、含持久化收尾的 Handler、各渠道占用。 |
| gateway_attempt_outcomes_total、gateway_requests_total | 分别观察渠道尝试与逻辑请求。可与输出延时、429 和渠道冷却对照。 |
| gateway_unknown_usage_total、gateway_unknown_cost_total | 识别供应商 usage 缺失、价格适用条件不足等情况。 |
| gateway_usage_persist_failed_total | 按 request_id 检索 usage_persist_failed 结构化日志并核对数据库。 |

Prometheus 规则示例见 [alerts.yaml](alerts.yaml)。示例阈值需要根据实际流量校准。日志与指标不含完整提示、生成正文、原始工具参数或 Key。计数和固定 60 秒 RPM 窗口随进程重启重置。

启动时查到 schema 不兼容会报错；运行中收到明确的表或列错误会停止接受新的生成。修复迁移后重启。网络故障导致的查询失败返回 503 或超时 504。请求详情和汇总分别记录查询健康状态；发生故障的那类查询成功后，才清除对应的降级标记。模型输出成功但写库失败时，客户端仍收到本次生成；后续查询只统计保存成功的记录。

## 停止与回滚

1. 发送 SIGTERM，服务先进入 drain，再等待已登记的 Handler。默认 30 秒后取消超时模型请求并关闭连接，随后给持久化收尾留下独立预算。Compose 的 stop_grace_period 为 40 秒。
2. 回滚前确认旧镜像支持应用隔离、配置 v2 和已升级 schema。恢复该镜像及配套 YAML，保留数据库和持久卷，执行 `docker compose up -d --no-build --force-recreate gateway`。
3. 检查凭证隔离、正常 JSON/SSE、已存在 run 的读取和跨应用 404。历史成本沿用原快照。
4. 若只有旧单 Key 镜像可用，先关闭多应用入口，撤下其他应用的所有访问路径，再恢复经确认的单应用配置。共享入口仍开放时保持停机。单实例更新需要维护窗口。

## 统计补录

1. 从 usage_persist_failed 取得原 request_id、application_id、key_id、attempt_no、价格快照和执行结果。确认提交结果不明时先查父表及所有子行。
2. 对比原始身份、金额与快照。已存在的完整记录保留；确实缺失时，按 store.Save 的列映射，在一个事务内补入父子记录，保留 NULL 与原时间。
3. 唯一键冲突会回滚整个写入。仅累加 attempt 金额，按币种分别展示。SIGKILL、OOM 或日志丢失可能造成永久缺口。

## 可选 Codex

只有配置了 provider=codex 的渠道才使用 login。凭证类型为 oauth，credentials.file 指向仅服务 UID 可访问的 JSON 文件，渠道 base_url 固定为 https://chatgpt.com/backend-api。显式挂载持久化凭证目录，目录权限 0700，文件 0600。

登录等待设备授权期间，网关可以继续使用原凭证。拿到授权码后，登录与刷新使用同一把文件锁完成令牌交换和凭证保存。刷新前写持久标记。若刷新结果未知、旧凭证被明确拒绝，或刷新已接受但新凭证未能保存，标记会阻止再次使用旧 token。若发生保存错误，先恢复卷权限和剩余空间。恢复时在同一卷上执行 `gateway login -config config.yaml -channel CHANNEL_ID`。登录成功后会保存新凭证并清除标记，运行中的网关会在下一次请求时读取新凭证。保留锁文件。授权和续期依赖实际账号，标准 API Key 渠道可独立运行。
