# 部署、更新与故障处理

## Docker 单实例

1. 复制配置为 `config.yaml`，在容器部署的配置中将 `server.listen` 改为 `:8080`。宿主机 Compose 仍只发布到 `127.0.0.1`。需要内网其他主机接入时明确配置绑定地址和入口访问控制。
2. 设置 `GATEWAY_API_KEY`、`GATEWAY_READ_KEY`、`DATABASE_URL`。数据库在宿主机时，Docker Desktop 使用 `host.docker.internal`；不要把容器里的 localhost 当成宿主机。
3. 构建并保留具体版本标签，例如：

```sh
export GATEWAY_IMAGE=go-gateway:2026-12-02
docker compose build
docker compose run --rm gateway check -config /app/config.yaml
docker compose run --rm gateway migrate
```

4. 准备使用真实账号时执行一次登录，然后启动：

```sh
docker compose run --rm gateway login -config /app/config.yaml -channel codex
docker compose up -d
docker compose logs --tail 50 gateway
```

Compose 使用独立命名卷 `oauth-data` 保存 OAuth 文件，由镜像中的 UID 10001 用户写入；避免主机绑定目录的 UID 冲突。登录和服务容器共享该卷。不要执行 `docker compose down -v`，除非明确要删除登录凭据。原 Theta 账号文件不挂载进容器。

示例 Compose 只包含网关，沿用现有 PostgreSQL；不会启动或修改用户其他项目的数据库。OAuth/API Key 均不放入 Git 或镜像。镜像非 root 运行，日志按 10 MiB × 5 个文件轮转。

## 更新与回滚

默认使用维护窗口，单实例不承诺无损发布。

1. 保存当前配置、应用镜像标签/摘要；凭据存储单独保留，不放进配置备份或版本库。
2. 用新程序运行 `gateway check -config NEW_CONFIG`，确认新模型、渠道和价格。该检查不证明账号可用。
3. 对数据库迁移进行备份与兼容性检查。当前只有全新工程的 `001_usage.sql`，重复执行安全；不包含对其他已有表结构的自动改造，也没有删除历史记录的 down migration。
4. 停止旧容器，替换配置和 `GATEWAY_IMAGE` 后启动。`SIGTERM` 先关闭就绪状态，停止接收新调用，等待默认 30 秒；到期取消余下模型请求，再等待每条记录最多 3 秒的统计收尾。Compose 默认 40 秒停止宽限应随这些配置同步调整。
5. 检查 `/healthz`、鉴权后的 `/readyz`、日志、一次普通模型请求、一次 SSE 和工具调用闭环。
6. 回滚时停止新版本，恢复上一配置和镜像，保留兼容数据库结构与 OAuth 卷。配置版本是 YAML 内容的 SHA-256，日志和每条请求都可追溯。

本次只演练了本地进程启动、SIGTERM 停止、配置检查、迁移与 Docker 构建；新旧正式镜像切换和真实长流排空未演练。

## 常见故障

| 现象 | 检查与处理 |
| --- | --- |
| `/healthz` 正常但 `/readyz` 返回 503 | 检查凭据文件是否存在、渠道是否启用、渠道是否被 401/403 停用或正在冷却；登录/修复凭据后重启。ready 不执行真实供应商探测。 |
| 模型请求 401 | 使用网关服务 Key，不是只读 Key，也不是供应商 access token。 |
| `upstream_request_failed` | 按响应头 X-Request-ID 找日志。日志保留网络错误或 OAuth 状态码、错误码和供应商请求 ID，不记录原始 OAuth 响应。 |
| OAuth 设备码未启用、超时、被拒绝 | 登录命令返回供应商错误或超时。按照账号设置启用设备码授权，再重新运行 login；当前未实现浏览器回调登录方式。 |
| OAuth 刷新失败 | 不重放模型请求。凭据暂时不可读、刷新网络故障或等待锁时取消后，后续调用会重新获取凭据。令牌端点明确拒绝凭据时，根据日志错误码重新 login 并重启已停用的渠道。 |
| HTTP 200 但记录 interrupted | 输出可能在上游断流、总时长、下游写阻塞或客户端取消时中断。禁止将另一次生成接到已有输出后面。 |
| `usage_persist_failed` | 数据库不可用或表结构不匹配。日志的 record 包含补录所需字段；修复连接/迁移后按 request_id 排查缺失，人工补录时同时写入父请求和 attempts，避免重复。 |
| Token/费用为空 | 缺少供应商 usage/缓存明细，或订阅模式无可验证账单。空值不等于零。 |
| 429 | 区分网关入口限额和上游限流。上游 Retry-After 用于渠道冷却，不自动重放这次请求。 |
| 长流卡住 | 检查 `stream_idle`、`downstream_write`、`total`；若有 Nginx，关闭该路径的响应缓冲。 |

`SIGKILL`、OOM 和宿主机故障可能在最终统计记录或失败日志产生前终止进程；这属于当前结束后写库模式的边界。没有后台补偿队列，不承诺财务级完整性。

## 尚未完成的运行验收

真实 OAuth/续期、真实模型工具闭环、慢客户端、超长事件、取消与上游请求计数、熔断半开和受限重试、长期资源观察、跨版本回滚仍需实际验证。不要根据本地编译和启动检查给网关承诺吞吐量或可用性指标。
