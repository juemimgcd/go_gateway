# Go Gateway

多个应用共用的单实例模型 API 网关。客户端配置网关地址、应用 Key 和公开模型别名，即可通过 Chat Completions、Responses 或 Anthropic Messages 调用对应协议的渠道。客户端执行函数工具并回传完整历史。

当前交付为通用网关预览。固定版本 SDK、模拟供应商、PostgreSQL 和容器的验证结果见[验收记录](docs/validation.md)。真实渠道的模型权限、工具闭环及其版本组合仍待验收。

## 快速启动

需要 Go 1.26 或更高版本和一个专用 PostgreSQL 数据库。示例中的三个上游模型名都是占位符。将使用的候选替换成账号实际可调用的模型，未用的渠道可保留空凭证。

```sh
cp config.example.yaml config.yaml
go build -o bin/gateway ./cmd/gateway
bin/gateway check -config config.yaml
```

部署环境提供独立的 `DEMO_GATEWAY_KEY`、`GATEWAY_ADMIN_READ_KEY`、`GATEWAY_DATABASE_URL`。为需要启用的渠道提供 `OPENAI_UPSTREAM_KEY` 或 `ANTHROPIC_UPSTREAM_KEY`。应用 Key 和运维 Key 须与上游凭证分开。迁移目标库后启动服务。

```sh
bin/gateway migrate -config config.yaml
bin/gateway check -env -config config.yaml
bin/gateway serve -config config.yaml
```

```sh
export GATEWAY_ORIGIN=http://127.0.0.1:8080
curl -fsS "$GATEWAY_ORIGIN/v1/models" -H "Authorization: Bearer $DEMO_GATEWAY_KEY"
curl -fsS "$GATEWAY_ORIGIN/readyz" -H "Authorization: Bearer $GATEWAY_ADMIN_READ_KEY"
```

`check` 检查 YAML 结构和引用。加 `-env` 检查凭证、数据库 schema 和本地路由就绪状态。两者都不会生成模型请求。配置变更重启生效。

## 接口

| 方法和路径 | 必要凭证 |
| --- | --- |
| POST /v1/chat/completions、/v1/responses、/v1/messages | 应用 Key，含 inference:invoke 和模型权限 |
| GET /v1/models | 同一模型权限交集，列出 OpenAI 协议别名 |
| GET /gateway/v1/usage、/gateway/v1/requests/{id}、/gateway/v1/runs/{run}/usage | 应用 Key，含 usage:read |
| GET /internal/usage、/internal/requests/{id}、/internal/runs/{run}/usage | 运维 Key，run 查询需指定 application_id |
| GET /readyz、/metrics | 运维 Key |
| GET /healthz | 公开存活检查 |

## 项目入口

- [配置、权限、转发与计量设计](docs/design.md)
- [协议和 SDK 兼容矩阵](docs/compatibility.md)
- [SDK、纯 HTTP、工具和取消示例](docs/integration.md)
- [旧配置与历史数据迁移](docs/migration-v2.md)
- [容器、统计降级和兼容回滚](docs/operations.md)
- [验证命令、实测结果及发布门槛](docs/validation.md)
