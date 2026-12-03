# 从单应用配置迁移

先保存旧 YAML、镜像摘要及数据库备份。为原服务选一个永久的 application_id，并核对过去使用该服务 Key 的实际主体。旧 Key 曾由多人或多个服务共用时，历史所有权需要独立证据。

## 转换配置

在网关仓库中执行以下命令。选择新的输出路径，保留原文件。

```sh
go build -o bin/gateway ./cmd/gateway
bin/gateway convert-config -config config.old.yaml -application legacy-service > config.v2.yaml
bin/gateway check -config config.v2.yaml
```

仍处于 Key 轮换期时，给 convert-config 增加 `-previous-key`。转换器只读取 YAML，输出环境变量引用。旧 GATEWAY_API_KEY 归入一个显式应用并仅获 inference:invoke。旧 GATEWAY_READ_KEY 继续是运维身份。新应用的统计接口需要另行授予 usage:read。转换将原别名、模型、候选顺序、已启用能力以及实际价格复制到 v2 引用，原 API 缓存价转为 openai_cache，订阅保留 subscription。旧渠道的凭证类型和目标地址保留。

转换保留旧配置的 `timeouts.total` 和各项已有超时，并在输出 YAML 前执行与 `gateway check` 相同的结构校验。原来依赖 previous_response_id、conversation 或服务端存储的客户端应先改为完整内联历史。Codex 为单候选可选适配器，配置例外需要在部署前处理。新增 Key 的显式空模型列表表示无模型权限，省略列表表示继承其应用名单。

旧 Codex 配置的 `response_bytes` 与 `event_bytes` 不同时，转换器会将前者写入 `limits.codex_terminal_event_bytes`，并确保全流上限至少能容纳一个终帧。普通事件继续使用原 `event_bytes`。已经转换的部署可以按旧配置补上该字段，再运行 `gateway check`。

## 迁移数据与启动

```sh
bin/gateway migrate -config config.v2.yaml
bin/gateway check -env -config config.v2.yaml
bin/gateway serve -config config.v2.yaml
```

迁移依序执行 migrations/001_usage.sql、002_execution.sql、003_applications.sql，各自使用事务，可重复执行。003 添加应用身份、可空 Key/协议、应用时间和 run 索引以及 attempt 详情快照。原始金额、币种、usage 与请求 JSON 都保留。

旧行统一归入保留值 legacy_unattributed，仅运维接口可见。新配置不得定义这个应用；转换不会猜测旧请求的 key_id、协议或真实模型。若历史资料能证明具体归属，应另作经过核对的数据迁移，限定记录集合并保留原始凭据。永久 application_id 和 key_id 需对照历次配置、变更记录与历史归属审核，单份 YAML 只能检查本版本的引用与冲突。

切换前用两个应用分别检查 /v1/models、模型调用、自己的请求详情和使用同名 run 的汇总。跨应用详情应返回 404。回滚目标及单应用旧镜像的接入限制见[运维规程](operations.md)。
