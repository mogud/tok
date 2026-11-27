# Crate 审查确认记录

本表覆盖当前 workspace 的全部 16 个框架 crate；demo 不属于框架 crate。状态以使用者的明确确认为准：审查、修复、测试通过或提交本身不自动等于确认。确认只适用于记录的范围和当时实现，不代表不存在缺陷；后续重大变更须重新评估受影响部分。

核对日期：2026-11-27；代码基线 `c28675d`（含 2026-11-27 事件与网关清理变更）。

## 已确认

| Crate | 确认日期 | 确认范围与当前边界 |
| --- | --- | --- |
| [tok-core](../crates/tok-core/src/lib.rs) | 2026-10-29 | 已确认基础契约、模块划分、命名、导出与错误边界。后续 `5514085` 新增正文 codec 契约；使用者已结合具体适配确认该接口的依赖与职责边界。 |
| [tok-execution](../crates/tok-execution/src/lib.rs) | 2026-10-29 | 已确认请求与响应、扩展、派发、执行停止与追踪等审查结果；共同执行驱动与 gRPC 的修复见[实现状态](status-history.md#execution--grpc-审查问题修复2026-10-21)。 |
| [tok-grpc](../crates/tok-grpc/src/lib.rs) | 2026-10-29 | 已确认通用 gRPC 适配层的职责及此前审查结果，包括连接、监听、上下文传播和 Tower 处理链。后续依赖方向检查确认其使用 tonic 与 OpenTelemetry 符合当前职责。 |
| [tok-proto](../crates/tok-proto/src/lib.rs) | 2026-10-29 | 使用者确认列入已确认清单；承载框架生成协议，不依赖执行层。现有记录未单独列出该 crate 的完整审查范围。 |
| [tok-observability](../crates/tok-observability/src/lib.rs) | 2026-10-29 | 已确认日志与追踪关联、采样、过滤和 OTLP HTTPS 的多次复审结果；后续确认 OTLP、Prometheus 等具体依赖符合现有设计。HTTPS 初始化已测试，真实 TLS 握手和证书失败场景尚未覆盖。 |
| [tok-lifecycle](../crates/tok-lifecycle/src/lib.rs) | 2026-10-29 | 已确认生命周期、任务监督、取消和回收的审查结果；当时审查未发现确定性缺陷。 |
| [tok-events](../crates/tok-events/src/lib.rs) | 2026-11-23 | 已确认当前设计方向、职责划分、事件模型、发布订阅与处理链接口，以及传输、正文编码和追踪边界；最近相关调整为 `8dec894`、`a77fa18`。后续 `c28675d` 新增逐处理结果校验与容量调整，已在 session 审查中检查其使用边界。2026-11-27 按设计决策调整移除 `DeliveryPolicy` 与持久事件语义（持久化需求交由存储层承担），待按新范围复核。 |
| [tok-nats](../crates/tok-nats/src/lib.rs) | 2026-11-23 | 已确认 Core NATS 适配的职责、连接与订阅、信封、投递和确认语义；使用者认可坏信封使消费者失败退出的处理及可配置消息大小。2026-11-27 按设计决策调整移除 JetStream 持久事件适配，仅保留 Core NATS 即时事件传输，待按新范围复核。 |
| [tok-message](../crates/tok-message/src/lib.rs) | 2026-11-23 | 已确认消息模型、本地注册与分发、可替换正文编解码、Tower 处理链和普通业务 gRPC 适配的设计；当前无需仅为其他潜在传输协议拆分 crate。本次为静态审查，未重新运行测试；同步编解码不能被执行超时抢占，分发入口就绪不代表目标处理器已就绪。该确认不包含独立 tok-protobuf 的整体审查。 |
| [tok-protobuf](../crates/tok-protobuf/src/lib.rs) | 2026-11-23 | 已确认 prost 正文 codec、可选依赖及 `events`、`message`、`nats`、`session` 便捷适配的设计。`0d32691` 修正通用事件错误表述；后续 `c28675d` 新增 session 通知便捷适配；2026-11-27 随移除持久事件决策删除 `events::immediate` 与 JetStream 测试，统一使用 `encode` / `publication`。 |
| [tok-infra](../crates/tok-infra/src/lib.rs) | 2026-11-23 | 已确认服务发现、路由、请求锁和 session 所有权实现的职责、模块与可选依赖；已修复发现记录及所有权租期边界。各 feature 独立检查、内存及真实 Redis 专项、门面与网关测试通过；不代表已覆盖所有并发、后端故障和 Redis 故障切换场景。 |
| [tok-session](../crates/tok-session/src/lib.rs) | 2026-11-25 | 已确认逻辑会话契约、所有权与凭证边界、logic RPC、事件和 timer 处理链及 codec 适配；内部 RPC 调用者可信性依赖部署和认证组件，转发事件正文上限为 1 MiB。2026-11-27 将原位于 `tok-gateway` 的逻辑会话运行时（Manager/FIFO/Timer/Replay/Handoff/SignedResumeTokens/Pipeline/RpcService）整体下沉至 `tok-session` 并解耦 socket 依赖，待按新范围复核。 |
| [tok-reminder](../crates/tok-reminder/src/lib.rs) | 2026-11-27 | 已确认公共服务持久化定时调度器设计、单文档 CAS 状态机、`Once` 与 5 字段 UTC `Cron`、确定性 `TriggerID` / `definition_hash`、`MemoryStore`、`MongoStore`（可选 `mongodb` feature）、`ReminderService`、Tower / `tok-execution` `Runner` 以及仅依赖 `tok-core` / `tok-execution` 的边界；已修复审计发现的同时间戳 `FireOnce` 跳过、冗余依赖、`list_jobs` 去重排序与 `Pending` CAS 对称性问题。真实 MongoDB 集成测试（`just reminder-mongo-test`）尚未在外部 MongoDB 环境运行。 |
| [tok-gateway](../crates/tok-gateway/src/lib.rs) | 2026-11-27 | 已确认纯网关接入组件库边界：通用运行器 `Gateway`（含停服连接协作收束窗口 `connection_drain_timeout`）、TCP / 可选 `tls`（`TlsIngress`）/ 可选 `kcp`（`KcpListener`）传输适配、`PeerInfo` / `PeerAddr` 源地址注入、Frame v3 / `SceneFrameCodec` 编解码、Logic 认证链与认证输出扩展建会话透传、Scene 直连与无缝大世界热切流接入、以及 Logic / Scene 可选单连接入站帧速率保护（`max_frames_per_sec`）。 |
| [tok](../crates/tok/src/lib.rs) | 2026-11-27 | 已确认框架门面导出、`AppConfig` 配置校验（含 `from_file`、`logic_gateway` / `scene_gateway` 与 `build_resume_tokens`）、统一同构 [Service](../crates/tok/src/service.rs) 抽象（`Service` / `ServiceDecl` / `ServiceContext` / `StopContext`）、`Application` 生命周期编排（`mount` / `run` 及多粒度组装入口）；已同步 `guide.md` 并通过 `quickstart-smoke` 与全量 doc-tests。 |

## 当前未独立确认

| Crate | 当前职责与审查关注点 |
| --- | --- |
| [tok-macros](../crates/tok-macros/src/lib.rs) | 编译期自动路由注册过程宏（`#[public_service]` / `#[logic_service]` / `#[route]`），零 `unsafe`、不依赖链接器段；2026-11-27 新增，待使用者独立审查确认。 |

增加确认时记录日期、范围和依据；若已确认 crate 的后续变更影响原确认范围，应记录待复核部分，而不是将测试通过直接等同于确认。
