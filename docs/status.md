# 当前实现状态

核对日期：2026-11-27。本文描述当前实现与使用边界；历史批次及验收快照分别见[实施历史](implementation-history.md)、[计划历史](plan-history.md)和[状态历史](status-history.md)。审查确认范围见 [crate 审查记录](crate-review.md)。

## crate 与基础契约

tok-core 提供 codec、discovery、lock、routing、service 等通用契约，以及 Extensions 和 BoxFuture；发现、锁和路由各自定义领域错误，不提供覆盖所有领域的根 Error。tok-execution 负责执行上下文、请求与回应及处理链；tok-lifecycle 负责服务构建和任务生命周期。logic 会话与协议适配归 tok-session，普通业务 RPC 归 tok-message，两者使用独立的调用上下文。

公开 API 按功能命名空间组织，实现模块默认私有；常用入口可根重导出。具体规则见 [AGENTS.md](../AGENTS.md)，各 crate 职责与依赖方向见[总体设计](design.md#框架核心与扩展分层)。

## 当前能力

| 范围 | 已实现与代码依据 | 边界 |
| --- | --- | --- |
| 应用组装 | [Application](../crates/tok/src/application.rs)、统一 [Service](../crates/tok/src/service.rs) 契约（`Service::declare` / `setup` / `on_stop` + `Application::mount` / `Application::run`）、Axum 风格自动路由 [router](../crates/tok/src/router.rs)（`RpcRequest`、`PublicRouter` / `LogicRouter`）及零 `unsafe` 编译期过程宏 [tok-macros](../crates/tok-macros/src/lib.rs)（`#[tok::public_service]` / `#[tok::logic_service]` / `#[tok::route]`）；Hello World 示例见 [quickstart.rs](../examples/demo-game/examples/quickstart.rs) | 快捷组装与宏展开均为底层契约的透明组合，需要 TLS/KCP/扩展状态/交接或手写路由时可直接下钻 `ServiceContext::init()` 或 `register_factory`；自定义 protobuf 可逐服务绑定，或显式注册完整端点；同一端点不混用两种方式 |
| 无端点服务 | ServiceConfig.endpoint 可省略，纯事件/后台服务使用同一生命周期 | 不发布网络地址，不注入 application::Binding；需要发现查询时由组装层注入 |
| 执行与中间件 | [execution::Context](../crates/tok-execution/src/context.rs)、[Request / Tower Layer](../crates/tok-execution/src/lib.rs) 用于 RPC、事件、timer 与网关消息链 | 保留具体协议、输入/结果类型、可信入口校验和调度边界，无通用路由器/熔断器 |
| 正文编解码 | [codec](../crates/tok-core/src/codec.rs) 定义 Encode / Decode；[tok-protobuf](../crates/tok-protobuf/src/lib.rs) 是可选 prost 适配，消息和事件均支持自定义正文编码 | NATS 事件信封使用 protobuf；具体正文编解码错误在本地作为来源保留，协议边界映射为协议错误 |
| 服务生命周期 | Factory / Init 初始化，Builder → Prepared → Running 消费式编排；task::Supervisor 驱动有界工作 | 主任务、后台故障及退出期限由所有者监督，不创建隐藏的任务运行时 |
| RPC | [tok-grpc](../crates/tok-grpc/src/lib.rs) 提供连接、端点和通用执行；[tok-message](../crates/tok-message/src/lib.rs) 提供普通业务 RPC 与可选请求锁；[tok-session](../crates/tok-session/src/lib.rs) 提供 logic RPC、事件与 timer 适配 | RPC 工厂初始化必须安装处理链，未安装不发布；同一端点不能覆盖同名 protobuf 服务 |
| 事件 | [Registry](../crates/tok-events/src/registry.rs) 本地借用及远程解码共用处理表，有序多处理者、原始错误及 Arc 保留 | 本地 dispatch 显式等待；远程发布不等待业务结果，不提供事务或隐式去重 |
| topic / group | Event::topic 默认全局，可固定或由正文字段派生；[Pool](../crates/tok-events/src/interest.rs) 按组件/主题聚合固定与会话引用 | group 属于订阅组件；无组独立接收，同组分担不等于玩家归属路由 |
| NATS | [Bus](../crates/tok-nats/src/nats.rs) 按 namespace、topic、类型安全路由，有限 SID、建立操作、缓冲与处理预算 | Core NATS 仅支持即时投递，发布成功只表示客户端接受；持久化需求由存储层承担 |
| gateway / session | [Gateway](../crates/tok-gateway/src/server.rs) 提供通用运行器（含停服连接协作收束窗口 `connection_drain_timeout`）、TCP / 可选 [TLS](../crates/tok-gateway/src/transport/tls.rs)（`tls` feature） / [KCP](../crates/tok-gateway/src/transport/kcp.rs)（`kcp` feature）传输适配与 `PeerInfo` / `PeerAddr` 对端地址注入；[tok-session::logic](../crates/tok-session/src/logic.rs) 提供逻辑会话运行时与认证输出扩展建会话透传；[tok-session::scene](../crates/tok-session/src/scene/mod.rs) 与 [tok-gateway::scene](../crates/tok-gateway/src/scene/mod.rs) 提供局内场景令牌、心跳、双向异步流与无缝热切流；Logic 与 Scene 均支持可选单连接入站帧令牌桶限流（`max_frames_per_sec`） | 通信、FIFO、timer、ACK、恢复与交接保留各自状态机；TLS 在连接任务内有界握手且恢复不迁移旧连接流量密钥；认证输出扩展仅用于本次建会话初始化与初始主题策略；Scene 内部跨节点流转发代理留待后续 |
| 动态成员 | 异步 join/leave 等待所选组件就绪，可信策略在登录前准备初始主题；目标交接提交前准备兴趣 | 宽限期与冻结期间保留兴趣；离线/恢复/冻结不投递即时事件，冻结窗口不补收 |
| 发现与协调 | Memory / Redis 发现、会话所有权、请求级锁；发现缓存和路由分离 | Memory 仅单进程；租约与超时是尽力保护，不保证严格 fencing 或恰好一次 |
| 公共服务 Reminder | [tok-reminder](../crates/tok-reminder/src/lib.rs) 提供单文档 CAS 状态机、`Once` 与 5 字段 UTC `Cron`、确定性 `TriggerID`、`definition_hash`、[MemoryStore](../crates/tok-reminder/src/memory.rs)、可选 [MongoStore](../crates/tok-reminder/src/mongo.rs)（`mongodb` feature / `tok` 的 `reminder-mongodb` feature，含到期与过期复合索引）、[ReminderService](../crates/tok-reminder/src/service.rs) 与基于 Tower / `tok-execution` 的 [Runner](../crates/tok-reminder/src/runner.rs)，通过 `tok::reminder` 导出；可运行示例见 [reminder.rs](../examples/demo-game/examples/reminder.rs) | `MongoStore` 真实 MongoDB 集成测试需外部 MongoDB（`just reminder-mongo-test`）；不替代玩家逻辑会话内短期 timer |
| 工程与文档 | 框架 crate、demo、构建期 protobuf/消息 ID 生成、中文 rustdoc、workspace lint、LF、Windows/Linux CI | CI 配置不等于本地已执行 Linux 验证；真实外部服务与 release 结果分别记录 |

`tok-events` 不依赖 NATS 或 protobuf 正文适配；通用 `Publisher` 接收已编码的 `Publication`，`tok-nats::Bus` 实现发布接口并通过订阅传输契约接入相同处理链。事件系统仅支持即时投递，持久化需求交由存储层（例如 MongoDB）承担。

事件通用层不强制正文大小上限，NATS 按配置验证信封与追踪头总大小；编码前无法通用地预知内存开销。topic 的 `*` 与 `>` 是普通名称字符，由 NATS 十六进制映射隔离通配符。事件解码统一通过 codec；追踪载体显式优先，否则请求式发布从 Context span 注入，不隐式使用任务 span。

正文 Protobuf 便捷入口集中在 `tok-protobuf`：`events`、`message`、`nats` 和 `session` feature 分别提供事件、消息、NATS 发布与逻辑会话扩展；基础 `Codec` 不依赖这些扩展。`tok-message`、`tok-events`、`tok-nats`、`tok-session` 和 `tok-gateway` 不反向依赖正文适配。gateway 的事件转发与通知使用调用方提供的 codec；逻辑会话 timer 参数也使用通用解码器。框架协议和 NATS 事件信封仍使用各自的 Protobuf 线格式。

tok-infra 的内存发现、请求锁及路由默认可用；Redis 后端由 `redis` feature 开启，session 所有权由 `ownership` feature 开启，Redis 所有权需要两者。内存与 Redis 服务注册使用相同的基础身份和地址校验；Redis 发现遇到存活但缺失正文、超大或没有租期的节点记录时拒绝刷新，Redis 所有权的转移迟到检查使用实际写入的毫秒租期，内存所有权释放已过期租约返回 false。`just infra-feature-check` 单独检查各 feature 组合，现有 Redis 专项命令显式启用对应 feature。

logic RPC 事件信封保留原始 traceparent / tracestate，调用自身追踪仍由 gRPC metadata 传播。事件表对每个处理者返回的 timer 更新立即进行结构校验，失败时不执行后续处理者；事件配置可调整处理者容量但不能替换必需校验器，timer 容量由 session 调度器校验，已发生的业务副作用不回滚。同一事件解码器只能通过便捷注册安装一次，追加处理者使用 `register_event_handler`。逻辑通知使用通用正文 codec，protobuf 便捷入口位于 `tok-protobuf::session`。

`tok-session` 承载逻辑会话运行时（`SessionManager`、`SessionHandle`、FIFO、timer、下行缓存/恢复、`SignedResumeTokens`、跨节点交接 `HandoffService` / `HandoffRpcService`、事件转发与 `Pipeline` / `RpcService`）及无状态业务 `logic::rpc` 接收端，零网络监听或分帧依赖。`tok-gateway` 瘦身为纯接入组件库：通用运行器 `Gateway`、传输抽象 `GatewayTransport`、帧编解码 `FrameCodec`、认证链 `logic::auth::Service`，以及泛型化为任意 `AsyncRead + AsyncWrite` 的薄 `logic::Ingress<C = TcpStream>`（支持 `from_manager` 或 `new_with_components` 自由拼接）。`tok::application::gateway_task` 将组装后的网关纳入服务生命周期。目标和验收范围见[运行模型](service-runtime.md#网关处理链与组装校正)和[实施计划](implementation-plan.md#网关处理链与服务通信校正)。

Redis 发现的 `max_nodes` 是快照读取上限而不是全局注册容量；超限使刷新失败。Redis 所有权的 epoch 和最新登录标记在租约失效后保留，以维持代次及重登校验，主体增长会带来持久键增长，需要部署侧规划回收策略；不能删除标记后仍接受旧凭证快速重登。

Protobuf 事件编码通过 `tok_protobuf::events::encode` 与 `publication` 提供；`just protobuf-feature-check` 分别检查基础 codec 与各适配 feature。

Tower 执行适配在 `call` 中等待内层就绪，以便使用请求的期限和取消；适配器外侧的 `LoadShed` 不能直接观察内层容量。需要入口过载拒绝时，按 `LoadShed → 共享并发限制 → 执行适配 → 处理链` 组装；内层并发限制不能限制等待中的调用数量。gRPC 客户端和服务端调用 Future 在创建后被丢弃时，计数结果为 `dropped`，耗时计入直至本地丢弃；这不表示远端取消或副作用回滚。执行保护在可独立调用的边界保留，未根据层数直接删除。

注册器、事件处理和锁执行内部的一次性调用直接使用 `execution::Call`，不再经过额外的 Layer 和 oneshot 克隆；原执行范围检查不变。`just execution-layer-bench` 在开发构建下比较直接调用、单次 Call 与一至三层保护，不代表优化构建或生产负载；一次本机 5 万次调用样本中分别约为 352、1735、1712、3696、5655 ns/次，结果受机器和构建模式影响。

测试依赖按验证范围收紧：通用 crate 使用测试 codec 验证其协议和处理链；Protobuf 适配专项测试位于 `tok-protobuf`。NATS、session 和 gateway 的部分真实协议组合测试使用测试用 prost codec，不反向依赖 `tok-protobuf`。

## 使用与失败边界

普通服务的构造仍是一套 Factory / Init，RPC、事件都通过 Request 和 Tower 执行。Application::register_rpc_factory 根据入口类型创建普通业务或玩家 RPC，并将对应的 Binding 注入工厂；在工厂内初始化状态、路由和 Layer 后安装。初始化绑定不保存回自身执行扩展，避免引用环。Application::bind_rpc 用于自定义 protobuf 服务，监听继续由 Application 合并管理。

网关、manager、session 通过类型化能力句柄查询和操作，不公开内部锁。Gateway::handle 的结束等待包含 ingress.finish，tasks().wait_finished 仅代表任务范围；生命周期服务的等待还包含自身清理。已接纳的 session 任务按原预算收束，停止不等于副作用回滚。

客户端 Frame 为版本 3，没有服务器事件或内部 timer 入口；客户端不能以消息 ID、正文、topic 或中间件伪造来源。请求、timer 和转发事件经过同一 session FIFO，Notify 仅走下行。新下行 Layer 位于编号、编码和缓存之前，补发发送原字节，不重复执行 Layer。

恢复凭证使用本地 HMAC-SHA256 验签，验证不读 Redis。默认宽限期 30 秒、凭证有效期 1 小时；顶号通过会话标记和共享所有权协调。跨网关交接需要明确启用共享所有权、共用密钥和内部端点。扩展迁移必须提供有界快照、校验及恢复；提交后失败关闭目标，不重新开放旧所有者。

订阅的 subject 为 tok.events.<namespace>.<topic-token>.<event_type>，由适配器编码，业务不直接拼接。默认 topic 与具名 default 及 All 兴趣不同。固定引用与成员引用独立，弱持有 Pool，服务组装层拥有协调范围；并发取消只撤销本次引用。服务停止或消费故障不隐藏重试。

## 后续范围

本轮模型与组装收敛不等于所有游戏服务器能力都已完成。离线玩家加载、全局去重、玩家归属扇出中继、通用路由器/熔断器、生产安全、Kubernetes、Redis Cluster、Scene 接入、热配置与存储层仍属后续设计。事件层不再支持持久事件，必须持久化的业务需求归存储层（例如 MongoDB）。在线成员为零时释放兴趣是未提供的可选优化，当前按逻辑会话生命期保留；不承诺即时事件无丢失。

## 验证入口

本地常规检查使用 `just verify`，生成 API 文档使用 `just docs`；应用、RPC、客户端与事件有独立 smoke。真实 NATS 和 Redis 测试需各自启动外部服务，命令见仓库 [justfile](../justfile)。测试结果只覆盖实际运行的平台与服务；历史结果见[实施历史](implementation-history.md)和[状态历史](status-history.md)。
