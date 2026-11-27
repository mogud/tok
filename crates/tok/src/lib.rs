#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]
#![doc = include_str!("../docs/guide.md")]

pub mod application;
pub mod config;
pub mod router;
pub mod service;

pub use config::{AppConfig, DiscoveryBackend, EndpointConfig, OwnershipBackend, ServiceConfig};
pub use router::{LogicCtx, LogicRouter, PublicCtx, PublicRouter, RpcRequest};
pub use service::{Service, ServiceContext, ServiceDecl, StopContext};
pub use tok_core as core;
pub use tok_events as events;
pub use tok_gateway as gateway;
/// 基于 Tonic 的 gRPC 连接、监听与调用执行设施。
pub use tok_grpc as grpc;
pub use tok_infra as infra;
pub use tok_macros::{logic_service, public_service, route};
/// 编号业务消息注册与协议适配。
pub use tok_message as message;
/// NATS 即时事件传输适配。
pub use tok_nats as nats;
pub use tok_observability as observability;
/// protobuf 正文编解码适配。
pub use tok_protobuf as protobuf;
/// 面向公共服务的持久化 Reminder 定时调度器。
pub use tok_reminder as reminder;
/// 玩家会话、逻辑消息、计时需求、所有权与恢复凭证契约。
pub use tok_session as session;

/// 类型化调用上下文、请求与处理链执行设施。
pub use tok_execution as execution;
/// 服务构建、生命周期与有界任务监督。
pub use tok_lifecycle as lifecycle;
