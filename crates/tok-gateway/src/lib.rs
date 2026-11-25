//! 统一 Gateway 运行框架，按组件组装逻辑会话接入及后续场景接入。
//! 当前提供 TCP、注入认证、路由、所有权、timer 调度、下行 ACK 缓存、同网关恢复及显式开启的跨网关交接；场景组件后续实施。

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

#[cfg(test)]
extern crate self as tok_gateway;

pub mod error;
pub use error::{ErrorCode, GatewayError, Result};
/// 客户端逻辑协议，正文由具体游戏定义。
pub use tok_session::logic::rpc::protocol::client::v1 as protocol;

pub mod codec;
mod handle;
pub mod logic;
pub mod rpc;
pub mod scene;
pub mod security;
mod server;
pub use handle::{Handle, Phase, Snapshot};
pub mod transport;
pub use server::{Gateway, GatewayConfig, GatewayIngress, GatewayTask};
