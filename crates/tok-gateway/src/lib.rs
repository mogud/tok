//! 统一 Gateway 运行框架与可组合接入组件，不包含逻辑会话运行时。
//!
//! 通用运行器 [`Gateway`] 负责传输监听、连接容量与后台任务监督；
//! [`transport`] 定义可插拔传输契约，[`codec`] 提供 Frame v3 长度分帧编解码，
//! [`logic`] 提供认证处理链与面向任意异步流的逻辑会话接入组件，
//! 逻辑会话调度、timer、下行缓存、恢复凭证与跨节点交接均位于 `tok-session`。

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

#[cfg(test)]
extern crate self as tok_gateway;

/// 客户端逻辑协议错误码与控制错误，复用 `tok-session` 定义。
pub mod error {
    #[expect(
        clippy::module_name_repetitions,
        reason = "从 crate 根重导出，保留错误角色并区分错误对象与错误码。"
    )]
    pub use tok_session::error::{ErrorCode, Result, SessionError as GatewayError};
}
pub use error::{ErrorCode, GatewayError, Result};
/// 客户端逻辑协议，正文由具体游戏定义。
pub use tok_session::logic::protocol;

pub mod codec;
mod handle;
pub mod logic;
mod rate_limit;
pub mod scene;
mod server;
pub use handle::{Handle, Phase, Snapshot};
pub mod transport;
pub use server::{
    DEFAULT_CONNECTION_DRAIN_TIMEOUT, Gateway, GatewayConfig, GatewayIngress, GatewayTask,
};
pub use transport::{PeerAddr, PeerInfo};
