//! 客户端逻辑会话契约、运行时与无状态业务驱动，供 RPC、网关与所有权后端共同使用。
//!
//! [`SessionIdentity`] 标识逻辑会话；[`LogicalMessage`] 表达客户端业务消息；
//! [`TimerSpec`]、[`TimerUpdate`] 与 [`TimerTrigger`] 描述服务器声明和驱动的计时。
//! [`credentials::ResumeTokenCodec`] 与 [`resume_token::SignedResumeTokens`] 负责本地签发、验签及有效期校验；
//! [`ownership::Store`] 协调会话驱动权与最新登录标记，持有者复用 [`tok_core::Identity`]。
//! [`logic`] 提供逻辑会话管理器、FIFO 调度、timer、下行 ACK/补发缓存、跨节点交接与无状态业务 RPC 驱动。
//!
//! 不包含网络监听或传输分帧，下行与连接通过抽象通道解耦；尚不定义场景会话契约。
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod credentials;
pub mod error;
/// 由逻辑会话驱动的运行时、执行链与业务 RPC 入口。
pub mod logic;
mod message;
pub mod ownership;
pub mod resume_token;
/// 面向局内战斗服与大世界场景的轻量会话契约、令牌与双向驱动。
pub mod scene;
mod session;
mod timer;

pub use error::{ErrorCode, Result, SessionError};
pub use message::{LogicalMessage, MessageKind, NotificationError, notification};
pub use session::SessionIdentity;
pub use timer::{TimerSpec, TimerTrigger, TimerUpdate};
