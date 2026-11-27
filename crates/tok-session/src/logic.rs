//! 逻辑会话运行时、执行链与无状态业务 RPC 入口。

/// 客户端逻辑协议当前版本。
pub const PROTOCOL_VERSION: u32 = 3;

/// 客户端逻辑协议，正文由具体游戏定义。
pub use rpc::protocol::client::v1 as protocol;

mod config;
pub mod events;
mod handler;
pub mod handoff;
mod pipeline;
/// 逻辑会话协议与服务适配，依赖公共消息，不反向依赖网关。
pub mod rpc;
pub mod session;

pub use config::{Config, ConfigError};
pub use handler::{
    ClientRequest, DefaultRpcErrorMapper, EventInput, Reply, RequestInput, RpcErrorMapper,
    RpcService, TimerInput,
};
pub use pipeline::{Input, Output, Pipeline, TimerReply};
pub use session::{
    Handle as SessionHandle, Manager as SessionManager, PendingResponse, ReplayBatch,
};
