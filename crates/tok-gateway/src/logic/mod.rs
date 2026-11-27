//! Ingress：统一 Gateway 中的主体接入和逻辑会话组件。

pub mod auth;
mod config;
mod connection;
pub mod events;
mod handler;
mod pipeline;
#[cfg(test)]
#[path = "../../tests/support/executor.rs"]
pub(crate) mod test_executor;
pub use pipeline::{Input, Output, Pipeline, TimerReply};
mod ingress;
pub mod resume_token;
pub mod session;

pub use auth::AuthenticatedIdentity;
pub use config::{Config, ConfigError};
pub use handler::{
    ClientRequest, DefaultRpcErrorMapper, EventInput, Reply, RequestInput, RpcErrorMapper,
    RpcService, TimerInput,
};
pub use ingress::{Ingress, MAX_CREDENTIAL_BYTES};
pub(crate) use session::HandoffAction;
pub use session::{
    Handle as SessionHandle, Manager as SessionManager, PendingResponse, ReplayBatch,
};
