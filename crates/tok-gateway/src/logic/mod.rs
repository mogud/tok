//! Logic 接入组件：认证处理链、连接配置与面向任意异步流的逻辑会话协议桥接。

pub mod auth;
mod config;
mod connection;
mod ingress;

pub use auth::AuthenticatedIdentity;
pub use config::{Config, ConfigError};
pub use ingress::{Ingress, MAX_CREDENTIAL_BYTES};
