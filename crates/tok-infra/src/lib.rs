//! 服务发现、路由、请求级锁及可选 session 所有权实现。
//!
//! 默认提供内存后端与路由；`redis` 启用 Redis 后端，`ownership` 启用 session 所有权。
//! Redis 所有权需要同时启用两个 feature。

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod discovery;
pub mod locks;
#[cfg(feature = "ownership")]
pub mod ownership;
pub mod routing;
