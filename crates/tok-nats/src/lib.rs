//! Core NATS 即时事件传输适配；持久化需求由存储层承担。

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

mod nats;
/// NATS 使用的事件信封线格式。
pub mod wire;

pub use nats::{Bus, Config, Subscription};
