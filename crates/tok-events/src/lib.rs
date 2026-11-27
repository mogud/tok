//! 统一强类型事件注册和异步执行，本地借用与远程解码共用 Tower 处理链。
//! 传输适配由其他 crate 提供，离线业务加载由应用负责。

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

mod contract;
pub mod interest;
mod message;
mod publisher;
mod registry;
/// 服务工厂中声明和监督事件订阅。
pub mod service;
mod subscriber;
mod topic;

pub use contract::{Envelope, Event, EventId, TraceContext, validate_name};
pub use message::{EncodeError, Message};
pub use publisher::{Publication, Publisher, PublisherService};
pub use registry::{Callback, DispatchError, Handler, Input, Outcome, Registry, Task, handler};
pub use subscriber::Subscriber;
pub use topic::{Topic, TopicFilter};

/// 事件契约、分发组装和传输错误；本地订阅者的业务错误仍原样返回。
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// 执行范围已取消或期限耗尽。
    #[error(transparent)]
    Stopped(tok_execution::StopReason),
    /// 后端连接、订阅或发布失败；不包含凭据和消息正文。
    #[error("事件后端不可用：{0}")]
    Unavailable(&'static str),
    /// 名称、ID、目标或追踪载体不符合事件契约，附带原因。
    #[error("事件参数无效：{0}")]
    InvalidInput(&'static str),
    /// 分发器的注册容量必须大于零。
    #[error("事件注册容量必须大于零")]
    InvalidCapacity,
    /// 订阅者数量达到初始化时设定的上限。
    #[error("事件订阅或处理容量已满")]
    CapacityExceeded,
}
