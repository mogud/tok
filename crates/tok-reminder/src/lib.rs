#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! 面向无状态公共服务的持久化 Reminder 定时调度器。
//!
//! 本 crate 仅依赖 `tok-core` 与 `tok-execution`，提供单文档 CAS 状态机、确定性 `TriggerID`、`definition_hash`、
//! 一次性 `Once` 与 5 字段 UTC `Cron` 调度规则、存储抽象（[`Store`] / [`MemoryStore`]）、
//! 管理服务（[`ReminderService`]）以及基于 `tok-execution` 与 Tower `Service` 的
//! 后台轮询驱动器（[`Runner`]）。
//!
//! 典型用法：
//! 1. 使用 [`ReminderService`] 幂等注册、注销、续租、ACK、重算或精确重放任务；
//! 2. 使用 [`Runner`] 轮询仓储并在有界并发下将 [`TriggeredReminder`] 派发给业务 Tower 处理链；
//! 3. 同步短任务返回 [`TriggerOutcome::Completed`] 自动 ACK，长异步任务返回
//!    [`TriggerOutcome::AcceptedAsync`] 后由业务侧显式调用 `renew` / `ack`。

/// 业务时钟抽象与系统时钟实现。
pub mod clock;
/// Reminder 错误与结果类型。
pub mod error;
/// 严格单文档 CAS 语义的内存仓储实现。
pub mod memory;
/// 单文档状态机模型、策略与确定性哈希/触发 ID。
pub mod model;
#[cfg(feature = "mongodb")]
/// 基于 MongoDB 单文档 CAS 与复合索引的持久化仓储实现（`mongodb` feature）。
pub mod mongo;
/// 基于 Tower 与 `tok-execution` 的后台轮询与派发驱动器。
pub mod runner;
/// `Once` 与 5 字段 UTC `Cron` 调度规则及复合游标。
pub mod schedule;
/// Reminder 管理服务（注册/注销/ACK/续租/重算/重放）。
pub mod service;
/// 存储无关的单文档 CAS 仓储契约。
pub mod store;

pub use clock::{Clock, SystemClock};
pub use error::{Error, Result};
pub use memory::MemoryStore;
pub use model::{
    FailureSummary, Job, JobStatus, MissedPolicy, RetryPolicy, ScheduleEntry, TriggerState,
    compute_definition_hash, make_trigger_id,
};
#[cfg(feature = "mongodb")]
pub use mongo::MongoStore;
pub use runner::{Runner, RunnerConfig, TickStats, TriggerOutcome, TriggeredReminder};
pub use schedule::{Schedule, Tick};
pub use service::{
    AckRequest, RecalculateReply, RecalculateRequest, RegisterRequest, ReminderService,
    RenewRequest, ReplayFailedRequest, UnregisterRequest,
};
pub use store::{EnsureResult, Store};
