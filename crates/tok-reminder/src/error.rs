//! Reminder 错误类型，不包含内部凭据或原始业务载荷。

/// Reminder 契约、调度与存储操作错误。
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// 执行范围已取消或期限耗尽。
    #[error(transparent)]
    Stopped(tok_execution::StopReason),
    /// 参数、任务键、策略或调度配置无效。
    #[error("reminder 参数无效：{0}")]
    InvalidInput(&'static str),
    /// Cron 表达式格式无效或无法产生未来触发时刻。
    #[error("reminder cron 表达式无效：{0}")]
    InvalidCron(&'static str),
    /// 任务处于执行中（firing），默认不允许直接删除或覆盖。
    #[error("reminder 任务正在执行中")]
    Firing,
    /// 状态或版本不匹配（CAS 冲突或重复提交）。
    #[error("reminder 状态冲突：{0}")]
    Conflict(&'static str),
    /// 任务不存在。
    #[error("reminder 任务不存在")]
    NotFound,
    /// 存储后端不可用或操作失败。
    #[error("reminder 存储不可用：{0}")]
    Unavailable(&'static str),
}

/// Reminder 操作结果。
pub type Result<T> = std::result::Result<T, Error>;
