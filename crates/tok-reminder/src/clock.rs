//! 业务调度时钟契约；生产默认使用系统 UTC 时钟，测试或 GM 跳时可注入自定义时钟。

use std::time::{SystemTime, UNIX_EPOCH};

/// 业务调度时钟，返回 Unix 毫秒时间戳。
///
/// 仅用于 cron 计算、到期判定、deadline 与重试；存储审计时间仍使用真实系统时间。
pub trait Clock: Send + Sync {
    /// 当前业务时间的 Unix 毫秒时间戳。
    fn now_ms(&self) -> i64;
}

/// 基于系统墙钟的默认 UTC 时钟。
#[expect(
    clippy::module_name_repetitions,
    reason = "根重导出保留 SystemClock 名称以区分虚拟测试时钟"
)]
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0)
    }
}
