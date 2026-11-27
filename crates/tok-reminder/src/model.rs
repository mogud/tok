//! Reminder 单文档状态机模型、确定性 `TriggerID` 与 `definition_hash`。

use crate::{Error, Result, Schedule};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// 单个任务允许的最大调度规则数量。
pub const MAX_SCHEDULES_PER_JOB: usize = 64;
/// 单条调度规则的业务载荷字节上限（256 KiB）。
pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;

/// 任务状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobStatus {
    /// 等待下次到期。
    Pending,
    /// 已认领到期触发，等待完成 ACK 或超时重试。
    Firing,
    /// 重试次数耗尽，等待运维显式恢复或精确重放。
    Failed,
}

/// 停机或延迟导致错过触发窗口时的补发策略。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MissedPolicy {
    /// 超过容忍窗口的计划直接跳过，推进到当前时刻之后的未来计划。
    Skip,
    /// 错过多次时合并触发一次，完成后跳到未来计划（默认）。
    #[default]
    FireOnce,
    /// 按原游标逐次补发所有错过的计划点。
    FireAll,
}

/// 触发超时与重试策略。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// 首次触发失败/超时后的最大重试次数（总尝试次数 = `max_retries + 1`）。
    pub max_retries: u32,
    /// 单次尝试的业务处理期限（毫秒），到期未 ACK 将触发重试或失败。
    pub timeout_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            timeout_ms: 30_000,
        }
    }
}

impl RetryPolicy {
    /// 校验重试次数与超时期限在合理边界内。
    pub fn validate(&self) -> Result<()> {
        if self.max_retries > 100 || self.timeout_ms == 0 || self.timeout_ms > 86_400_000 {
            return Err(Error::InvalidInput("重试次数或超时期限无效"));
        }
        Ok(())
    }
}

/// 单条调度条目，绑定调度规则、目标处理器标识与业务载荷。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleEntry {
    /// 调度规则（`Once` 或 5 字段 UTC `Cron`）。
    pub schedule: Schedule,
    /// 稳定业务处理器或目标服务/操作标识，最长 256 字节。
    pub handler: String,
    /// 业务编码载荷（例如 protobuf 或 JSON 字节）。
    pub payload: Vec<u8>,
}

impl ScheduleEntry {
    /// 校验处理器标识与载荷大小。
    pub fn validate(&self) -> Result<()> {
        if self.handler.trim().is_empty() || self.handler.len() > 256 {
            return Err(Error::InvalidInput("handler 标识无效"));
        }
        if self.payload.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::InvalidInput("reminder 业务载荷超出上限"));
        }
        Ok(())
    }
}

/// 当前正在执行（`Firing`）或失败快照中的单次触发状态。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerState {
    /// 稳定确定性触发 ID（`job_key:schedule_index:scheduled_at_ms`），重试复用同一 ID。
    pub trigger_id: String,
    /// 命中的调度条目下标。
    pub schedule_index: usize,
    /// 计划触发的业务时刻（Unix 毫秒）。
    pub scheduled_at_ms: i64,
    /// 本次认领触发的业务时刻（Unix 毫秒）。
    pub fired_at_ms: i64,
    /// 本次尝试的过期截止时刻（Unix 毫秒）。
    pub deadline_ms: i64,
    /// 已重试次数（首次触发为 0）。
    pub retry_count: u32,
    /// 人工精确重放代次（正常调度为 0，每次 `replay_failed` 递增）。
    pub replay_generation: u32,
    /// 认领时冻结的处理器标识快照。
    pub handler: String,
    /// 认领时冻结的业务载荷快照。
    pub payload: Vec<u8>,
    /// 认领时对应的任务定义哈希。
    pub definition_hash: String,
}

/// 重试耗尽后保留的失败摘要，供运维排查与精确重放。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureSummary {
    /// 进入失败状态的业务时刻（Unix 毫秒）。
    pub failed_at_ms: i64,
    /// 失败原因摘要。
    pub reason: String,
    /// 失败时的触发快照。
    pub trigger: TriggerState,
}

/// Reminder 单文档完整状态（对应 MongoDB `reminder_jobs` 集合中的单份文档）。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    /// 全局唯一任务键（作为存储主键 `_id`）。
    pub job_key: String,
    /// 一条或多条调度规则。
    pub schedules: Vec<ScheduleEntry>,
    /// 错过触发窗口时的补发策略。
    pub missed_policy: MissedPolicy,
    /// 首次创建时计算初始游标的业务起点（Unix 毫秒）；重复注册不修改。
    pub start_at_ms: i64,
    /// 超时与重试策略。
    pub retry_policy: RetryPolicy,
    /// 当前状态机阶段。
    pub status: JobStatus,
    /// 下次计划触发的业务时刻（Unix 毫秒）。
    pub next_run_at_ms: i64,
    /// 下次计划触发的条目下标。
    pub next_schedule_index: usize,
    /// 乐观锁版本号，每次状态转换递增。
    pub version: i64,
    /// 任务定义哈希，防止并发操作将旧定义结果写回新定义。
    pub definition_hash: String,
    /// 累计人工精确重放次数。
    pub replay_count: u32,
    /// 当前在途触发（仅 `Firing` 时存在）。
    pub active_trigger: Option<TriggerState>,
    /// 最近一次重试耗尽的失败快照。
    pub last_failure: Option<FailureSummary>,
    /// 文档创建时的真实系统审计时间（Unix 毫秒，不参与调度或 CAS）。
    pub created_at_ms: i64,
    /// 文档最近更新时的真实系统审计时间（Unix 毫秒，不参与调度或 CAS）。
    pub updated_at_ms: i64,
}

/// 生成稳定确定性的 `TriggerID`，同一次计划触发及其重试保持不变。
pub fn make_trigger_id(job_key: &str, schedule_index: usize, scheduled_at_ms: i64) -> String {
    format!("{job_key}:{schedule_index}:{scheduled_at_ms}")
}

/// 计算任务定义的确定性 SHA-256 哈希（不含 `start_at_ms` 与运行态字段）。
pub fn compute_definition_hash(
    schedules: &[ScheduleEntry],
    missed_policy: MissedPolicy,
    retry_policy: RetryPolicy,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update((schedules.len() as u64).to_be_bytes());
    for entry in schedules {
        match &entry.schedule {
            Schedule::Once { at_ms } => {
                hasher.update([0u8]);
                hasher.update(at_ms.to_be_bytes());
            }
            Schedule::Cron { expr } => {
                hasher.update([1u8]);
                hasher.update((expr.len() as u64).to_be_bytes());
                hasher.update(expr.as_bytes());
            }
        }
        hasher.update((entry.handler.len() as u64).to_be_bytes());
        hasher.update(entry.handler.as_bytes());
        hasher.update((entry.payload.len() as u64).to_be_bytes());
        hasher.update(&entry.payload);
    }
    hasher.update([match missed_policy {
        MissedPolicy::Skip => 0u8,
        MissedPolicy::FireOnce => 1u8,
        MissedPolicy::FireAll => 2u8,
    }]);
    hasher.update(retry_policy.max_retries.to_be_bytes());
    hasher.update(retry_policy.timeout_ms.to_be_bytes());
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        hex.push(HEX[(byte >> 4) as usize] as char);
        hex.push(HEX[(byte & 0x0f) as usize] as char);
    }
    hex
}
