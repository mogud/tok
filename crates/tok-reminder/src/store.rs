//! 存储无关的 Reminder 单文档 CAS 契约；可由内存或 MongoDB 实现。

use crate::{
    Result,
    model::{FailureSummary, Job, TriggerState},
    schedule::Tick,
};
use tok_core::BoxFuture;

/// `ensure_job` 的幂等写入结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnsureResult {
    /// 是否为首次创建。
    pub created: bool,
    /// 定义是否发生变化（首次创建也为 `true`）。
    pub changed: bool,
}

/// Reminder 单文档 CAS 持久化契约。
///
/// 所有写操作都按单文档条件（`job_key + status + version + definition_hash`）原子执行，
/// 无需跨文档事务即可在多副本调度器之间安全竞争认领与推进状态。
pub trait Store: Send + Sync {
    /// 幂等确保任务存在；定义相同时不修改运行态，定义变化时保留 `start_at_ms` 与在途 `active_trigger`。
    fn ensure_job(
        &self,
        job: Job,
        next_on_definition_change: Option<Tick>,
    ) -> BoxFuture<'_, Result<EnsureResult>>;

    /// 按 `job_key` 查询单个任务。
    fn get_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<Option<Job>>>;

    /// 按 `job_keys` 列出任务；`job_keys` 为空时返回全部任务（按 `job_key` 排序）。
    fn list_jobs<'a>(&'a self, job_keys: &'a [String]) -> BoxFuture<'a, Result<Vec<Job>>>;

    /// 列出 `status == Pending && next_run_at_ms <= now_ms` 的到期任务（按到期时间与键排序）。
    fn list_due_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>>;

    /// 列出 `status == Firing && active_trigger.deadline_ms <= now_ms` 的已过期在途任务。
    fn list_expired_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>>;

    /// 删除非 `Firing` 状态的任务。
    fn delete_idle_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<bool>>;

    /// 按完整 CAS 条件原子确认并删除当前 `Firing` 任务。
    fn delete_active_job<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子认领到期 `Pending` 任务：`Pending -> Firing` 并写入 `active_trigger`。
    fn claim_trigger<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子完成 `active_trigger`：`Firing -> Pending`，清空 `active_trigger` 并推进游标。
    fn complete_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子认领超时重试：递增 `retry_count` 与 `version` 并刷新 `deadline_ms`。
    fn claim_retry<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        expected_retry: u32,
        new_deadline_ms: i64,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 长任务进度提交后单调延长当前 `active_trigger.deadline_ms`，不增加 `retry_count`。
    fn renew_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        new_deadline_ms: i64,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 重试耗尽后原子转入 `Failed`，清空 `active_trigger` 并写入 `last_failure` 快照。
    fn fail_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        failure: FailureSummary,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子更新 `Pending` 任务的下次触发游标。
    fn recalculate_pending<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子将 `Failed` 任务恢复为 `Pending` 并设置下次触发游标。
    fn resume_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>>;

    /// 原子将 `Failed` 任务按原失败快照精确重放：`Failed -> Firing`，递增 `replay_count`。
    fn replay_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>>;
}
