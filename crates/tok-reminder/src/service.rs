//! Reminder 管理服务：注册、注销、ACK、续租、重算游标与失败精确重放。

use crate::{
    Clock, Error, Result, SystemClock,
    model::{
        Job, JobStatus, MAX_SCHEDULES_PER_JOB, MissedPolicy, RetryPolicy, ScheduleEntry,
        TriggerState, compute_definition_hash,
    },
    schedule::{ScheduleGroup, Tick},
    store::{EnsureResult, Store},
};
use std::sync::Arc;

/// 任务键最大字节长度。
pub const MAX_JOB_KEY_BYTES: usize = 256;
/// 单次续租允许的最大延长毫秒数（24 小时）。
pub const MAX_RENEW_EXTEND_MS: u64 = 86_400_000;

fn validate_job_key(job_key: &str) -> Result<()> {
    if job_key.trim().is_empty() || job_key.len() > MAX_JOB_KEY_BYTES {
        return Err(Error::InvalidInput("job_key 不能为空且不得超过 256 字节"));
    }
    Ok(())
}

/// 幂等注册或更新 Reminder 任务的请求。
#[derive(Clone, Debug)]
pub struct RegisterRequest {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 一条或多条调度规则及载荷。
    pub schedules: Vec<ScheduleEntry>,
    /// 错过触发窗口时的补发策略。
    pub missed_policy: MissedPolicy,
    /// 首次创建时计算初始游标的业务起点（Unix 毫秒）；省略时使用当前业务时钟，重复注册不覆盖。
    pub start_at_ms: Option<i64>,
    /// 超时与重试策略。
    pub retry_policy: RetryPolicy,
}

/// 注销 Reminder 任务的请求。
#[derive(Clone, Debug)]
pub struct UnregisterRequest {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 任务处于 `Firing` 时是否原子确认并直接删除；默认 `false` 返回 [`Error::Firing`]。
    pub complete_active: bool,
    /// 可选的在途触发 ID 校验；`complete_active = true` 且提供该值时要求精确匹配。
    pub trigger_id: Option<String>,
}

/// 确认单次触发完成的请求。
#[derive(Clone, Debug)]
pub struct AckRequest {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 本次触发的稳定 `TriggerID`。
    pub trigger_id: String,
    /// 为 `true` 时原子删除当前任务，不再转回 `Pending`。
    pub unregister: bool,
}

/// 为当前在途触发单调延长截止期限的请求。
#[derive(Clone, Debug)]
pub struct RenewRequest {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 本次触发的稳定 `TriggerID`。
    pub trigger_id: String,
    /// 从当前业务时刻起至少延长到的时长（毫秒），不会缩短已有期限。
    pub extend_by_ms: u64,
}

/// 重算任务游标的请求（适用于业务时钟跳转、停机恢复或定向恢复 `Failed` 任务）。
#[derive(Clone, Debug, Default)]
pub struct RecalculateRequest {
    /// 指定重算的任务键；为空时扫描全部任务（跳过 `Failed`），非空时允许恢复指定 `Failed` 任务。
    pub job_keys: Vec<String>,
}

/// 游标重算统计结果。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecalculateReply {
    /// 成功更新下次触发游标的 `Pending` 任务数。
    pub recalculated: usize,
    /// 成功从 `Failed` 恢复为 `Pending` 的任务数（仅定向重算触发）。
    pub resumed_failed: usize,
    /// 当前处于 `Firing` 而延后到下次 ACK 再重算的任务数。
    pub deferred_firing: usize,
    /// 因无未来计划且策略为 `Skip` 而自动清理的已完成任务数。
    pub deleted_completed: usize,
}

/// 精确重放单条 `Failed` 任务的请求。
#[derive(Clone, Debug)]
pub struct ReplayFailedRequest {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 期望的文档乐观锁版本号，防止误重放。
    pub expected_version: i64,
    /// 期望重放的失败触发 ID，必须与 `last_failure.trigger.trigger_id` 一致。
    pub trigger_id: String,
}

/// Reminder 管理与状态推进服务。
///
/// 本服务本身无本地持久状态，所有变更通过 [`Store`] 单文档 CAS 原子落盘，
/// 可在多个公共服务副本或与 [`crate::Runner`] 之间安全共享克隆。
#[expect(
    clippy::module_name_repetitions,
    reason = "根重导出与领域角色保留 ReminderService 名称"
)]
#[derive(Clone)]
pub struct ReminderService {
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
}

impl ReminderService {
    /// 使用真实系统时钟创建 Reminder 服务。
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self::with_clock(store, Arc::new(SystemClock))
    }

    /// 使用指定业务时钟创建 Reminder 服务（支持跳时测试或游戏虚拟时钟）。
    pub fn with_clock(store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Self {
        Self { store, clock }
    }

    /// 返回底层仓储句柄。
    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }

    /// 返回当前业务时钟句柄。
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// 幂等注册或更新 Reminder 任务。
    ///
    /// - 定义哈希与已存在任务完全一致时，不修改运行态与游标；
    /// - 定义变化时保留首次创建时的 `start_at_ms`；若任务正处于 `Firing`，
    ///   保留当前在途触发快照，待下次 ACK 时按新定义推进游标。
    pub async fn register(&self, request: RegisterRequest) -> Result<EnsureResult> {
        validate_job_key(&request.job_key)?;
        if request.schedules.is_empty() || request.schedules.len() > MAX_SCHEDULES_PER_JOB {
            return Err(Error::InvalidInput("调度规则数量无效"));
        }
        for entry in &request.schedules {
            entry.validate()?;
        }
        request.retry_policy.validate()?;

        let group = ScheduleGroup::compile(request.schedules.iter().map(|entry| &entry.schedule))?;
        let now_ms = self.clock.now_ms();
        let start_at_ms = request.start_at_ms.unwrap_or(now_ms);
        let first_tick = group.next_from(start_at_ms).ok_or(Error::InvalidInput(
            "调度规则在起始时刻之后没有可触发时间点",
        ))?;
        let next_on_definition_change = group.next_from(now_ms);
        let definition_hash = compute_definition_hash(
            &request.schedules,
            request.missed_policy,
            request.retry_policy,
        );

        let job = Job {
            job_key: request.job_key,
            schedules: request.schedules,
            missed_policy: request.missed_policy,
            start_at_ms,
            retry_policy: request.retry_policy,
            status: JobStatus::Pending,
            next_run_at_ms: first_tick.at_ms,
            next_schedule_index: first_tick.index,
            version: 1,
            definition_hash,
            replay_count: 0,
            active_trigger: None,
            last_failure: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        };

        self.store.ensure_job(job, next_on_definition_change).await
    }

    /// 注销 Reminder 任务；任务不存在时幂等返回 `Ok(false)`。
    pub async fn unregister(&self, request: UnregisterRequest) -> Result<bool> {
        validate_job_key(&request.job_key)?;
        let Some(job) = self.store.get_job(&request.job_key).await? else {
            return Ok(false);
        };
        if job.status == JobStatus::Firing {
            if !request.complete_active {
                return Err(Error::Firing);
            }
            let active = job
                .active_trigger
                .as_ref()
                .ok_or(Error::Conflict("Firing 状态缺少 active_trigger"))?;
            if let Some(expected_tid) = request.trigger_id.as_deref()
                && active.trigger_id != expected_tid
            {
                return Err(Error::Conflict("trigger_id 与当前在途触发不匹配"));
            }
            return self
                .store
                .delete_active_job(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                )
                .await;
        }
        self.store.delete_idle_job(&job.job_key).await
    }

    /// 确认单次触发完成；任务已删除或已确认时幂等返回 `Ok(false)`。
    ///
    /// 若 `request.unregister` 为 `true`，或按当前调度规则已无后续触发时刻（例如 `Schedule::Once`），
    /// 本方法将原子删除该任务，不会再转回 `Pending`。
    pub async fn ack(&self, request: AckRequest) -> Result<bool> {
        validate_job_key(&request.job_key)?;
        if request.trigger_id.trim().is_empty() {
            return Err(Error::InvalidInput("trigger_id 不能为空"));
        }
        let Some(job) = self.store.get_job(&request.job_key).await? else {
            return Ok(false);
        };
        if job.status != JobStatus::Firing {
            return Ok(false);
        }
        let Some(active) = job.active_trigger.as_ref() else {
            return Ok(false);
        };
        if active.trigger_id != request.trigger_id {
            return Ok(false);
        }

        if request.unregister {
            return self
                .store
                .delete_active_job(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                )
                .await;
        }

        let group = ScheduleGroup::compile(job.schedules.iter().map(|entry| &entry.schedule))?;
        let now_ms = self.clock.now_ms();
        let next_tick = if active.definition_hash != job.definition_hash {
            group.next_from(now_ms)
        } else {
            let cursor = Tick {
                at_ms: active.scheduled_at_ms,
                index: active.schedule_index,
            };
            match job.missed_policy {
                MissedPolicy::FireAll => group.next_after(cursor),
                MissedPolicy::FireOnce | MissedPolicy::Skip => match group.next_after(cursor) {
                    // 同时间戳的后续 schedule_index 属于当前触发点的一部分，不视为错过窗口。
                    Some(tick) if tick.at_ms == active.scheduled_at_ms || tick.at_ms > now_ms => {
                        Some(tick)
                    }
                    Some(_) => group.next_from(now_ms.saturating_add(1)),
                    None => None,
                },
            }
        };

        if let Some(next) = next_tick {
            self.store
                .complete_trigger(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                    next,
                )
                .await
        } else {
            self.store
                .delete_active_job(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                )
                .await
        }
    }

    /// 为长任务单调延长当前在途触发的截止期限，不递增 `retry_count`。
    pub async fn renew(&self, request: RenewRequest) -> Result<i64> {
        validate_job_key(&request.job_key)?;
        if request.trigger_id.trim().is_empty() {
            return Err(Error::InvalidInput("trigger_id 不能为空"));
        }
        if request.extend_by_ms == 0 || request.extend_by_ms > MAX_RENEW_EXTEND_MS {
            return Err(Error::InvalidInput("续租时长无效"));
        }
        let job = self
            .store
            .get_job(&request.job_key)
            .await?
            .ok_or(Error::NotFound)?;
        if job.status != JobStatus::Firing {
            return Err(Error::Conflict("任务当前不处于 Firing 状态"));
        }
        let active = job
            .active_trigger
            .as_ref()
            .ok_or(Error::Conflict("Firing 状态缺少 active_trigger"))?;
        if active.trigger_id != request.trigger_id {
            return Err(Error::Conflict("trigger_id 与当前在途触发不匹配"));
        }

        let now_ms = self.clock.now_ms();
        let candidate =
            now_ms.saturating_add(i64::try_from(request.extend_by_ms).unwrap_or(i64::MAX));
        let new_deadline_ms = active.deadline_ms.max(candidate);
        if new_deadline_ms == active.deadline_ms {
            return Ok(new_deadline_ms);
        }

        let updated = self
            .store
            .renew_trigger(
                &job.job_key,
                &active.trigger_id,
                job.version,
                &job.definition_hash,
                new_deadline_ms,
            )
            .await?;
        if !updated {
            return Err(Error::Conflict("续租时任务状态已变化"));
        }
        Ok(new_deadline_ms)
    }

    /// 按当前业务时钟重算任务游标。
    ///
    /// - 全量重算（`job_keys` 为空）只重算 `Pending` 任务，自动跳过 `Failed` 任务；
    /// - 定向重算（`job_keys` 非空）允许将指定的 `Failed` 任务恢复为 `Pending`；
    /// - 处于 `Firing` 的任务延后至下次 ACK 重算，并计入 `deferred_firing`。
    pub async fn recalculate(&self, request: RecalculateRequest) -> Result<RecalculateReply> {
        let explicit = !request.job_keys.is_empty();
        let jobs = self.store.list_jobs(&request.job_keys).await?;
        let now_ms = self.clock.now_ms();
        let mut reply = RecalculateReply::default();

        for job in jobs {
            match job.status {
                JobStatus::Firing => {
                    reply.deferred_firing += 1;
                }
                JobStatus::Failed => {
                    if !explicit {
                        continue;
                    }
                    let group =
                        ScheduleGroup::compile(job.schedules.iter().map(|entry| &entry.schedule))?;
                    if let Some(next) = group.next_from(now_ms)
                        && self
                            .store
                            .resume_failed(&job.job_key, job.version, &job.definition_hash, next)
                            .await?
                    {
                        reply.resumed_failed += 1;
                    }
                }
                JobStatus::Pending => {
                    let group =
                        ScheduleGroup::compile(job.schedules.iter().map(|entry| &entry.schedule))?;
                    if let Some(next) = group.next_from(now_ms) {
                        if self
                            .store
                            .recalculate_pending(
                                &job.job_key,
                                job.version,
                                &job.definition_hash,
                                next,
                            )
                            .await?
                        {
                            reply.recalculated += 1;
                        }
                    } else if job.missed_policy == MissedPolicy::Skip
                        && self.store.delete_idle_job(&job.job_key).await?
                    {
                        reply.deleted_completed += 1;
                    }
                }
            }
        }

        Ok(reply)
    }

    /// 按 `job_key + expected_version + trigger_id` 精确重放一条 `Failed` 任务。
    ///
    /// 成功后状态由 `Failed -> Firing`，沿用原失败快照的 `trigger_id`、`handler` 与 `payload`，
    /// 重置 `retry_count = 0` 并递增 `replay_generation`。
    pub async fn replay_failed(&self, request: ReplayFailedRequest) -> Result<TriggerState> {
        validate_job_key(&request.job_key)?;
        if request.trigger_id.trim().is_empty() {
            return Err(Error::InvalidInput("trigger_id 不能为空"));
        }
        let job = self
            .store
            .get_job(&request.job_key)
            .await?
            .ok_or(Error::NotFound)?;
        if job.status != JobStatus::Failed {
            return Err(Error::Conflict("仅 Failed 状态支持精确重放"));
        }
        if job.version != request.expected_version {
            return Err(Error::Conflict("expected_version 与当前文档版本不匹配"));
        }
        let failure = job
            .last_failure
            .as_ref()
            .ok_or(Error::Conflict("任务缺少失败快照，无法重放"))?;
        if failure.trigger.trigger_id != request.trigger_id {
            return Err(Error::Conflict("trigger_id 与失败快照不匹配"));
        }

        let now_ms = self.clock.now_ms();
        let timeout_ms = i64::try_from(job.retry_policy.timeout_ms).unwrap_or(i64::MAX);
        let mut trigger = failure.trigger.clone();
        trigger.fired_at_ms = now_ms;
        trigger.deadline_ms = now_ms.saturating_add(timeout_ms);
        trigger.retry_count = 0;
        trigger.replay_generation = job.replay_count.saturating_add(1);
        trigger.definition_hash.clone_from(&job.definition_hash);

        let updated = self
            .store
            .replay_failed(
                &job.job_key,
                job.version,
                &job.definition_hash,
                trigger.clone(),
            )
            .await?;
        if !updated {
            return Err(Error::Conflict("重放时任务状态已变化"));
        }
        Ok(trigger)
    }

    /// 查询单个 Reminder 任务。
    pub async fn get(&self, job_key: &str) -> Result<Option<Job>> {
        validate_job_key(job_key)?;
        self.store.get_job(job_key).await
    }

    /// 列出指定或全部 Reminder 任务。
    pub async fn list(&self, job_keys: &[String]) -> Result<Vec<Job>> {
        self.store.list_jobs(job_keys).await
    }
}
