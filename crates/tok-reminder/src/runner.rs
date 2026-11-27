//! 基于 Tower `Service` 与 `tok-execution` 上下文契约的 Reminder 后台调度驱动器。

use crate::{
    Error, Result,
    model::{FailureSummary, Job, MissedPolicy, TriggerState, make_trigger_id},
    schedule::ScheduleGroup,
    service::{AckRequest, ReminderService, ReplayFailedRequest},
};
use std::{sync::Arc, time::Duration};
use tok_core::{Extensions, service::Identity};
use tok_execution::{Context, Request, Response};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;
use tower::{Service, ServiceExt};

/// 调度器向业务处理链派发的单次触发载荷。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggeredReminder {
    /// 全局唯一任务键。
    pub job_key: String,
    /// 稳定确定性触发 ID（重试与精确重放复用同一 ID）。
    pub trigger_id: String,
    /// 命中的调度条目下标。
    pub schedule_index: usize,
    /// 计划触发的业务时刻（Unix 毫秒）。
    pub scheduled_at_ms: i64,
    /// 本次认领的业务时刻（Unix 毫秒）。
    pub fired_at_ms: i64,
    /// 本次尝试的过期截止时刻（Unix 毫秒）。
    pub deadline_ms: i64,
    /// 当前已重试次数（首次触发为 0）。
    pub retry_count: u32,
    /// 人工精确重放代次（正常调度为 0）。
    pub replay_generation: u32,
    /// 目标业务处理器标识。
    pub handler: String,
    /// 认领时冻结的业务载荷。
    pub payload: Vec<u8>,
}

impl TriggeredReminder {
    /// 从单文档中的 [`TriggerState`] 构造触发事件载荷。
    pub fn from_state(job_key: impl Into<String>, trigger: &TriggerState) -> Self {
        Self {
            job_key: job_key.into(),
            trigger_id: trigger.trigger_id.clone(),
            schedule_index: trigger.schedule_index,
            scheduled_at_ms: trigger.scheduled_at_ms,
            fired_at_ms: trigger.fired_at_ms,
            deadline_ms: trigger.deadline_ms,
            retry_count: trigger.retry_count,
            replay_generation: trigger.replay_generation,
            handler: trigger.handler.clone(),
            payload: trigger.payload.clone(),
        }
    }
}

/// 业务处理链返回给调度器的执行结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerOutcome {
    /// 同步处理已完成，由调度器自动执行 ACK。
    Completed {
        /// 为 `true` 时在 ACK 阶段原子删除任务，不再调度后续周期。
        unregister: bool,
    },
    /// 业务已异步接管，调度器不自动 ACK；业务方需后续显式调用 `renew` 与 `ack`。
    AcceptedAsync,
}

/// 调度驱动器运行参数。
#[expect(
    clippy::module_name_repetitions,
    reason = "根重导出保留 RunnerConfig 名称以区分其他模块配置"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunnerConfig {
    /// 轮询扫描间隔（默认 500ms）。
    pub tick_interval: Duration,
    /// 每轮扫描最多拉取的到期/过期任务数（默认 64）。
    pub batch_size: usize,
    /// 同时派发执行的并发上限（默认 16）。
    pub max_concurrency: usize,
    /// `MissedPolicy::Skip` 策略允许的迟到容忍窗口（默认 1s）。
    pub skip_grace: Duration,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(500),
            batch_size: 64,
            max_concurrency: 16,
            skip_grace: Duration::from_secs(1),
        }
    }
}

impl RunnerConfig {
    /// 校验配置参数非零。
    pub fn validate(&self) -> Result<()> {
        if self.tick_interval.is_zero() || self.batch_size == 0 || self.max_concurrency == 0 {
            return Err(Error::InvalidInput(
                "RunnerConfig 轮询间隔、批大小与并发上限必须大于 0",
            ));
        }
        Ok(())
    }
}

/// 单次扫描轮次的执行统计，便于观测与确定性测试断言。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TickStats {
    /// 本轮成功 CAS 认领的新到期触发数。
    pub claimed: usize,
    /// 本轮成功 CAS 认领的超时重试数。
    pub retried: usize,
    /// 本轮因重试耗尽转入 `Failed` 的任务数。
    pub failed: usize,
    /// 本轮因 `MissedPolicy::Skip` 超过容忍窗口而直接跳过的任务数。
    pub skipped: usize,
    /// 本轮同步完成并自动 ACK 的触发数。
    pub completed: usize,
    /// 本轮由业务异步接管（等待手动 ACK）的触发数。
    pub accepted_async: usize,
    /// 本轮业务派发返回错误的次数（任务保持 `Firing`，等待超时重试）。
    pub dispatch_errors: usize,
}

/// Reminder 后台轮询与派发驱动器。
///
/// 驱动器每次触发都会建立独立的新 [`Context`]（预算受限于 `deadline_ms - now_ms`），
/// 并通过可组合的 Tower `Service<Request<TriggeredReminder>>` 派发给业务处理器或中间件栈。
pub struct Runner<S> {
    service: ReminderService,
    identity: Identity,
    extensions: Extensions,
    config: RunnerConfig,
    handler: S,
}

impl<S> Runner<S>
where
    S: Service<Request<TriggeredReminder>, Response = Response<TriggerOutcome>, Error = Error>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    /// 创建 Reminder 驱动器并校验本地服务身份与配置。
    pub fn new(
        service: ReminderService,
        identity: Identity,
        config: RunnerConfig,
        handler: S,
    ) -> Result<Self> {
        if identity.node_id.trim().is_empty() || identity.service_name.trim().is_empty() {
            return Err(Error::InvalidInput("Runner 服务身份不能为空"));
        }
        config.validate()?;
        Ok(Self {
            service,
            identity,
            extensions: Extensions::default(),
            config,
            handler,
        })
    }

    /// 为每次触发请求安装固定的本地请求扩展模板（例如共享依赖或元信息）。
    pub fn with_extensions(mut self, extensions: Extensions) -> Self {
        self.extensions = extensions;
        self
    }

    /// 返回关联的 [`ReminderService`]。
    pub fn service(&self) -> &ReminderService {
        &self.service
    }

    /// 精确重放单条 `Failed` 任务并立即通过当前处理链派发。
    pub async fn replay_and_dispatch(
        &self,
        request: ReplayFailedRequest,
        cancellation: CancellationToken,
    ) -> Result<TriggerOutcome> {
        let job_key = request.job_key.clone();
        let trigger = self.service.replay_failed(request).await?;
        let triggered = TriggeredReminder::from_state(job_key, &trigger);
        self.dispatch_one(triggered, cancellation).await
    }

    /// 执行单轮扫描（先处理过期在途重试/失败，再认领到期 `Pending` 任务）并等待本轮派发完成。
    ///
    /// 本方法对虚拟时钟单元测试友好，调用方推进时钟后可直接调用 `tick_once` 验证精确状态机转换。
    pub async fn tick_once(&self, cancellation: CancellationToken) -> Result<TickStats> {
        let mut stats = TickStats::default();
        let mut to_dispatch = Vec::new();
        let now_ms = self.service.clock().now_ms();
        let store = self.service.store();

        // 1. 扫描过期 Firing 任务：重试或耗尽转 Failed
        let expired = store
            .list_expired_jobs(now_ms, self.config.batch_size)
            .await?;
        for job in expired {
            if cancellation.is_cancelled() {
                break;
            }
            self.process_expired_job(job, now_ms, &mut stats, &mut to_dispatch)
                .await?;
        }

        // 2. 扫描到期 Pending 任务：Skip 跳过或 CAS 认领
        let due = store.list_due_jobs(now_ms, self.config.batch_size).await?;
        for job in due {
            if cancellation.is_cancelled() {
                break;
            }
            self.process_due_job(job, now_ms, &mut stats, &mut to_dispatch)
                .await?;
        }

        // 3. 在有界并发下派发已认领的触发
        if !to_dispatch.is_empty() {
            let semaphore = Arc::new(Semaphore::new(self.config.max_concurrency));
            let mut join_set = JoinSet::new();
            for triggered in to_dispatch {
                let permit = Arc::clone(&semaphore)
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::Unavailable("并发信号量已关闭"))?;
                let service = self.service.clone();
                let identity = self.identity.clone();
                let extensions = self.extensions.clone();
                let handler = self.handler.clone();
                let token = cancellation.child_token();
                join_set.spawn(async move {
                    let _permit = permit;
                    dispatch_with(service, identity, extensions, handler, triggered, token).await
                });
            }

            while let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok(Ok(TriggerOutcome::Completed { .. })) => {
                        stats.completed += 1;
                    }
                    Ok(Ok(TriggerOutcome::AcceptedAsync)) => {
                        stats.accepted_async += 1;
                    }
                    Ok(Err(error)) => {
                        stats.dispatch_errors += 1;
                        tracing::warn!(%error, "reminder 触发派发失败，等待到期重试");
                    }
                    Err(join_error) => {
                        stats.dispatch_errors += 1;
                        tracing::error!(%join_error, "reminder 派发任务异常中止");
                    }
                }
            }
        }

        Ok(stats)
    }

    /// 启动后台轮询循环，直到 `shutdown` 取消并完成当前批次收敛。
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let mut ticker = interval(self.config.tick_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    return Ok(());
                }
                _ = ticker.tick() => {
                    if let Err(error) = self.tick_once(shutdown.child_token()).await {
                        tracing::warn!(%error, "reminder 扫描轮次执行失败");
                    }
                }
            }
        }
    }

    async fn process_expired_job(
        &self,
        job: Job,
        now_ms: i64,
        stats: &mut TickStats,
        to_dispatch: &mut Vec<TriggeredReminder>,
    ) -> Result<()> {
        let Some(active) = job.active_trigger.as_ref() else {
            return Ok(());
        };
        let store = self.service.store();
        if active.retry_count < job.retry_policy.max_retries {
            let timeout_ms = i64::try_from(job.retry_policy.timeout_ms).unwrap_or(i64::MAX);
            let new_deadline_ms = now_ms.saturating_add(timeout_ms);
            let claimed = store
                .claim_retry(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                    active.retry_count,
                    new_deadline_ms,
                )
                .await?;
            if claimed {
                stats.retried += 1;
                metrics::counter!("tok_reminder_retries_total").increment(1);
                let mut retried_state = active.clone();
                retried_state.retry_count += 1;
                retried_state.deadline_ms = new_deadline_ms;
                to_dispatch.push(TriggeredReminder::from_state(job.job_key, &retried_state));
            }
        } else {
            let failure = FailureSummary {
                failed_at_ms: now_ms,
                reason: format!(
                    "触发 {} 超过最大重试次数 {}",
                    active.trigger_id, job.retry_policy.max_retries
                ),
                trigger: active.clone(),
            };
            let failed = store
                .fail_trigger(
                    &job.job_key,
                    &active.trigger_id,
                    job.version,
                    &job.definition_hash,
                    failure,
                )
                .await?;
            if failed {
                stats.failed += 1;
                metrics::counter!("tok_reminder_failures_total").increment(1);
                tracing::error!(
                    job_key = %job.job_key,
                    trigger_id = %active.trigger_id,
                    retries = active.retry_count,
                    "reminder 触发重试耗尽，已转入 Failed"
                );
            }
        }
        Ok(())
    }

    async fn process_due_job(
        &self,
        job: Job,
        now_ms: i64,
        stats: &mut TickStats,
        to_dispatch: &mut Vec<TriggeredReminder>,
    ) -> Result<()> {
        let store = self.service.store();
        let skip_grace_ms = i64::try_from(self.config.skip_grace.as_millis()).unwrap_or(i64::MAX);
        if job.missed_policy == MissedPolicy::Skip
            && now_ms.saturating_sub(job.next_run_at_ms) > skip_grace_ms
        {
            let group = ScheduleGroup::compile(job.schedules.iter().map(|entry| &entry.schedule))?;
            if let Some(next) = group.next_from(now_ms.saturating_add(1)) {
                if store
                    .recalculate_pending(&job.job_key, job.version, &job.definition_hash, next)
                    .await?
                {
                    stats.skipped += 1;
                    metrics::counter!("tok_reminder_triggers_total", "result" => "skipped")
                        .increment(1);
                }
            } else if store.delete_idle_job(&job.job_key).await? {
                stats.skipped += 1;
                metrics::counter!("tok_reminder_triggers_total", "result" => "skipped")
                    .increment(1);
            }
            return Ok(());
        }

        let Some(entry) = job.schedules.get(job.next_schedule_index) else {
            return Err(Error::Conflict("next_schedule_index 超出调度规则范围"));
        };
        let timeout_ms = i64::try_from(job.retry_policy.timeout_ms).unwrap_or(i64::MAX);
        let trigger = TriggerState {
            trigger_id: make_trigger_id(&job.job_key, job.next_schedule_index, job.next_run_at_ms),
            schedule_index: job.next_schedule_index,
            scheduled_at_ms: job.next_run_at_ms,
            fired_at_ms: now_ms,
            deadline_ms: now_ms.saturating_add(timeout_ms),
            retry_count: 0,
            replay_generation: 0,
            handler: entry.handler.clone(),
            payload: entry.payload.clone(),
            definition_hash: job.definition_hash.clone(),
        };

        let claimed = store
            .claim_trigger(
                &job.job_key,
                job.version,
                &job.definition_hash,
                trigger.clone(),
            )
            .await?;
        if claimed {
            stats.claimed += 1;
            to_dispatch.push(TriggeredReminder::from_state(job.job_key, &trigger));
        }
        Ok(())
    }

    async fn dispatch_one(
        &self,
        triggered: TriggeredReminder,
        cancellation: CancellationToken,
    ) -> Result<TriggerOutcome> {
        dispatch_with(
            self.service.clone(),
            self.identity.clone(),
            self.extensions.clone(),
            self.handler.clone(),
            triggered,
            cancellation,
        )
        .await
    }
}

async fn dispatch_with<S>(
    service: ReminderService,
    identity: Identity,
    extensions: Extensions,
    mut handler: S,
    triggered: TriggeredReminder,
    cancellation: CancellationToken,
) -> Result<TriggerOutcome>
where
    S: Service<Request<TriggeredReminder>, Response = Response<TriggerOutcome>, Error = Error>
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    let now_ms = service.clock().now_ms();
    let remaining_ms = u64::try_from((triggered.deadline_ms - now_ms).max(1)).unwrap_or(1);
    let context = Context::new(
        identity,
        triggered.handler.clone(),
        Duration::from_millis(remaining_ms),
        cancellation,
    )
    .map_err(|_| Error::InvalidInput("构造 reminder 执行上下文失败"))?;

    let job_key = triggered.job_key.clone();
    let trigger_id = triggered.trigger_id.clone();
    let request = Request::from_parts(context, triggered, extensions);

    let response = handler.ready().await?.call(request).await;
    match response {
        Ok(resp) => match resp.output {
            TriggerOutcome::Completed { unregister } => {
                service
                    .ack(AckRequest {
                        job_key,
                        trigger_id,
                        unregister,
                    })
                    .await?;
                metrics::counter!("tok_reminder_triggers_total", "result" => "completed")
                    .increment(1);
                Ok(TriggerOutcome::Completed { unregister })
            }
            TriggerOutcome::AcceptedAsync => {
                metrics::counter!("tok_reminder_triggers_total", "result" => "accepted_async")
                    .increment(1);
                Ok(TriggerOutcome::AcceptedAsync)
            }
        },
        Err(error) => {
            metrics::counter!("tok_reminder_triggers_total", "result" => "error").increment(1);
            Err(error)
        }
    }
}
