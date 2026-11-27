//! 线程安全的内存 Reminder 仓储，严格遵循与 MongoDB 相同的单文档 CAS 语义。

use crate::{
    Error, Result,
    model::{FailureSummary, Job, JobStatus, TriggerState},
    schedule::Tick,
    store::{EnsureResult, Store},
};
use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use tok_core::BoxFuture;

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// 内存 Reminder 仓储，适用于单进程开发与高密度并发/跳时单元测试。
#[expect(
    clippy::module_name_repetitions,
    reason = "根重导出保留 MemoryStore 名称以区分 MongoStore 等其他后端"
)]
#[derive(Default)]
pub struct MemoryStore {
    jobs: Mutex<BTreeMap<String, Job>>,
}

impl MemoryStore {
    /// 创建空的内存 Reminder 仓储。
    pub fn new() -> Self {
        Self::default()
    }
}

fn active_matches(
    job: &Job,
    trigger_id: &str,
    expected_version: i64,
    expected_definition_hash: &str,
) -> bool {
    job.status == JobStatus::Firing
        && job.version == expected_version
        && job.definition_hash == expected_definition_hash
        && job
            .active_trigger
            .as_ref()
            .is_some_and(|trigger| trigger.trigger_id == trigger_id)
}

impl Store for MemoryStore {
    fn ensure_job(
        &self,
        mut job: Job,
        next_on_definition_change: Option<Tick>,
    ) -> BoxFuture<'_, Result<EnsureResult>> {
        let result = (|| {
            let mut map = self
                .jobs
                .lock()
                .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))?;
            let now = system_now_ms();
            if let Some(current) = map.get_mut(&job.job_key) {
                if current.definition_hash == job.definition_hash {
                    return Ok(EnsureResult {
                        created: false,
                        changed: false,
                    });
                }
                current.schedules = job.schedules;
                current.missed_policy = job.missed_policy;
                current.retry_policy = job.retry_policy;
                current.definition_hash = job.definition_hash;
                current.version += 1;
                if current.status != JobStatus::Firing
                    && let Some(next) = next_on_definition_change
                {
                    current.next_run_at_ms = next.at_ms;
                    current.next_schedule_index = next.index;
                }
                current.updated_at_ms = now;
                Ok(EnsureResult {
                    created: false,
                    changed: true,
                })
            } else {
                job.created_at_ms = now;
                job.updated_at_ms = now;
                map.insert(job.job_key.clone(), job);
                Ok(EnsureResult {
                    created: true,
                    changed: true,
                })
            }
        })();
        Box::pin(async move { result })
    }

    fn get_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<Option<Job>>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|map| map.get(job_key).cloned());
        Box::pin(async move { result })
    }

    fn list_jobs<'a>(&'a self, job_keys: &'a [String]) -> BoxFuture<'a, Result<Vec<Job>>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|map| {
                if job_keys.is_empty() {
                    map.values().cloned().collect()
                } else {
                    let unique_keys: std::collections::BTreeSet<&str> =
                        job_keys.iter().map(String::as_str).collect();
                    unique_keys
                        .into_iter()
                        .filter_map(|key| map.get(key).cloned())
                        .collect()
                }
            });
        Box::pin(async move { result })
    }

    fn list_due_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|map| {
                let mut due: Vec<Job> = map
                    .values()
                    .filter(|job| job.status == JobStatus::Pending && job.next_run_at_ms <= now_ms)
                    .cloned()
                    .collect();
                due.sort_by(|a, b| {
                    a.next_run_at_ms
                        .cmp(&b.next_run_at_ms)
                        .then_with(|| a.job_key.cmp(&b.job_key))
                });
                due.truncate(limit);
                due
            });
        Box::pin(async move { result })
    }

    fn list_expired_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|map| {
                let mut expired: Vec<Job> = map
                    .values()
                    .filter(|job| {
                        job.status == JobStatus::Firing
                            && job
                                .active_trigger
                                .as_ref()
                                .is_some_and(|t| t.deadline_ms <= now_ms)
                    })
                    .cloned()
                    .collect();
                expired.sort_by(|a, b| {
                    let da = a
                        .active_trigger
                        .as_ref()
                        .map_or(i64::MAX, |t| t.deadline_ms);
                    let db = b
                        .active_trigger
                        .as_ref()
                        .map_or(i64::MAX, |t| t.deadline_ms);
                    da.cmp(&db).then_with(|| a.job_key.cmp(&b.job_key))
                });
                expired.truncate(limit);
                expired
            });
        Box::pin(async move { result })
    }

    fn delete_idle_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if map
                    .get(job_key)
                    .is_some_and(|job| job.status != JobStatus::Firing)
                {
                    map.remove(job_key);
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn delete_active_job<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if map.get(job_key).is_some_and(|job| {
                    active_matches(job, trigger_id, expected_version, expected_definition_hash)
                }) {
                    map.remove(job_key);
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn claim_trigger<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && job.status == JobStatus::Pending
                    && job.version == expected_version
                    && job.definition_hash == expected_definition_hash
                    && job.active_trigger.is_none()
                {
                    job.status = JobStatus::Firing;
                    job.active_trigger = Some(trigger);
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn complete_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && active_matches(job, trigger_id, expected_version, expected_definition_hash)
                {
                    job.status = JobStatus::Pending;
                    job.active_trigger = None;
                    job.next_run_at_ms = next.at_ms;
                    job.next_schedule_index = next.index;
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn claim_retry<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        expected_retry: u32,
        new_deadline_ms: i64,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && active_matches(job, trigger_id, expected_version, expected_definition_hash)
                    && job
                        .active_trigger
                        .as_ref()
                        .is_some_and(|t| t.retry_count == expected_retry)
                {
                    if let Some(trigger) = &mut job.active_trigger {
                        trigger.retry_count += 1;
                        trigger.deadline_ms = new_deadline_ms;
                    }
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn renew_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        new_deadline_ms: i64,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && active_matches(job, trigger_id, expected_version, expected_definition_hash)
                {
                    if let Some(trigger) = &mut job.active_trigger {
                        trigger.deadline_ms = trigger.deadline_ms.max(new_deadline_ms);
                    }
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn fail_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        failure: FailureSummary,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && active_matches(job, trigger_id, expected_version, expected_definition_hash)
                {
                    job.status = JobStatus::Failed;
                    job.active_trigger = None;
                    job.last_failure = Some(failure);
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn recalculate_pending<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && job.status == JobStatus::Pending
                    && job.version == expected_version
                    && job.definition_hash == expected_definition_hash
                {
                    job.next_run_at_ms = next.at_ms;
                    job.next_schedule_index = next.index;
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn resume_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && job.status == JobStatus::Failed
                    && job.version == expected_version
                    && job.definition_hash == expected_definition_hash
                {
                    job.status = JobStatus::Pending;
                    job.next_run_at_ms = next.at_ms;
                    job.next_schedule_index = next.index;
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }

    fn replay_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>> {
        let result = self
            .jobs
            .lock()
            .map_err(|_| Error::Unavailable("内存仓储锁已损坏"))
            .map(|mut map| {
                if let Some(job) = map.get_mut(job_key)
                    && job.status == JobStatus::Failed
                    && job.version == expected_version
                    && job.definition_hash == expected_definition_hash
                {
                    job.status = JobStatus::Firing;
                    job.active_trigger = Some(trigger);
                    job.replay_count += 1;
                    job.version += 1;
                    job.updated_at_ms = system_now_ms();
                    true
                } else {
                    false
                }
            });
        Box::pin(async move { result })
    }
}
