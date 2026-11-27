//! 基于 MongoDB 单文档 CAS 与复合索引的 Reminder 持久化仓储实现。

use crate::{
    Error, Result,
    model::{
        FailureSummary, Job, JobStatus, MissedPolicy, RetryPolicy, ScheduleEntry, TriggerState,
    },
    schedule::{Schedule, Tick},
    store::{EnsureResult, Store},
};
use futures_util::TryStreamExt;
use mongodb::{
    Collection, Database, IndexModel,
    bson::{self, Binary, Bson, doc, spec::BinarySubtype},
    error::{Error as MongoError, ErrorKind, WriteFailure},
    options::IndexOptions,
};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use tok_core::BoxFuture;

/// 默认 MongoDB 集合名。
pub const DEFAULT_COLLECTION_NAME: &str = "reminder_jobs";

const STATUS_PENDING: &str = "Pending";
const STATUS_FIRING: &str = "Firing";
const STATUS_FAILED: &str = "Failed";
const DUPLICATE_KEY_ERROR_CODE: i32 = 11000;
const ENSURE_MAX_RETRIES: usize = 5;

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn is_duplicate_key(error: &MongoError) -> bool {
    match error.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(write_err)) => {
            write_err.code == DUPLICATE_KEY_ERROR_CODE
        }
        ErrorKind::Command(cmd_err) => cmd_err.code == DUPLICATE_KEY_ERROR_CODE,
        _ => false,
    }
}

fn map_mongo_err(error: &MongoError) -> Error {
    tracing::warn!(error_kind = ?error.kind, "MongoDB reminder 仓储操作失败");
    Error::Unavailable("MongoDB 仓储操作失败")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ScheduleEntryDoc {
    schedule: Schedule,
    handler: String,
    payload: Binary,
}

impl From<&ScheduleEntry> for ScheduleEntryDoc {
    fn from(entry: &ScheduleEntry) -> Self {
        Self {
            schedule: entry.schedule.clone(),
            handler: entry.handler.clone(),
            payload: Binary {
                subtype: BinarySubtype::Generic,
                bytes: entry.payload.clone(),
            },
        }
    }
}

impl From<ScheduleEntryDoc> for ScheduleEntry {
    fn from(doc: ScheduleEntryDoc) -> Self {
        Self {
            schedule: doc.schedule,
            handler: doc.handler,
            payload: doc.payload.bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct RetryPolicyDoc {
    max_retries: i64,
    timeout_ms: i64,
}

impl From<RetryPolicy> for RetryPolicyDoc {
    fn from(policy: RetryPolicy) -> Self {
        Self {
            max_retries: i64::from(policy.max_retries),
            timeout_ms: i64::try_from(policy.timeout_ms).unwrap_or(i64::MAX),
        }
    }
}

impl TryFrom<RetryPolicyDoc> for RetryPolicy {
    type Error = Error;

    fn try_from(doc: RetryPolicyDoc) -> Result<Self> {
        let max_retries = u32::try_from(doc.max_retries)
            .map_err(|_| Error::Unavailable("文档 max_retries 无效"))?;
        let timeout_ms = u64::try_from(doc.timeout_ms)
            .map_err(|_| Error::Unavailable("文档 timeout_ms 无效"))?;
        Ok(Self {
            max_retries,
            timeout_ms,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TriggerStateDoc {
    trigger_id: String,
    schedule_index: i64,
    scheduled_at_ms: i64,
    fired_at_ms: i64,
    deadline_ms: i64,
    retry_count: i64,
    replay_generation: i64,
    handler: String,
    payload: Binary,
    definition_hash: String,
}

impl From<&TriggerState> for TriggerStateDoc {
    fn from(state: &TriggerState) -> Self {
        Self {
            trigger_id: state.trigger_id.clone(),
            schedule_index: i64::try_from(state.schedule_index).unwrap_or(i64::MAX),
            scheduled_at_ms: state.scheduled_at_ms,
            fired_at_ms: state.fired_at_ms,
            deadline_ms: state.deadline_ms,
            retry_count: i64::from(state.retry_count),
            replay_generation: i64::from(state.replay_generation),
            handler: state.handler.clone(),
            payload: Binary {
                subtype: BinarySubtype::Generic,
                bytes: state.payload.clone(),
            },
            definition_hash: state.definition_hash.clone(),
        }
    }
}

impl TryFrom<TriggerStateDoc> for TriggerState {
    type Error = Error;

    fn try_from(doc: TriggerStateDoc) -> Result<Self> {
        Ok(Self {
            trigger_id: doc.trigger_id,
            schedule_index: usize::try_from(doc.schedule_index)
                .map_err(|_| Error::Unavailable("文档 schedule_index 无效"))?,
            scheduled_at_ms: doc.scheduled_at_ms,
            fired_at_ms: doc.fired_at_ms,
            deadline_ms: doc.deadline_ms,
            retry_count: u32::try_from(doc.retry_count)
                .map_err(|_| Error::Unavailable("文档 retry_count 无效"))?,
            replay_generation: u32::try_from(doc.replay_generation)
                .map_err(|_| Error::Unavailable("文档 replay_generation 无效"))?,
            handler: doc.handler,
            payload: doc.payload.bytes,
            definition_hash: doc.definition_hash,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FailureSummaryDoc {
    failed_at_ms: i64,
    reason: String,
    trigger: TriggerStateDoc,
}

impl From<&FailureSummary> for FailureSummaryDoc {
    fn from(summary: &FailureSummary) -> Self {
        Self {
            failed_at_ms: summary.failed_at_ms,
            reason: summary.reason.clone(),
            trigger: TriggerStateDoc::from(&summary.trigger),
        }
    }
}

impl TryFrom<FailureSummaryDoc> for FailureSummary {
    type Error = Error;

    fn try_from(doc: FailureSummaryDoc) -> Result<Self> {
        Ok(Self {
            failed_at_ms: doc.failed_at_ms,
            reason: doc.reason,
            trigger: TriggerState::try_from(doc.trigger)?,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct JobDoc {
    #[serde(rename = "_id")]
    job_key: String,
    schedules: Vec<ScheduleEntryDoc>,
    missed_policy: MissedPolicy,
    start_at_ms: i64,
    retry_policy: RetryPolicyDoc,
    status: JobStatus,
    next_run_at_ms: i64,
    next_schedule_index: i64,
    version: i64,
    definition_hash: String,
    replay_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_trigger: Option<TriggerStateDoc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_failure: Option<FailureSummaryDoc>,
    created_at_ms: i64,
    updated_at_ms: i64,
}

impl From<&Job> for JobDoc {
    fn from(job: &Job) -> Self {
        Self {
            job_key: job.job_key.clone(),
            schedules: job.schedules.iter().map(ScheduleEntryDoc::from).collect(),
            missed_policy: job.missed_policy,
            start_at_ms: job.start_at_ms,
            retry_policy: RetryPolicyDoc::from(job.retry_policy),
            status: job.status,
            next_run_at_ms: job.next_run_at_ms,
            next_schedule_index: i64::try_from(job.next_schedule_index).unwrap_or(i64::MAX),
            version: job.version,
            definition_hash: job.definition_hash.clone(),
            replay_count: i64::from(job.replay_count),
            active_trigger: job.active_trigger.as_ref().map(TriggerStateDoc::from),
            last_failure: job.last_failure.as_ref().map(FailureSummaryDoc::from),
            created_at_ms: job.created_at_ms,
            updated_at_ms: job.updated_at_ms,
        }
    }
}

impl TryFrom<JobDoc> for Job {
    type Error = Error;

    fn try_from(doc: JobDoc) -> Result<Self> {
        Ok(Self {
            job_key: doc.job_key,
            schedules: doc.schedules.into_iter().map(ScheduleEntry::from).collect(),
            missed_policy: doc.missed_policy,
            start_at_ms: doc.start_at_ms,
            retry_policy: RetryPolicy::try_from(doc.retry_policy)?,
            status: doc.status,
            next_run_at_ms: doc.next_run_at_ms,
            next_schedule_index: usize::try_from(doc.next_schedule_index)
                .map_err(|_| Error::Unavailable("文档 next_schedule_index 无效"))?,
            version: doc.version,
            definition_hash: doc.definition_hash,
            replay_count: u32::try_from(doc.replay_count)
                .map_err(|_| Error::Unavailable("文档 replay_count 无效"))?,
            active_trigger: doc.active_trigger.map(TriggerState::try_from).transpose()?,
            last_failure: doc.last_failure.map(FailureSummary::try_from).transpose()?,
            created_at_ms: doc.created_at_ms,
            updated_at_ms: doc.updated_at_ms,
        })
    }
}

fn to_bson_value<T: Serialize>(value: &T) -> Result<Bson> {
    bson::to_bson(value).map_err(|_| Error::Unavailable("MongoDB 文档编码失败"))
}

fn required_indexes() -> Vec<IndexModel> {
    vec![
        IndexModel::builder()
            .keys(doc! { "status": 1, "next_run_at_ms": 1, "_id": 1 })
            .options(
                IndexOptions::builder()
                    .name("idx_reminder_due".to_owned())
                    .build(),
            )
            .build(),
        IndexModel::builder()
            .keys(doc! { "status": 1, "active_trigger.deadline_ms": 1, "_id": 1 })
            .options(
                IndexOptions::builder()
                    .name("idx_reminder_expired".to_owned())
                    .build(),
            )
            .build(),
    ]
}

/// 基于 MongoDB 的单文档 CAS Reminder 仓储。
///
/// 使用 `_id` 作为 `job_key` 主键，并通过 `ensure_indexes` 建立到期与过期扫描复合索引，
/// 无需多文档事务即可支持多副本调度器并发竞争认领。
#[expect(
    clippy::module_name_repetitions,
    reason = "根重导出保留 MongoStore 名称以区分 MemoryStore"
)]
#[derive(Clone)]
pub struct MongoStore {
    collection: Collection<JobDoc>,
}

impl MongoStore {
    /// 使用默认集合名 `reminder_jobs` 创建 MongoDB 仓储。
    pub fn with_default_collection(database: &Database) -> Self {
        Self::new(database, DEFAULT_COLLECTION_NAME)
    }

    /// 使用指定数据库与集合名创建 MongoDB 仓储。
    pub fn new(database: &Database, collection_name: &str) -> Self {
        Self {
            collection: database.collection::<JobDoc>(collection_name),
        }
    }

    /// 幂等创建到期与过期扫描所需的复合索引（服务启动阶段调用一次）。
    pub async fn ensure_indexes(&self) -> Result<()> {
        self.collection
            .create_indexes(required_indexes())
            .await
            .map_err(|error| map_mongo_err(&error))?;
        Ok(())
    }
}

impl Store for MongoStore {
    fn ensure_job(
        &self,
        mut job: Job,
        next_on_definition_change: Option<Tick>,
    ) -> BoxFuture<'_, Result<EnsureResult>> {
        Box::pin(async move {
            let now = system_now_ms();
            job.created_at_ms = now;
            job.updated_at_ms = now;
            let insert_doc = JobDoc::from(&job);

            match self.collection.insert_one(&insert_doc).await {
                Ok(_) => {
                    return Ok(EnsureResult {
                        created: true,
                        changed: true,
                    });
                }
                Err(error) if is_duplicate_key(&error) => {}
                Err(error) => return Err(map_mongo_err(&error)),
            }

            let schedules_bson = to_bson_value(&insert_doc.schedules)?;
            let missed_policy_bson = to_bson_value(&insert_doc.missed_policy)?;
            let retry_policy_bson = to_bson_value(&insert_doc.retry_policy)?;

            for _ in 0..ENSURE_MAX_RETRIES {
                let Some(current) = self
                    .collection
                    .find_one(doc! { "_id": &job.job_key })
                    .await
                    .map_err(|error| map_mongo_err(&error))?
                else {
                    // 并发刚删除，重试插入
                    match self.collection.insert_one(&insert_doc).await {
                        Ok(_) => {
                            return Ok(EnsureResult {
                                created: true,
                                changed: true,
                            });
                        }
                        Err(error) if is_duplicate_key(&error) => continue,
                        Err(error) => return Err(map_mongo_err(&error)),
                    }
                };

                if current.definition_hash == job.definition_hash {
                    return Ok(EnsureResult {
                        created: false,
                        changed: false,
                    });
                }

                let mut set_doc = doc! {
                    "schedules": schedules_bson.clone(),
                    "missed_policy": missed_policy_bson.clone(),
                    "retry_policy": retry_policy_bson.clone(),
                    "definition_hash": &job.definition_hash,
                    "updated_at_ms": system_now_ms(),
                };
                if current.status != JobStatus::Firing
                    && let Some(next) = next_on_definition_change
                {
                    set_doc.insert("next_run_at_ms", next.at_ms);
                    set_doc.insert(
                        "next_schedule_index",
                        i64::try_from(next.index).unwrap_or(i64::MAX),
                    );
                }

                let filter = doc! {
                    "_id": &job.job_key,
                    "version": current.version,
                    "definition_hash": &current.definition_hash,
                };
                let update = doc! {
                    "$set": set_doc,
                    "$inc": { "version": 1i64 },
                };
                let res = self
                    .collection
                    .update_one(filter, update)
                    .await
                    .map_err(|error| map_mongo_err(&error))?;
                if res.modified_count == 1 {
                    return Ok(EnsureResult {
                        created: false,
                        changed: true,
                    });
                }
            }

            Err(Error::Conflict("并发更新任务定义冲突，请重试"))
        })
    }

    fn get_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<Option<Job>>> {
        Box::pin(async move {
            let doc = self
                .collection
                .find_one(doc! { "_id": job_key })
                .await
                .map_err(|error| map_mongo_err(&error))?;
            doc.map(Job::try_from).transpose()
        })
    }

    fn list_jobs<'a>(&'a self, job_keys: &'a [String]) -> BoxFuture<'a, Result<Vec<Job>>> {
        Box::pin(async move {
            let filter = if job_keys.is_empty() {
                doc! {}
            } else {
                doc! { "_id": { "$in": job_keys } }
            };
            let cursor = self
                .collection
                .find(filter)
                .sort(doc! { "_id": 1 })
                .await
                .map_err(|error| map_mongo_err(&error))?;
            let docs: Vec<JobDoc> = cursor
                .try_collect()
                .await
                .map_err(|error| map_mongo_err(&error))?;
            docs.into_iter().map(Job::try_from).collect()
        })
    }

    fn list_due_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>> {
        Box::pin(async move {
            if limit == 0 {
                return Ok(Vec::new());
            }
            let cursor = self
                .collection
                .find(doc! {
                    "status": STATUS_PENDING,
                    "next_run_at_ms": { "$lte": now_ms },
                })
                .sort(doc! { "next_run_at_ms": 1, "_id": 1 })
                .limit(i64::try_from(limit).unwrap_or(i64::MAX))
                .await
                .map_err(|error| map_mongo_err(&error))?;
            let docs: Vec<JobDoc> = cursor
                .try_collect()
                .await
                .map_err(|error| map_mongo_err(&error))?;
            docs.into_iter().map(Job::try_from).collect()
        })
    }

    fn list_expired_jobs(&self, now_ms: i64, limit: usize) -> BoxFuture<'_, Result<Vec<Job>>> {
        Box::pin(async move {
            if limit == 0 {
                return Ok(Vec::new());
            }
            let cursor = self
                .collection
                .find(doc! {
                    "status": STATUS_FIRING,
                    "active_trigger.deadline_ms": { "$lte": now_ms },
                })
                .sort(doc! { "active_trigger.deadline_ms": 1, "_id": 1 })
                .limit(i64::try_from(limit).unwrap_or(i64::MAX))
                .await
                .map_err(|error| map_mongo_err(&error))?;
            let docs: Vec<JobDoc> = cursor
                .try_collect()
                .await
                .map_err(|error| map_mongo_err(&error))?;
            docs.into_iter().map(Job::try_from).collect()
        })
    }

    fn delete_idle_job<'a>(&'a self, job_key: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .delete_one(doc! {
                    "_id": job_key,
                    "status": { "$ne": STATUS_FIRING },
                })
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.deleted_count > 0)
        })
    }

    fn delete_active_job<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .delete_one(doc! {
                    "_id": job_key,
                    "status": STATUS_FIRING,
                    "version": expected_version,
                    "definition_hash": expected_definition_hash,
                    "active_trigger.trigger_id": trigger_id,
                })
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.deleted_count > 0)
        })
    }

    fn claim_trigger<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let trigger_bson = to_bson_value(&TriggerStateDoc::from(&trigger))?;
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_PENDING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger": { "$exists": false },
                    },
                    doc! {
                        "$set": {
                            "status": STATUS_FIRING,
                            "active_trigger": trigger_bson,
                            "updated_at_ms": system_now_ms(),
                        },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn complete_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FIRING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger.trigger_id": trigger_id,
                    },
                    doc! {
                        "$set": {
                            "status": STATUS_PENDING,
                            "next_run_at_ms": next.at_ms,
                            "next_schedule_index": i64::try_from(next.index).unwrap_or(i64::MAX),
                            "updated_at_ms": system_now_ms(),
                        },
                        "$unset": { "active_trigger": "" },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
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
        Box::pin(async move {
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FIRING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger.trigger_id": trigger_id,
                        "active_trigger.retry_count": i64::from(expected_retry),
                    },
                    doc! {
                        "$set": {
                            "active_trigger.deadline_ms": new_deadline_ms,
                            "updated_at_ms": system_now_ms(),
                        },
                        "$inc": {
                            "version": 1i64,
                            "active_trigger.retry_count": 1i64,
                        },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn renew_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        new_deadline_ms: i64,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FIRING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger.trigger_id": trigger_id,
                    },
                    doc! {
                        "$max": { "active_trigger.deadline_ms": new_deadline_ms },
                        "$set": { "updated_at_ms": system_now_ms() },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn fail_trigger<'a>(
        &'a self,
        job_key: &'a str,
        trigger_id: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        failure: FailureSummary,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let failure_bson = to_bson_value(&FailureSummaryDoc::from(&failure))?;
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FIRING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger.trigger_id": trigger_id,
                    },
                    doc! {
                        "$set": {
                            "status": STATUS_FAILED,
                            "last_failure": failure_bson,
                            "updated_at_ms": system_now_ms(),
                        },
                        "$unset": { "active_trigger": "" },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn recalculate_pending<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_PENDING,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                        "active_trigger": { "$exists": false },
                    },
                    doc! {
                        "$set": {
                            "next_run_at_ms": next.at_ms,
                            "next_schedule_index": i64::try_from(next.index).unwrap_or(i64::MAX),
                            "updated_at_ms": system_now_ms(),
                        },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn resume_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        next: Tick,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FAILED,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                    },
                    doc! {
                        "$set": {
                            "status": STATUS_PENDING,
                            "next_run_at_ms": next.at_ms,
                            "next_schedule_index": i64::try_from(next.index).unwrap_or(i64::MAX),
                            "updated_at_ms": system_now_ms(),
                        },
                        "$inc": { "version": 1i64 },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }

    fn replay_failed<'a>(
        &'a self,
        job_key: &'a str,
        expected_version: i64,
        expected_definition_hash: &'a str,
        trigger: TriggerState,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let trigger_bson = to_bson_value(&TriggerStateDoc::from(&trigger))?;
            let res = self
                .collection
                .update_one(
                    doc! {
                        "_id": job_key,
                        "status": STATUS_FAILED,
                        "version": expected_version,
                        "definition_hash": expected_definition_hash,
                    },
                    doc! {
                        "$set": {
                            "status": STATUS_FIRING,
                            "active_trigger": trigger_bson,
                            "updated_at_ms": system_now_ms(),
                        },
                        "$inc": {
                            "version": 1i64,
                            "replay_count": 1i64,
                        },
                    },
                )
                .await
                .map_err(|error| map_mongo_err(&error))?;
            Ok(res.modified_count == 1)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{compute_definition_hash, make_trigger_id};

    #[test]
    fn job_doc_bson_roundtrip_preserves_all_fields() {
        let schedules = vec![
            ScheduleEntry {
                schedule: Schedule::Once {
                    at_ms: 1_767_225_600_000,
                },
                handler: "season.open".to_owned(),
                payload: vec![0, 1, 2, 255],
            },
            ScheduleEntry {
                schedule: Schedule::Cron {
                    expr: "0 0 * * *".to_owned(),
                },
                handler: "season.daily".to_owned(),
                payload: b"daily".to_vec(),
            },
        ];
        let retry_policy = RetryPolicy {
            max_retries: 3,
            timeout_ms: 15_000,
        };
        let def_hash = compute_definition_hash(&schedules, MissedPolicy::FireOnce, retry_policy);
        let trigger = TriggerState {
            trigger_id: make_trigger_id("season:s1", 0, 1_767_225_600_000),
            schedule_index: 0,
            scheduled_at_ms: 1_767_225_600_000,
            fired_at_ms: 1_767_225_600_100,
            deadline_ms: 1_767_225_615_100,
            retry_count: 1,
            replay_generation: 2,
            handler: "season.open".to_owned(),
            payload: vec![0, 1, 2, 255],
            definition_hash: def_hash.clone(),
        };
        let job = Job {
            job_key: "season:s1".to_owned(),
            schedules,
            missed_policy: MissedPolicy::FireOnce,
            start_at_ms: 1_767_225_600_000,
            retry_policy,
            status: JobStatus::Firing,
            next_run_at_ms: 1_767_225_600_000,
            next_schedule_index: 0,
            version: 7,
            definition_hash: def_hash,
            replay_count: 2,
            active_trigger: Some(trigger.clone()),
            last_failure: Some(FailureSummary {
                failed_at_ms: 1_767_225_620_000,
                reason: "超时".to_owned(),
                trigger,
            }),
            created_at_ms: 1_767_225_000_000,
            updated_at_ms: 1_767_225_600_100,
        };

        let doc = JobDoc::from(&job);
        let bson_doc = bson::to_document(&doc).expect("序列化为 BSON 文档应成功");
        assert_eq!(bson_doc.get_str("_id").unwrap(), "season:s1");
        assert_eq!(bson_doc.get_str("status").unwrap(), STATUS_FIRING);

        let decoded_doc: JobDoc = bson::from_document(bson_doc).expect("从 BSON 反序列化应成功");
        let restored = Job::try_from(decoded_doc).expect("转换为 Job 应成功");
        assert_eq!(restored, job);
    }

    #[test]
    fn required_indexes_cover_due_and_expired_queries() {
        let indexes = required_indexes();
        assert_eq!(indexes.len(), 2);
        let names: Vec<_> = indexes
            .iter()
            .filter_map(|idx| idx.options.as_ref().and_then(|opt| opt.name.as_deref()))
            .collect();
        assert_eq!(names, vec!["idx_reminder_due", "idx_reminder_expired"]);
    }
}
