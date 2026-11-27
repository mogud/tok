//! `tok-reminder` MongoDB 单文档 CAS 仓储真实集成测试。

#![cfg(feature = "mongodb")]

use mongodb::Client;
use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tok_core::service::Identity;
use tok_execution::{Request, Response};
use tok_reminder::{
    Clock, Error, JobStatus, MissedPolicy, MongoStore, RegisterRequest, ReminderService,
    RenewRequest, ReplayFailedRequest, RetryPolicy, Runner, RunnerConfig, Schedule, ScheduleEntry,
    TriggerOutcome, TriggeredReminder, UnregisterRequest,
};
use tokio_util::sync::CancellationToken;
use tower::service_fn;

struct VirtualClock {
    now_ms: AtomicI64,
}

impl VirtualClock {
    fn new(start_ms: i64) -> Self {
        Self {
            now_ms: AtomicI64::new(start_ms),
        }
    }

    fn advance(&self, delta_ms: i64) {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl Clock for VirtualClock {
    fn now_ms(&self) -> i64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

fn mongo_url() -> String {
    std::env::var("TOK_TEST_MONGO_URL").unwrap_or_else(|_| "mongodb://127.0.0.1:27017".to_owned())
}

fn mongo_db_name() -> String {
    std::env::var("TOK_TEST_MONGO_DB").unwrap_or_else(|_| "tok_reminder_test".to_owned())
}

#[tokio::test]
#[ignore = "需要真实 MongoDB；通过 just reminder-mongo-test 显式运行"]
async fn mongo_store_enforces_single_document_cas_retry_replay_and_concurrent_claim() {
    let client = Client::with_uri_str(mongo_url())
        .await
        .expect("连接测试 MongoDB 应成功");
    let db = client.database(&mongo_db_name());
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let collection_name = format!("reminder_jobs_test_{suffix}");
    let store = Arc::new(MongoStore::new(&db, &collection_name));
    store.ensure_indexes().await.expect("建立复合索引应成功");

    let base_ms: i64 = 1_767_225_600_000;
    let clock = Arc::new(VirtualClock::new(base_ms));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    // 1. 幂等注册
    let reg = RegisterRequest {
        job_key: "mongo:race".to_owned(),
        schedules: vec![ScheduleEntry {
            schedule: Schedule::Cron {
                expr: "*/5 * * * *".to_owned(),
            },
            handler: "mongo.tick".to_owned(),
            payload: b"hello-mongo".to_vec(),
        }],
        missed_policy: MissedPolicy::FireOnce,
        start_at_ms: Some(base_ms),
        retry_policy: RetryPolicy {
            max_retries: 1,
            timeout_ms: 10_000,
        },
    };
    let first = service.register(reg.clone()).await.unwrap();
    assert!(first.created && first.changed);
    let second = service.register(reg).await.unwrap();
    assert!(!second.created && !second.changed);

    // 2. 双 Runner 并发 CAS 竞争认领，只有一个胜出
    let calls = Arc::new(AtomicUsize::new(0));
    let make_runner = |counter: Arc<AtomicUsize>, node: &str| {
        Runner::new(
            service.clone(),
            Identity {
                node_id: node.to_owned(),
                service_name: "rank-service".to_owned(),
            },
            RunnerConfig::default(),
            service_fn(move |_req: Request<TriggeredReminder>| {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Error>(Response::new(TriggerOutcome::AcceptedAsync))
                }
            }),
        )
        .unwrap()
    };

    let r1 = make_runner(Arc::clone(&calls), "node-1");
    let r2 = make_runner(Arc::clone(&calls), "node-2");
    let (s1, s2) = tokio::join!(
        r1.tick_once(CancellationToken::new()),
        r2.tick_once(CancellationToken::new())
    );
    assert_eq!(s1.unwrap().claimed + s2.unwrap().claimed, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // 3. 单调续租 + 超时重试 + 耗尽转 Failed + 精确重放
    let firing = service.get("mongo:race").await.unwrap().unwrap();
    let tid = firing.active_trigger.as_ref().unwrap().trigger_id.clone();
    let renewed = service
        .renew(RenewRequest {
            job_key: "mongo:race".to_owned(),
            trigger_id: tid.clone(),
            extend_by_ms: 20_000,
        })
        .await
        .unwrap();
    assert_eq!(renewed, base_ms + 20_000);

    clock.advance(20_000);
    let retry_stats = r1.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(retry_stats.retried, 1);

    clock.advance(10_000);
    let fail_stats = r1.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(fail_stats.failed, 1);

    let failed = service.get("mongo:race").await.unwrap().unwrap();
    assert_eq!(failed.status, JobStatus::Failed);
    let replayed = service
        .replay_failed(ReplayFailedRequest {
            job_key: "mongo:race".to_owned(),
            expected_version: failed.version,
            trigger_id: tid.clone(),
        })
        .await
        .unwrap();
    assert_eq!(replayed.replay_generation, 1);

    // 4. complete_active 原子删除
    let deleted = service
        .unregister(UnregisterRequest {
            job_key: "mongo:race".to_owned(),
            complete_active: true,
            trigger_id: Some(tid),
        })
        .await
        .unwrap();
    assert!(deleted);
    assert!(service.get("mongo:race").await.unwrap().is_none());

    // 清理临时测试集合
    db.collection::<mongodb::bson::Document>(&collection_name)
        .drop()
        .await
        .expect("清理临时测试集合应成功");
}
