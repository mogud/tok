//! `tok-reminder` 核心状态机、策略、并发 CAS 认领与 Tower 处理链集成测试。

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tok_core::{Extensions, service::Identity};
use tok_execution::{Request, Response};
use tok_reminder::{
    AckRequest, Clock, Error, JobStatus, MemoryStore, MissedPolicy, RecalculateRequest,
    RegisterRequest, ReminderService, RenewRequest, ReplayFailedRequest, RetryPolicy, Runner,
    RunnerConfig, Schedule, ScheduleEntry, TriggerOutcome, TriggeredReminder, UnregisterRequest,
};
use tokio_util::sync::CancellationToken;
use tower::{ServiceBuilder, service_fn};

struct VirtualClock {
    now_ms: AtomicI64,
}

impl VirtualClock {
    fn new(start_ms: i64) -> Self {
        Self {
            now_ms: AtomicI64::new(start_ms),
        }
    }

    fn set(&self, ms: i64) {
        self.now_ms.store(ms, Ordering::SeqCst);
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

fn test_identity() -> Identity {
    Identity {
        node_id: "node-1".to_owned(),
        service_name: "rank-service".to_owned(),
    }
}

fn entry(schedule: Schedule, handler: &str, payload: &[u8]) -> ScheduleEntry {
    ScheduleEntry {
        schedule,
        handler: handler.to_owned(),
        payload: payload.to_vec(),
    }
}

/// 2026-01-01T00:00:00Z 的 Unix 毫秒时刻。
const BASE_2026_MS: i64 = 1_767_225_600_000;
const MINUTE_MS: i64 = 60_000;

#[tokio::test]
async fn register_is_idempotent_and_definition_change_during_firing_keeps_active_snapshot() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    let req = RegisterRequest {
        job_key: "season:s1".to_owned(),
        schedules: vec![entry(
            Schedule::Cron {
                expr: "*/5 * * * *".to_owned(),
            },
            "season.tick",
            b"v1",
        )],
        missed_policy: MissedPolicy::FireOnce,
        start_at_ms: Some(BASE_2026_MS),
        retry_policy: RetryPolicy {
            max_retries: 2,
            timeout_ms: 10_000,
        },
    };

    let first = service.register(req.clone()).await.expect("首次注册应成功");
    assert!(first.created);
    assert!(first.changed);

    // 同定义重复注册不改变版本与 start_at_ms
    let mut dup = req.clone();
    dup.start_at_ms = Some(BASE_2026_MS + 10 * MINUTE_MS);
    let second = service.register(dup).await.expect("幂等注册应成功");
    assert!(!second.created);
    assert!(!second.changed);
    let job = service.get("season:s1").await.unwrap().unwrap();
    assert_eq!(job.start_at_ms, BASE_2026_MS);
    assert_eq!(job.version, 1);

    // 异步接管进入 Firing
    let seen = Arc::new(Mutex::new(Vec::<TriggeredReminder>::new()));
    let seen_clone = Arc::clone(&seen);
    let runner = Runner::new(
        service.clone(),
        test_identity(),
        RunnerConfig::default(),
        service_fn(move |req: Request<TriggeredReminder>| {
            let seen = Arc::clone(&seen_clone);
            async move {
                seen.lock().unwrap().push(req.input);
                Ok::<_, Error>(Response::new(TriggerOutcome::AcceptedAsync))
            }
        }),
    )
    .unwrap();

    let stats = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(stats.claimed, 1);
    assert_eq!(stats.accepted_async, 1);

    let firing_job = service.get("season:s1").await.unwrap().unwrap();
    assert_eq!(firing_job.status, JobStatus::Firing);
    let active_tid = firing_job
        .active_trigger
        .as_ref()
        .unwrap()
        .trigger_id
        .clone();

    // 在途期间修改定义：保留 active_trigger 快照与 start_at_ms
    let mut updated_req = req;
    updated_req.schedules = vec![entry(
        Schedule::Cron {
            expr: "*/10 * * * *".to_owned(),
        },
        "season.tick.v2",
        b"v2",
    )];
    let changed = service.register(updated_req).await.unwrap();
    assert!(!changed.created);
    assert!(changed.changed);

    let during_firing = service.get("season:s1").await.unwrap().unwrap();
    assert_eq!(during_firing.status, JobStatus::Firing);
    assert_eq!(during_firing.start_at_ms, BASE_2026_MS);
    assert_eq!(
        during_firing.active_trigger.as_ref().unwrap().payload,
        b"v1"
    );

    // 推进 1 分钟后 ACK：新定义生效，下一次触发跳到 +10min
    clock.advance(MINUTE_MS);
    let acked = service
        .ack(AckRequest {
            job_key: "season:s1".to_owned(),
            trigger_id: active_tid,
            unregister: false,
        })
        .await
        .unwrap();
    assert!(acked);

    let after_ack = service.get("season:s1").await.unwrap().unwrap();
    assert_eq!(after_ack.status, JobStatus::Pending);
    assert_eq!(after_ack.next_run_at_ms, BASE_2026_MS + 10 * MINUTE_MS);
}

#[tokio::test]
async fn once_schedule_auto_deletes_on_completed_and_multi_schedule_orders_by_index() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    let fire_at = BASE_2026_MS + 5_000;
    service
        .register(RegisterRequest {
            job_key: "boss:spawn".to_owned(),
            schedules: vec![
                entry(Schedule::Once { at_ms: fire_at }, "boss.warn", b"0"),
                entry(Schedule::Once { at_ms: fire_at }, "boss.spawn", b"1"),
            ],
            // 即便在默认 FireOnce 策略下，同时间戳的后续 schedule_index 也不应被跳过
            missed_policy: MissedPolicy::FireOnce,
            start_at_ms: Some(BASE_2026_MS),
            retry_policy: RetryPolicy::default(),
        })
        .await
        .unwrap();

    let fired = Arc::new(Mutex::new(Vec::<(usize, String)>::new()));
    let fired_clone = Arc::clone(&fired);
    let runner = Runner::new(
        service.clone(),
        test_identity(),
        RunnerConfig::default(),
        service_fn(move |req: Request<TriggeredReminder>| {
            let fired = Arc::clone(&fired_clone);
            async move {
                fired
                    .lock()
                    .unwrap()
                    .push((req.input.schedule_index, req.input.handler));
                Ok::<_, Error>(Response::new(TriggerOutcome::Completed {
                    unregister: false,
                }))
            }
        }),
    )
    .unwrap();

    clock.set(fire_at);
    // 第一轮触发 index 0，完成后推进到同时间戳的 index 1
    let s1 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(s1.claimed, 1);
    assert_eq!(s1.completed, 1);

    // 第二轮触发 index 1，完成后无后续计划自动删除
    let s2 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(s2.claimed, 1);
    assert_eq!(s2.completed, 1);

    assert_eq!(
        *fired.lock().unwrap(),
        vec![(0, "boss.warn".to_owned()), (1, "boss.spawn".to_owned()),]
    );
    assert!(service.get("boss:spawn").await.unwrap().is_none());
}

#[tokio::test]
async fn missed_policies_skip_fire_once_and_fire_all_behave_as_specified() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    for (key, policy) in [
        ("job:skip", MissedPolicy::Skip),
        ("job:once", MissedPolicy::FireOnce),
        ("job:all", MissedPolicy::FireAll),
    ] {
        service
            .register(RegisterRequest {
                job_key: key.to_owned(),
                schedules: vec![entry(
                    Schedule::Cron {
                        expr: "* * * * *".to_owned(),
                    },
                    "tick",
                    key.as_bytes(),
                )],
                missed_policy: policy,
                start_at_ms: Some(BASE_2026_MS + MINUTE_MS),
                retry_policy: RetryPolicy::default(),
            })
            .await
            .unwrap();
    }

    let seen = Arc::new(Mutex::new(Vec::<(String, i64)>::new()));
    let seen_clone = Arc::clone(&seen);
    let runner = Runner::new(
        service.clone(),
        test_identity(),
        RunnerConfig {
            skip_grace: Duration::from_secs(5),
            ..RunnerConfig::default()
        },
        service_fn(move |req: Request<TriggeredReminder>| {
            let seen = Arc::clone(&seen_clone);
            async move {
                seen.lock()
                    .unwrap()
                    .push((req.input.job_key, req.input.scheduled_at_ms));
                Ok::<_, Error>(Response::new(TriggerOutcome::Completed {
                    unregister: false,
                }))
            }
        }),
    )
    .unwrap();

    // 停机跳到 +3min 30s，错过了 +1min、+2min、+3min 三次触发
    clock.set(BASE_2026_MS + 3 * MINUTE_MS + 30_000);
    let stats1 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(stats1.skipped, 1);
    assert_eq!(stats1.claimed, 2);
    assert_eq!(stats1.completed, 2);

    // job:skip 已跳到 +4min；job:once 触发一次后跳到 +4min；job:all 推进到 +2min
    assert_eq!(
        service
            .get("job:skip")
            .await
            .unwrap()
            .unwrap()
            .next_run_at_ms,
        BASE_2026_MS + 4 * MINUTE_MS
    );
    assert_eq!(
        service
            .get("job:once")
            .await
            .unwrap()
            .unwrap()
            .next_run_at_ms,
        BASE_2026_MS + 4 * MINUTE_MS
    );
    assert_eq!(
        service
            .get("job:all")
            .await
            .unwrap()
            .unwrap()
            .next_run_at_ms,
        BASE_2026_MS + 2 * MINUTE_MS
    );

    // 再次扫描：只有 job:all 继续补发 +2min 与 +3min
    let stats2 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(stats2.claimed, 1);
    let stats3 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(stats3.claimed, 1);
    assert_eq!(
        service
            .get("job:all")
            .await
            .unwrap()
            .unwrap()
            .next_run_at_ms,
        BASE_2026_MS + 4 * MINUTE_MS
    );

    let all_records: Vec<_> = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k == "job:all")
        .map(|(_, ts)| *ts)
        .collect();
    assert_eq!(
        all_records,
        vec![
            BASE_2026_MS + MINUTE_MS,
            BASE_2026_MS + 2 * MINUTE_MS,
            BASE_2026_MS + 3 * MINUTE_MS,
        ]
    );
}

#[tokio::test]
async fn async_renew_extends_deadline_and_timeout_retries_then_fails_and_replays() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    service
        .register(RegisterRequest {
            job_key: "settle:daily".to_owned(),
            schedules: vec![entry(
                Schedule::Cron {
                    expr: "0 * * * *".to_owned(),
                },
                "settle.run",
                b"payload",
            )],
            missed_policy: MissedPolicy::FireOnce,
            start_at_ms: Some(BASE_2026_MS),
            retry_policy: RetryPolicy {
                max_retries: 2,
                timeout_ms: 10_000,
            },
        })
        .await
        .unwrap();

    let attempts = Arc::new(Mutex::new(Vec::<(String, u32, u32)>::new()));
    let attempts_clone = Arc::clone(&attempts);
    let mode = Arc::new(AtomicUsize::new(0)); // 0 = AcceptedAsync, 1 = Completed
    let mode_clone = Arc::clone(&mode);

    let runner = Runner::new(
        service.clone(),
        test_identity(),
        RunnerConfig::default(),
        service_fn(move |req: Request<TriggeredReminder>| {
            let attempts = Arc::clone(&attempts_clone);
            let mode = Arc::clone(&mode_clone);
            async move {
                attempts.lock().unwrap().push((
                    req.input.trigger_id.clone(),
                    req.input.retry_count,
                    req.input.replay_generation,
                ));
                if mode.load(Ordering::SeqCst) == 0 {
                    Ok::<_, Error>(Response::new(TriggerOutcome::AcceptedAsync))
                } else {
                    Ok::<_, Error>(Response::new(TriggerOutcome::Completed {
                        unregister: false,
                    }))
                }
            }
        }),
    )
    .unwrap();

    // 首次触发，deadline = BASE + 10s
    runner.tick_once(CancellationToken::new()).await.unwrap();
    let job = service.get("settle:daily").await.unwrap().unwrap();
    let tid = job.active_trigger.as_ref().unwrap().trigger_id.clone();
    assert_eq!(
        job.active_trigger.as_ref().unwrap().deadline_ms,
        BASE_2026_MS + 10_000
    );

    // 推进 8s 后续租 +15s -> deadline 延长到 BASE + 23s，不递增 retry_count
    clock.advance(8_000);
    let new_deadline = service
        .renew(RenewRequest {
            job_key: "settle:daily".to_owned(),
            trigger_id: tid.clone(),
            extend_by_ms: 15_000,
        })
        .await
        .unwrap();
    assert_eq!(new_deadline, BASE_2026_MS + 23_000);
    let renewed = service.get("settle:daily").await.unwrap().unwrap();
    assert_eq!(renewed.active_trigger.as_ref().unwrap().retry_count, 0);

    // 超过续租期限 -> 重试 1
    clock.set(BASE_2026_MS + 23_000);
    let s1 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(s1.retried, 1);

    // 再次超时 -> 重试 2
    clock.advance(10_000);
    let s2 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(s2.retried, 1);

    // 再次超时 -> 重试耗尽转入 Failed
    clock.advance(10_000);
    let s3 = runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(s3.failed, 1);

    let failed_job = service.get("settle:daily").await.unwrap().unwrap();
    assert_eq!(failed_job.status, JobStatus::Failed);
    assert!(failed_job.active_trigger.is_none());
    let failure = failed_job.last_failure.as_ref().unwrap();
    assert_eq!(failure.trigger.trigger_id, tid);
    assert_eq!(failure.trigger.retry_count, 2);

    // 错误版本号重放被拒绝
    let bad_replay = service
        .replay_failed(ReplayFailedRequest {
            job_key: "settle:daily".to_owned(),
            expected_version: failed_job.version - 1,
            trigger_id: tid.clone(),
        })
        .await;
    assert!(matches!(bad_replay, Err(Error::Conflict(_))));

    // 切换为同步完成并精确重放 -> replay_generation = 1，完成后转回 Pending
    mode.store(1, Ordering::SeqCst);
    let outcome = runner
        .replay_and_dispatch(
            ReplayFailedRequest {
                job_key: "settle:daily".to_owned(),
                expected_version: failed_job.version,
                trigger_id: tid.clone(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(outcome, TriggerOutcome::Completed { unregister: false });

    let recovered = service.get("settle:daily").await.unwrap().unwrap();
    assert_eq!(recovered.status, JobStatus::Pending);
    assert_eq!(recovered.replay_count, 1);

    let log = attempts.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![
            (tid.clone(), 0, 0),
            (tid.clone(), 1, 0),
            (tid.clone(), 2, 0),
            (tid, 0, 1),
        ]
    );
}

#[tokio::test]
async fn unregister_and_recalculate_enforce_firing_and_failed_boundaries() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, Arc::clone(&clock) as Arc<dyn Clock>);

    for key in ["job:firing", "job:pending", "job:failed"] {
        service
            .register(RegisterRequest {
                job_key: key.to_owned(),
                schedules: vec![entry(
                    Schedule::Cron {
                        expr: "*/5 * * * *".to_owned(),
                    },
                    "op",
                    b"",
                )],
                missed_policy: MissedPolicy::FireOnce,
                start_at_ms: Some(if key == "job:pending" {
                    BASE_2026_MS + 5 * MINUTE_MS
                } else {
                    BASE_2026_MS
                }),
                retry_policy: RetryPolicy {
                    max_retries: 0,
                    timeout_ms: 5_000,
                },
            })
            .await
            .unwrap();
    }

    let runner = Runner::new(
        service.clone(),
        test_identity(),
        RunnerConfig::default(),
        service_fn(|_req: Request<TriggeredReminder>| async {
            Ok::<_, Error>(Response::new(TriggerOutcome::AcceptedAsync))
        }),
    )
    .unwrap();

    // job:firing 与 job:failed 都进入 Firing
    runner.tick_once(CancellationToken::new()).await.unwrap();
    // 给 job:firing 续租，让 job:failed 超时转入 Failed
    let firing_tid = service
        .get("job:firing")
        .await
        .unwrap()
        .unwrap()
        .active_trigger
        .unwrap()
        .trigger_id;
    service
        .renew(RenewRequest {
            job_key: "job:firing".to_owned(),
            trigger_id: firing_tid.clone(),
            extend_by_ms: 60_000,
        })
        .await
        .unwrap();

    clock.advance(10_000);
    runner.tick_once(CancellationToken::new()).await.unwrap();
    assert_eq!(
        service.get("job:failed").await.unwrap().unwrap().status,
        JobStatus::Failed
    );

    // 默认 unregister 拒绝 Firing 任务
    let err = service
        .unregister(UnregisterRequest {
            job_key: "job:firing".to_owned(),
            complete_active: false,
            trigger_id: None,
        })
        .await;
    assert_eq!(err, Err(Error::Firing));

    // 全量重算：重算 pending，跳过 failed，延后 firing
    clock.set(BASE_2026_MS + 12 * MINUTE_MS);
    let full = service
        .recalculate(RecalculateRequest::default())
        .await
        .unwrap();
    assert_eq!(full.recalculated, 1);
    assert_eq!(full.resumed_failed, 0);
    assert_eq!(full.deferred_firing, 1);
    assert_eq!(
        service.get("job:failed").await.unwrap().unwrap().status,
        JobStatus::Failed
    );

    // 定向重算：显式指定 job:failed 才恢复为 Pending
    let targeted = service
        .recalculate(RecalculateRequest {
            job_keys: vec!["job:failed".to_owned()],
        })
        .await
        .unwrap();
    assert_eq!(targeted.resumed_failed, 1);
    assert_eq!(
        service.get("job:failed").await.unwrap().unwrap().status,
        JobStatus::Pending
    );

    // complete_active = true 原子删除 Firing 任务
    let deleted = service
        .unregister(UnregisterRequest {
            job_key: "job:firing".to_owned(),
            complete_active: true,
            trigger_id: Some(firing_tid),
        })
        .await
        .unwrap();
    assert!(deleted);
    assert!(service.get("job:firing").await.unwrap().is_none());
}

#[tokio::test]
async fn concurrent_runners_claim_once_and_tower_layer_preserves_context_and_extensions() {
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Marker(&'static str);

    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(VirtualClock::new(BASE_2026_MS));
    let service = ReminderService::with_clock(store, clock);

    service
        .register(RegisterRequest {
            job_key: "race:once".to_owned(),
            schedules: vec![entry(
                Schedule::Once {
                    at_ms: BASE_2026_MS,
                },
                "race.handler",
                b"go",
            )],
            missed_policy: MissedPolicy::FireOnce,
            start_at_ms: Some(BASE_2026_MS),
            retry_policy: RetryPolicy::default(),
        })
        .await
        .unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let make_runner = |counter: Arc<AtomicUsize>| {
        let mut ext = Extensions::default();
        ext.insert(Marker("reminder-ext"));
        let svc = ServiceBuilder::new()
            .map_err(|err: tok_execution::Error<Error>| match err {
                tok_execution::Error::Stopped(reason) => Error::Stopped(reason),
                tok_execution::Error::Inner(inner) => inner,
            })
            .layer(tok_execution::Layer)
            .service(service_fn(move |req: Request<TriggeredReminder>| {
                let counter = Arc::clone(&counter);
                async move {
                    assert_eq!(req.context.service().service_name, "rank-service");
                    assert_eq!(req.context.operation(), "race.handler");
                    assert_eq!(
                        req.extensions().get::<Marker>(),
                        Some(&Marker("reminder-ext"))
                    );
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Error>(Response::new(TriggerOutcome::Completed {
                        unregister: false,
                    }))
                }
            }));
        Runner::new(
            service.clone(),
            test_identity(),
            RunnerConfig::default(),
            svc,
        )
        .unwrap()
        .with_extensions(ext)
    };

    let r1 = make_runner(Arc::clone(&count));
    let r2 = make_runner(Arc::clone(&count));

    let (s1, s2) = tokio::join!(
        r1.tick_once(CancellationToken::new()),
        r2.tick_once(CancellationToken::new())
    );
    let s1 = s1.unwrap();
    let s2 = s2.unwrap();
    assert_eq!(s1.claimed + s2.claimed, 1);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(service.get("race:once").await.unwrap().is_none());
}
