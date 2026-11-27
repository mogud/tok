//! 公共服务 Reminder 集成示例：结合生命周期监督、Tower 执行保护、请求级锁与同步/异步双模式触发。
#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::{
    collections::HashSet,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tok::{
    application::CancellationToken,
    core::{
        Extensions,
        lock::{Backend as LockBackend, Key as LockKey},
        service::Identity,
    },
    execution::{Layer as ExecutionLayer, Request, Response},
    infra::locks::Memory as MemoryLocks,
    lifecycle::{
        Builder, Factory, Init, InitFuture,
        task::{BoxError, Task},
    },
    reminder::{
        AckRequest, Clock, Error as ReminderError, MemoryStore, MissedPolicy, RegisterRequest,
        ReminderService, RenewRequest, RetryPolicy, Runner, RunnerConfig, Schedule, ScheduleEntry,
        SystemClock, TriggerOutcome, TriggeredReminder,
    },
};
use tokio::sync::oneshot;
use tower::{ServiceBuilder, service_fn};

#[derive(Clone, Default)]
struct SettlementState {
    /// 以 `trigger_id` 做业务幂等去重，适配至少一次触发语义。
    settled_triggers: Arc<Mutex<HashSet<String>>>,
}

#[derive(Clone)]
struct DoneSignal {
    tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl DoneSignal {
    fn notify(&self) {
        if let Ok(mut guard) = self.tx.lock()
            && let Some(tx) = guard.take()
            && tx.send(()).is_err()
        {
            eprintln!("[rank-service] 示例等待端已提前关闭");
        }
    }
}

fn rank_service_factory(init: Init) -> InitFuture {
    Box::pin(async move {
        let store = Arc::new(MemoryStore::new());
        let service = ReminderService::new(store);
        let locks: Arc<dyn LockBackend> = Arc::new(MemoryLocks::new(64)?);
        let state = SettlementState::default();
        let done = init
            .extensions
            .get::<DoneSignal>()
            .cloned()
            .ok_or_else(|| io::Error::other("缺少示例完成信号"))?;

        let now_ms = SystemClock.now_ms();
        // 1. 一次性赛季结算任务（同步完成 -> 自动 ACK 并自动删除）
        service
            .register(RegisterRequest {
                job_key: "season:s1:settle".to_owned(),
                schedules: vec![ScheduleEntry {
                    schedule: Schedule::Once { at_ms: now_ms + 30 },
                    handler: "season.settle".to_owned(),
                    payload: b"s1".to_vec(),
                }],
                missed_policy: MissedPolicy::FireOnce,
                start_at_ms: Some(now_ms),
                retry_policy: RetryPolicy {
                    max_retries: 2,
                    timeout_ms: 5_000,
                },
            })
            .await?;

        // 2. 长异步发奖任务（AcceptedAsync -> 后台续租并显式 ack(unregister = true)）
        service
            .register(RegisterRequest {
                job_key: "season:s1:reward_mail".to_owned(),
                schedules: vec![ScheduleEntry {
                    schedule: Schedule::Once { at_ms: now_ms + 50 },
                    handler: "season.reward_mail".to_owned(),
                    payload: b"s1-mail".to_vec(),
                }],
                missed_policy: MissedPolicy::FireOnce,
                start_at_ms: Some(now_ms),
                retry_policy: RetryPolicy {
                    max_retries: 2,
                    timeout_ms: 5_000,
                },
            })
            .await?;

        let service_for_handler = service.clone();
        let tasks_for_handler = init.service.tasks();
        let locks_for_handler = Arc::clone(&locks);
        let state_for_handler = state.clone();
        let done_for_handler = done.clone();

        let handler = ServiceBuilder::new()
            .map_err(|err: tok::execution::Error<ReminderError>| match err {
                tok::execution::Error::Stopped(reason) => ReminderError::Stopped(reason),
                tok::execution::Error::Inner(inner) => inner,
            })
            .layer(ExecutionLayer)
            .service(service_fn(move |req: Request<TriggeredReminder>| {
                let service = service_for_handler.clone();
                let tasks = tasks_for_handler.clone();
                let locks = Arc::clone(&locks_for_handler);
                let state = state_for_handler.clone();
                let done = done_for_handler.clone();
                async move {
                    let triggered = req.input;
                    let season_id = String::from_utf8_lossy(&triggered.payload).into_owned();
                    let lease = locks
                        .acquire(
                            LockKey {
                                namespace: "rank-season".to_owned(),
                                bid: season_id,
                            },
                            Duration::from_millis(500),
                            Duration::from_secs(3),
                        )
                        .await
                        .map_err(|_| ReminderError::Unavailable("获取赛季互斥锁失败"))?;

                    let outcome = match triggered.handler.as_str() {
                        "season.settle" => {
                            let inserted = state
                                .settled_triggers
                                .lock()
                                .map_err(|_| ReminderError::Unavailable("状态锁已损坏"))?
                                .insert(triggered.trigger_id.clone());
                            if inserted {
                                println!(
                                    "[rank-service] 同步完成赛季结算: job={} trigger_id={}",
                                    triggered.job_key, triggered.trigger_id
                                );
                            }
                            TriggerOutcome::Completed { unregister: false }
                        }
                        "season.reward_mail" => {
                            let job_key = triggered.job_key.clone();
                            let trigger_id = triggered.trigger_id.clone();
                            tasks
                                .launch(
                                    "reward-mail-batch",
                                    Box::pin(async move {
                                        // 模拟分批处理并单调续租，完成后显式 ACK 注销
                                        tokio::time::sleep(Duration::from_millis(20)).await;
                                        let _ = service
                                            .renew(RenewRequest {
                                                job_key: job_key.clone(),
                                                trigger_id: trigger_id.clone(),
                                                extend_by_ms: 5_000,
                                            })
                                            .await?;
                                        tokio::time::sleep(Duration::from_millis(20)).await;
                                        let acked = service
                                            .ack(AckRequest {
                                                job_key: job_key.clone(),
                                                trigger_id: trigger_id.clone(),
                                                unregister: true,
                                            })
                                            .await?;
                                        println!(
                                            "[rank-service] 异步发奖批次完成并显式 ACK: job={} acked={}",
                                            job_key, acked
                                        );
                                        done.notify();
                                        Ok(())
                                    }),
                                )
                                .await
                                .map_err(|_| ReminderError::Unavailable("提交异步发奖任务失败"))?;
                            TriggerOutcome::AcceptedAsync
                        }
                        _ => return Err(ReminderError::InvalidInput("未知 reminder handler")),
                    };

                    if let Err(error) = lease.release().await {
                        eprintln!("[rank-service] 释放赛季互斥锁失败（依赖 TTL 兜底）：{error}");
                    }
                    Ok::<_, ReminderError>(Response::new(outcome))
                }
            }));

        let runner = Runner::new(
            service.clone(),
            init.identity.clone(),
            RunnerConfig {
                tick_interval: Duration::from_millis(20),
                batch_size: 16,
                max_concurrency: 4,
                skip_grace: Duration::from_secs(1),
            },
            handler,
        )?;

        let stop = init.service.cancellation();
        init.service
            .tasks()
            .launch(
                "reminder-runner",
                Box::pin(async move {
                    runner.run(stop).await?;
                    Ok(())
                }),
            )
            .await?;

        Ok(Box::pin(async move {
            init.service.cancellation().cancelled().await;
            // 验证两条一次性任务都已完成并自动/显式清理
            let remaining = service.list(&[]).await?;
            if !remaining.is_empty() {
                return Err(
                    Box::new(io::Error::other("退出时仍有未清理的 reminder 任务")) as BoxError,
                );
            }
            Ok(())
        }) as Task)
    })
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let timeout = Duration::from_secs(3);
    let (tx, rx) = oneshot::channel();
    let mut extensions = Extensions::default();
    extensions.insert(DoneSignal {
        tx: Arc::new(Mutex::new(Some(tx))),
    });

    let builder = Builder::new(
        Identity {
            node_id: "local".to_owned(),
            service_name: "rank-service".to_owned(),
        },
        4,
        CancellationToken::new(),
    )?;
    let handle = builder.handle();
    let factory: Arc<dyn Factory> = Arc::new(rank_service_factory as fn(Init) -> InitFuture);
    let prepared = builder.build(factory, extensions, timeout).await?;
    let running = prepared.start();
    let run_task = tokio::spawn(running.run(timeout));

    tokio::time::timeout(timeout, rx)
        .await
        .map_err(|_| io::Error::other("等待 reminder 示例完成超时"))??;

    handle.request_stop();
    run_task.await??;
    handle.wait_finished().await;
    println!("公共服务 Reminder 生命周期、执行保护、互斥锁与同步/异步触发验证通过");
    Ok(())
}
