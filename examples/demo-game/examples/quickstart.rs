//! Hello World 同构服务组装示例：网关服务与后台 Reminder 服务均实现同一 `tok::Service` 契约，
//! 通过 `app.mount(...)` 统一挂载，仅在 `setup` 中安装各自所需组件。
#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tok::{
    AppConfig, Service, ServiceContext, StopContext,
    application::Application,
    core::BoxFuture,
    execution::{Request, Response},
    gateway::{
        ErrorCode, GatewayError,
        codec::{FrameCodec, VERSION},
        logic::{AuthenticatedIdentity, auth},
        protocol::{BusinessRequest, Frame, LoginRequest, frame::Content},
    },
    infra::ownership::MemoryOwnership,
    lifecycle::task::BoxError,
    reminder::{
        Clock, MemoryStore, MissedPolicy, RegisterRequest, ReminderService, RetryPolicy,
        RunnerConfig, Schedule, ScheduleEntry, SystemClock, TriggerOutcome, TriggeredReminder,
    },
    session::{
        LogicalMessage, MessageKind, SessionError,
        logic::{Input, Output, Pipeline, Reply},
    },
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tower::service_fn;

/// 网关服务：实现统一 `tok::Service`，在 `setup` 中安装 TCP Logic Gateway 组件。
struct EchoGateway;

impl Service for EchoGateway {
    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let authenticator = auth::Service::new(service_fn(|req: Request<String>| async move {
                Ok::<_, GatewayError>(Response::new(AuthenticatedIdentity {
                    subject_id: req.input,
                }))
            }));
            let pipeline = Pipeline::from_service(service_fn(|req: Request<Input>| async move {
                match req.input {
                    Input::Request(input) => {
                        let mut body = b"hello: ".to_vec();
                        body.extend_from_slice(&input.message.body);
                        Ok::<_, SessionError>(Response::new(Output::Request(Reply {
                            response: Some(LogicalMessage {
                                kind: MessageKind::Response,
                                message_id: input.message.message_id,
                                request_id: input.message.request_id,
                                server_seq: None,
                                error_code: 0,
                                body,
                            }),
                            timers: None,
                        })))
                    }
                    _ => Err(ErrorCode::InvalidState.into()),
                }
            }));
            let _sessions = ctx
                .install_tcp_logic_gateway(
                    authenticator,
                    Arc::new(MemoryOwnership::new(64)?),
                    pipeline,
                )
                .await?;
            Ok(())
        })
    }

    fn on_stop<'a>(self: Arc<Self>, ctx: &'a StopContext) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            println!("[{}] 优雅停服清理完成", ctx.identity().service_name);
            Ok(())
        })
    }
}

/// 后台定时服务：实现同一 `tok::Service`，在 `setup` 中安装 Reminder 调度组件。
struct WelcomeReminder {
    fired: Arc<AtomicBool>,
}

impl Service for WelcomeReminder {
    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let service = ReminderService::new(Arc::new(MemoryStore::new()));
            let now_ms = SystemClock.now_ms();
            service
                .register(RegisterRequest {
                    job_key: "quickstart:welcome".to_owned(),
                    schedules: vec![ScheduleEntry {
                        schedule: Schedule::Once { at_ms: now_ms + 25 },
                        handler: "welcome.fire".to_owned(),
                        payload: b"tok".to_vec(),
                    }],
                    missed_policy: MissedPolicy::FireOnce,
                    start_at_ms: Some(now_ms),
                    retry_policy: RetryPolicy::default(),
                })
                .await?;

            let fired = Arc::clone(&self.fired);
            ctx.install_reminder(
                service,
                RunnerConfig {
                    tick_interval: Duration::from_millis(15),
                    ..RunnerConfig::default()
                },
                service_fn(move |req: Request<TriggeredReminder>| {
                    let fired = Arc::clone(&fired);
                    async move {
                        println!(
                            "[welcome-reminder] 触发任务: job={} payload={}",
                            req.input.job_key,
                            String::from_utf8_lossy(&req.input.payload)
                        );
                        fired.store(true, Ordering::SeqCst);
                        Ok::<_, tok::reminder::Error>(Response::new(TriggerOutcome::Completed {
                            unregister: false,
                        }))
                    }
                }),
            )
            .await
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let probe = TcpListener::bind("127.0.0.1:0").await?;
    let gateway_addr = probe.local_addr()?;
    drop(probe);

    let config = AppConfig::from_toml(&format!(
        r#"
node_id = "quickstart"
discovery = "memory"

[[endpoints]]
name = "client"
protocol = "tcp"
address = "{gateway_addr}"

[[services]]
service_name = "echo-gateway"
endpoint = "client"

[[services]]
service_name = "welcome-reminder"
"#
    ))?;

    // 所有服务均通过同一个 `app.mount(name, service)` 挂载；真实长驻服务直接 `app.run().await`
    let reminder_fired = Arc::new(AtomicBool::new(false));
    let mut app = Application::new(config)?;
    app.mount("echo-gateway", EchoGateway)?;
    app.mount(
        "welcome-reminder",
        WelcomeReminder {
            fired: Arc::clone(&reminder_fired),
        },
    )?;

    // 示例自检驱动：连入客户端验证回显与 Reminder 后优雅关闭
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let app_task = tokio::spawn(app.run_until(async move {
        let _stopped = stop_rx.await.ok();
        Ok(())
    }));

    let mut client = loop {
        match TcpStream::connect(gateway_addr).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let codec = FrameCodec::new(65_536, Duration::from_secs(2))?;
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(LoginRequest {
                    request_id: 1,
                    credential: "alice".to_owned(),
                    resume_token: String::new(),
                })),
            },
        )
        .await?;
    let logged_in = codec
        .read(&mut client)
        .await?
        .ok_or_else(|| io::Error::other("登录前连接断开"))?;
    if !matches!(logged_in.content, Some(Content::LoggedIn(r)) if r.error_code == 0) {
        return Err(io::Error::other("快捷网关登录失败").into());
    }

    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Request(BusinessRequest {
                    request_id: 2,
                    message_id: 1,
                    body: b"world".to_vec(),
                })),
            },
        )
        .await?;
    let reply = codec
        .read(&mut client)
        .await?
        .ok_or_else(|| io::Error::other("回显前连接断开"))?;
    match reply.content {
        Some(Content::Response(resp)) if resp.error_code == 0 && resp.body == b"hello: world" => {
            println!(
                "[echo-gateway] 客户端收到回显: {}",
                String::from_utf8_lossy(&resp.body)
            );
        }
        _ => return Err(io::Error::other("回显内容不匹配").into()),
    }

    for _ in 0..50 {
        if reminder_fired.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    if !reminder_fired.load(Ordering::SeqCst) {
        return Err(io::Error::other("Reminder 未在预期时间内触发").into());
    }

    if stop_tx.send(()).is_err() {
        return Err(io::Error::other("应用已提前退出").into());
    }
    app_task.await??;
    println!("Quickstart 同构 Service 组装验证通过（EchoGateway + WelcomeReminder）");
    Ok(())
}
