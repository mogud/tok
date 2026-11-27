//! Hello World 多粒度应用组装示例：用极简代码在 `Application` 中组合 TCP Logic Gateway 与后台 Reminder 服务。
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
    AppConfig, DiscoveryBackend, EndpointConfig, ServiceConfig,
    application::Application,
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

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    // 先探测一个可用本地端口，确保示例可重复运行不冲突
    let probe = TcpListener::bind("127.0.0.1:0").await?;
    let gateway_addr = probe.local_addr()?;
    drop(probe);

    // 1. 声明进程配置（1 个 TCP 逻辑网关 + 1 个无端点后台 Reminder 服务）
    let mut config = AppConfig::from_toml(&format!(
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
    // 也可通过代码直接修改强类型配置
    config.logic_gateway.max_connections = 32;
    assert_eq!(config.discovery, DiscoveryBackend::Memory);
    let _unused: Option<(EndpointConfig, ServiceConfig)> = None;

    let mut app = Application::new(config)?;

    // 2. 快捷注册 TCP 逻辑网关（几行代码即可完成认证 + Hello World 业务回显）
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
    app.register_tcp_logic_gateway(
        "echo-gateway",
        authenticator,
        Arc::new(MemoryOwnership::new(64)?),
        pipeline,
    )?;

    // 3. 快捷注册后台 Reminder 服务（一次性任务到期自动执行并清理）
    let reminder_service = ReminderService::new(Arc::new(MemoryStore::new()));
    let now_ms = SystemClock.now_ms();
    reminder_service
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

    let reminder_fired = Arc::new(AtomicBool::new(false));
    let reminder_fired_clone = Arc::clone(&reminder_fired);
    app.register_reminder_service(
        "welcome-reminder",
        reminder_service,
        RunnerConfig {
            tick_interval: Duration::from_millis(15),
            ..RunnerConfig::default()
        },
        service_fn(move |req: Request<TriggeredReminder>| {
            let fired = Arc::clone(&reminder_fired_clone);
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
    )?;

    // 4. 启动整应用并用真实 TCP 客户端验证登录与 Hello World 回显
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let app_task = tokio::spawn(app.run_until(async move {
        let _stopped = stop_rx.await.ok();
        Ok(())
    }));

    // 等待网关端口就绪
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

    // 等待一次性 Reminder 触发完成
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
    println!("Quickstart 多粒度应用组装验证通过（TCP Logic Gateway + Reminder）");
    Ok(())
}
