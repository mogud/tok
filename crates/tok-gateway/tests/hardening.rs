//! `tok-gateway` 健壮性与扩展性专项测试：优雅连接收束、`PeerAddr` 注入、认证扩展透传与单连接入站限流。

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tok_core::{Extensions, service::Identity};
use tok_execution::{Request, Response};
use tok_gateway::{
    ErrorCode, Gateway, GatewayConfig, GatewayIngress, GatewayTask, PeerAddr,
    codec::{FrameCodec, VERSION},
    logic::{AuthenticatedIdentity, Config as LogicConfig, Ingress as LogicIngress, auth},
    protocol::{BusinessRequest, Frame, LoginRequest, frame::Content},
    scene::{
        Config as SceneConfig, Ingress as SceneIngress, SceneFrameCodec, VERSION as SCENE_VER,
    },
};
use tok_infra::ownership::MemoryOwnership;
use tok_session::{
    LogicalMessage, MessageKind, SessionIdentity,
    logic::{
        Input, Output, Pipeline, Reply, SessionHandle,
        session::extension::{Change, Factory as ExtensionFactory},
    },
    scene::{
        LeaveReason, SceneClaims, SceneEvent, ScenePipeline, SceneTarget, SceneTokenCodec,
        SignedSceneTokens,
        protocol::{EnterRequest, Heartbeat, SceneFrame, scene_frame::Content as SceneContent},
    },
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tower::service_fn;

fn test_identity() -> Identity {
    Identity {
        node_id: "node-1".to_owned(),
        service_name: "gateway".to_owned(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AuthChannel(&'static str);

#[tokio::test]
async fn tcp_auth_receives_peer_addr_and_passes_auth_extensions_to_session_init_and_topics() {
    let seen_peer = Arc::new(Mutex::new(None::<SocketAddr>));
    let seen_init_channel = Arc::new(Mutex::new(None::<AuthChannel>));
    let seen_topic_channel = Arc::new(Mutex::new(None::<AuthChannel>));
    let seen_req_channel = Arc::new(Mutex::new(None::<AuthChannel>));

    struct InspectExtension {
        seen_init: Arc<Mutex<Option<AuthChannel>>>,
    }
    impl ExtensionFactory for InspectExtension {
        fn kind(&self) -> &str {
            "test.inspect.v1"
        }
        fn initialize(&self, request: Request<SessionIdentity>) -> tok_session::Result<Extensions> {
            *self.seen_init.lock().unwrap() = request.extensions().get::<AuthChannel>().cloned();
            Ok(Extensions::default())
        }
        fn snapshot(&self, _: Request<SessionHandle>) -> tok_session::Result<Vec<u8>> {
            Ok(Vec::new())
        }
        fn validate(&self, _: &[u8]) -> tok_session::Result<()> {
            Ok(())
        }
        fn restore(&self, _: Request<(SessionIdentity, &[u8])>) -> tok_session::Result<Extensions> {
            Ok(Extensions::default())
        }
        fn on_change(&self, _: Request<Change>) {}
    }

    let seen_peer_clone = Arc::clone(&seen_peer);
    let authenticator = auth::Service::new(service_fn(move |req: Request<String>| {
        let seen_peer = Arc::clone(&seen_peer_clone);
        async move {
            *seen_peer.lock().unwrap() = req.extensions().get::<PeerAddr>().map(|peer| peer.0);
            let mut resp = Response::new(AuthenticatedIdentity {
                subject_id: req.input,
            });
            resp.extensions_mut()
                .insert(AuthChannel("vip-queue-ticket"));
            Ok::<_, tok_gateway::GatewayError>(resp)
        }
    }));

    let seen_req_clone = Arc::clone(&seen_req_channel);
    let pipeline = Pipeline::from_service(service_fn(move |req: Request<Input>| {
        let seen_req = Arc::clone(&seen_req_clone);
        async move {
            *seen_req.lock().unwrap() = req.extensions().get::<AuthChannel>().cloned();
            match req.input {
                Input::Request(input) => {
                    Ok::<_, tok_session::SessionError>(Response::new(Output::Request(Reply {
                        response: Some(LogicalMessage {
                            kind: MessageKind::Response,
                            message_id: input.message.message_id,
                            request_id: input.message.request_id,
                            server_seq: None,
                            error_code: 0,
                            body: b"ok".to_vec(),
                        }),
                        timers: None,
                    })))
                }
                _ => Err(ErrorCode::InvalidState.into()),
            }
        }
    }));

    let seen_topic_clone = Arc::clone(&seen_topic_channel);
    let seen_init_clone = Arc::clone(&seen_init_channel);
    let config = LogicConfig::default();
    let limits = config.gateway_limits();
    let gateway = Gateway::new(test_identity(), limits, move |handle| {
        let ingress = LogicIngress::new(
            handle,
            config,
            test_identity(),
            authenticator,
            Arc::new(MemoryOwnership::new(64).unwrap()),
            pipeline,
        )?
        .with_session_extension(Arc::new(InspectExtension {
            seen_init: seen_init_clone,
        }))?
        .with_topic_policy(move |req| {
            *seen_topic_clone.lock().unwrap() = req.extensions().get::<AuthChannel>().cloned();
            Ok(Vec::new())
        });
        Ok(ingress)
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server_task = tokio::spawn(gateway.serve(listener, stop.clone()));

    let mut client = TcpStream::connect(addr).await.unwrap();
    let client_local = client.local_addr().unwrap();
    let codec = FrameCodec::new(65_536, Duration::from_secs(3)).unwrap();
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(LoginRequest {
                    request_id: 1,
                    credential: "player-1".to_owned(),
                    resume_token: String::new(),
                })),
            },
        )
        .await
        .unwrap();
    let logged_in = codec.read(&mut client).await.unwrap().unwrap();
    assert!(matches!(logged_in.content, Some(Content::LoggedIn(r)) if r.error_code == 0));

    // 发送一条普通业务请求，验证 auth_extensions 不会泄漏进后续普通请求
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Request(BusinessRequest {
                    request_id: 2,
                    message_id: 1001,
                    body: Vec::new(),
                })),
            },
        )
        .await
        .unwrap();
    let reply = codec.read(&mut client).await.unwrap().unwrap();
    assert!(matches!(reply.content, Some(Content::Response(r)) if r.error_code == 0));

    assert_eq!(*seen_peer.lock().unwrap(), Some(client_local));
    assert_eq!(
        *seen_init_channel.lock().unwrap(),
        Some(AuthChannel("vip-queue-ticket"))
    );
    assert_eq!(
        *seen_topic_channel.lock().unwrap(),
        Some(AuthChannel("vip-queue-ticket"))
    );
    assert_eq!(*seen_req_channel.lock().unwrap(), None);

    stop.cancel();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn logic_connection_rate_limit_rejects_flood_with_rate_limited_error() {
    let authenticator = auth::Service::new(service_fn(|req: Request<String>| async move {
        Ok::<_, tok_gateway::GatewayError>(Response::new(AuthenticatedIdentity {
            subject_id: req.input,
        }))
    }));
    let pipeline = Pipeline::from_service(service_fn(|req: Request<Input>| async move {
        match req.input {
            Input::Request(input) => {
                Ok::<_, tok_session::SessionError>(Response::new(Output::Request(Reply {
                    response: Some(LogicalMessage {
                        kind: MessageKind::Response,
                        message_id: input.message.message_id,
                        request_id: input.message.request_id,
                        server_seq: None,
                        error_code: 0,
                        body: Vec::new(),
                    }),
                    timers: None,
                })))
            }
            _ => Err(ErrorCode::InvalidState.into()),
        }
    }));

    let config = LogicConfig {
        max_frames_per_sec: Some(2),
        ..LogicConfig::default()
    };
    let gateway = Gateway::logic(
        config,
        test_identity(),
        authenticator,
        Arc::new(MemoryOwnership::new(64).unwrap()),
        pipeline,
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server_task = tokio::spawn(gateway.serve(listener, stop.clone()));

    let mut client = TcpStream::connect(addr).await.unwrap();
    let codec = FrameCodec::new(65_536, Duration::from_secs(3)).unwrap();

    // 帧 1：Login（消耗第 1 个令牌）
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(LoginRequest {
                    request_id: 1,
                    credential: "flood-player".to_owned(),
                    resume_token: String::new(),
                })),
            },
        )
        .await
        .unwrap();
    let _ = codec.read(&mut client).await.unwrap().unwrap();

    // 帧 2：正常请求（消耗第 2 个令牌）
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Request(BusinessRequest {
                    request_id: 2,
                    message_id: 1,
                    body: Vec::new(),
                })),
            },
        )
        .await
        .unwrap();
    let _ = codec.read(&mut client).await.unwrap().unwrap();

    // 帧 3：瞬时超限 -> 触发 RateLimited 错误帧
    codec
        .write(
            &mut client,
            &Frame {
                version: VERSION,
                content: Some(Content::Request(BusinessRequest {
                    request_id: 3,
                    message_id: 1,
                    body: Vec::new(),
                })),
            },
        )
        .await
        .unwrap();
    let limited = codec.read(&mut client).await.unwrap().unwrap();
    assert!(matches!(
        limited.content,
        Some(Content::Error(err)) if err.error_code == ErrorCode::RateLimited as u32
    ));

    stop.cancel();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_shutdown_drains_scene_connections_so_leave_shutdown_is_delivered() {
    let tokens = Arc::new(SignedSceneTokens::ephemeral().unwrap());
    let leave_reasons = Arc::new(Mutex::new(Vec::<LeaveReason>::new()));
    let leave_reasons_clone = Arc::clone(&leave_reasons);

    let pipeline = ScenePipeline::from_service(service_fn(move |req: Request<SceneEvent>| {
        let reasons = Arc::clone(&leave_reasons_clone);
        async move {
            if let SceneEvent::Left { reason, .. } = req.input {
                tokio::time::sleep(Duration::from_millis(20)).await;
                reasons.lock().unwrap().push(reason);
            }
            Ok::<_, tok_session::SessionError>(Response::new(()))
        }
    }));

    let config = SceneConfig::default();
    let limits = config.gateway_limits();
    let tokens_for_gw = Arc::clone(&tokens);
    let gateway = Gateway::new(test_identity(), limits, move |handle| {
        SceneIngress::new(handle, config, tokens_for_gw, pipeline)
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server_task = tokio::spawn(gateway.serve(listener, stop.clone()));

    let mut client = TcpStream::connect(addr).await.unwrap();
    let codec = SceneFrameCodec::new(65_536, Duration::from_secs(3)).unwrap();
    let token = tokens
        .issue(
            &SceneClaims {
                subject_id: "player-scene".to_owned(),
                target: SceneTarget {
                    node_id: "battle-1".to_owned(),
                    service_name: "battle-svc".to_owned(),
                    scene_id: "room-1".to_owned(),
                },
                metadata: Vec::new(),
            },
            Duration::from_secs(60),
        )
        .unwrap();
    codec
        .write(
            &mut client,
            &SceneFrame {
                version: SCENE_VER,
                content: Some(SceneContent::Enter(EnterRequest { token })),
            },
        )
        .await
        .unwrap();
    let entered = codec.read(&mut client).await.unwrap().unwrap();
    assert!(matches!(entered.content, Some(SceneContent::Entered(r)) if r.error_code == 0));

    // 发送一次心跳确认连接已进入读写循环
    codec
        .write(
            &mut client,
            &SceneFrame {
                version: SCENE_VER,
                content: Some(SceneContent::Heartbeat(Heartbeat {
                    client_time_ms: 1,
                    server_time_ms: 0,
                })),
            },
        )
        .await
        .unwrap();
    let _ = codec.read(&mut client).await.unwrap().unwrap();

    // 优雅关闭网关：连接收束窗口应允许异步 bound.leave(LeaveReason::Shutdown) 完成
    stop.cancel();
    server_task.await.unwrap().unwrap();

    assert_eq!(*leave_reasons.lock().unwrap(), vec![LeaveReason::Shutdown]);
}

#[tokio::test]
async fn gateway_drain_timeout_aborts_uncooperative_connections() {
    struct StuckIngress;
    impl GatewayIngress for StuckIngress {
        type Connection = TcpStream;
        fn connection(&self, _conn: TcpStream, _shutdown: CancellationToken) -> GatewayTask {
            Box::pin(async {
                std::future::pending::<()>().await;
                Ok(())
            })
        }
    }

    let gateway = Gateway::new(
        test_identity(),
        GatewayConfig {
            max_connections: 2,
            max_tasks: 1,
            connection_drain_timeout: Duration::from_millis(30),
        },
        |_| Ok(StuckIngress),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server_task = tokio::spawn(gateway.serve(listener, stop.clone()));

    let _client = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), server_task)
        .await
        .expect("超时兜底应强制中止不协作连接")
        .unwrap()
        .unwrap();
}
