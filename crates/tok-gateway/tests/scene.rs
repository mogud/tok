//! Scene 最小闭环集成测试：覆盖令牌入场、双向高频消息、心跳、热切流（无缝大世界）与异常拒绝。

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tok_core::Identity;
use tok_gateway::{
    ErrorCode, Gateway, GatewayError,
    scene::{
        Config, Ingress, SceneFrameCodec, VERSION,
        protocol::{self, SceneFrame, scene_frame::Content},
    },
};
use tok_session::scene::{
    Downlink, LeaveReason, SceneClaims, SceneEvent, SceneMessage, ScenePipeline, SceneTarget,
    SceneTokenCodec, SignedSceneTokens,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Observed {
    Entered(String, String, Vec<u8>),
    Message(String, String, u32, Vec<u8>),
    Left(String, String, LeaveReason),
}

struct MockBattleBackend {
    events: Mutex<Vec<Observed>>,
    downlinks: Mutex<std::collections::BTreeMap<(String, String), Downlink>>,
}

impl MockBattleBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            downlinks: Mutex::new(std::collections::BTreeMap::new()),
        })
    }

    fn pipeline(self: &Arc<Self>) -> ScenePipeline {
        let backend = Arc::clone(self);
        ScenePipeline::from_service(tower::service_fn(
            move |request: tok_execution::Request<SceneEvent>| {
                let backend = Arc::clone(&backend);
                async move {
                    match request.input {
                        SceneEvent::Entered {
                            identity,
                            target,
                            metadata,
                            downlink,
                        } => {
                            backend.events.lock().unwrap().push(Observed::Entered(
                                target.scene_id.clone(),
                                identity.subject_id.clone(),
                                metadata,
                            ));
                            backend
                                .downlinks
                                .lock()
                                .unwrap()
                                .insert((target.scene_id.clone(), identity.subject_id), downlink);
                        }
                        SceneEvent::Message {
                            identity,
                            target,
                            message,
                        } => {
                            backend.events.lock().unwrap().push(Observed::Message(
                                target.scene_id.clone(),
                                identity.subject_id.clone(),
                                message.message_id,
                                message.body.clone(),
                            ));
                            if let Some(downlink) = backend
                                .downlinks
                                .lock()
                                .unwrap()
                                .get(&(target.scene_id.clone(), identity.subject_id))
                                .cloned()
                            {
                                let mut body = target.scene_id.into_bytes();
                                body.push(b':');
                                body.extend_from_slice(&message.body);
                                downlink.try_send(SceneMessage {
                                    message_id: message.message_id + 100,
                                    seq: message.seq,
                                    body,
                                })?;
                            }
                        }
                        SceneEvent::Left {
                            identity,
                            target,
                            reason,
                        } => {
                            backend.events.lock().unwrap().push(Observed::Left(
                                target.scene_id.clone(),
                                identity.subject_id.clone(),
                                reason,
                            ));
                            backend
                                .downlinks
                                .lock()
                                .unwrap()
                                .remove(&(target.scene_id, identity.subject_id));
                        }
                    }
                    Ok::<_, GatewayError>(tok_execution::Response::new(()))
                }
            },
        ))
    }

    fn push_downlink(&self, scene_id: &str, subject_id: &str, message: SceneMessage) {
        let downlink = self
            .downlinks
            .lock()
            .unwrap()
            .get(&(scene_id.to_owned(), subject_id.to_owned()))
            .cloned()
            .expect("downlink should exist");
        downlink.try_send(message).unwrap();
    }
}

async fn start_scene_gateway(
    tokens: Arc<SignedSceneTokens>,
    backend: &Arc<MockBattleBackend>,
) -> (
    std::net::SocketAddr,
    tok_session::scene::SceneManager,
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config::default();
    let owner = Identity {
        node_id: "scene-gw-1".into(),
        service_name: "scene-gateway".into(),
    };
    let pipeline = backend.pipeline();
    let gateway = Gateway::new(owner, config.gateway_limits(), |handle| {
        Ingress::<TcpStream>::new(handle, config, tokens, pipeline)
    })
    .unwrap();
    let sessions = gateway.ingress().sessions();
    let stop = CancellationToken::new();
    let task = tokio::spawn(gateway.serve(listener, stop.clone()));
    (addr, sessions, stop, task)
}

#[tokio::test]
async fn scene_direct_mode_handles_token_entry_bidirectional_messages_heartbeat_and_leave() {
    let tokens = Arc::new(SignedSceneTokens::ephemeral().unwrap());
    let backend = MockBattleBackend::new();
    let (addr, sessions, stop, task) = start_scene_gateway(Arc::clone(&tokens), &backend).await;

    let token = tokens
        .issue(
            &SceneClaims {
                subject_id: "p1".into(),
                target: SceneTarget {
                    node_id: "battle-1".into(),
                    service_name: "battle".into(),
                    scene_id: "room-1".into(),
                },
                metadata: b"team=red".to_vec(),
            },
            Duration::from_secs(60),
        )
        .unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let codec = SceneFrameCodec::new(4096, Duration::from_secs(2)).unwrap();
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Enter(protocol::EnterRequest { token })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Entered(entered)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected Entered")
    };
    assert_eq!(entered.error_code, 0);
    assert_eq!(entered.subject_id, "p1");
    assert_eq!(entered.scene_id, "room-1");
    assert_eq!(sessions.active_count(), 1);

    // 双向高频消息。
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Message(protocol::SceneMessage {
                    message_id: 10,
                    seq: 1,
                    body: b"move".to_vec(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Message(reply)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected SceneMessage")
    };
    assert_eq!(reply.message_id, 110);
    assert_eq!(reply.seq, 1);
    assert_eq!(reply.body, b"room-1:move");

    // 轻量应用层心跳由网关直接回显，不进入战斗服。
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Heartbeat(protocol::Heartbeat {
                    client_time_ms: 99_887,
                    server_time_ms: 0,
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Heartbeat(hb)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected Heartbeat")
    };
    assert_eq!(hb.client_time_ms, 99_887);
    assert!(hb.server_time_ms > 0);

    // 断开连接，验证后端收到 Left 且活跃会话数归零。
    drop(stream);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(sessions.active_count(), 0);
    let recorded = backend.events.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![
            Observed::Entered("room-1".into(), "p1".into(), b"team=red".to_vec()),
            Observed::Message("room-1".into(), "p1".into(), 10, b"move".to_vec()),
            Observed::Left("room-1".into(), "p1".into(), LeaveReason::Disconnected),
        ]
    );

    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn seamless_world_hot_switch_migrates_routing_without_disconnecting_client() {
    let tokens = Arc::new(SignedSceneTokens::ephemeral().unwrap());
    let backend = MockBattleBackend::new();
    let (addr, sessions, stop, task) = start_scene_gateway(Arc::clone(&tokens), &backend).await;

    let token = tokens
        .issue(
            &SceneClaims {
                subject_id: "world-p1".into(),
                target: SceneTarget {
                    node_id: "world-1".into(),
                    service_name: "world".into(),
                    scene_id: "zone-1".into(),
                },
                metadata: b"spawn".to_vec(),
            },
            Duration::from_secs(60),
        )
        .unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let codec = SceneFrameCodec::new(4096, Duration::from_secs(2)).unwrap();
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Enter(protocol::EnterRequest { token })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Entered(entered)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected Entered")
    };
    assert_eq!(entered.error_code, 0);

    // 网关侧无缝热切流至 zone-2，客户端连接不断开。
    sessions
        .switch_target(
            "world-p1",
            SceneTarget {
                node_id: "world-2".into(),
                service_name: "world".into(),
                scene_id: "zone-2".into(),
            },
            b"pos=100,200".to_vec(),
        )
        .await
        .unwrap();

    // zone-2 主动通过同一条 Downlink 下发视野快照。
    backend.push_downlink(
        "zone-2",
        "world-p1",
        SceneMessage {
            message_id: 500,
            seq: 1,
            body: b"zone2-snapshot".to_vec(),
        },
    );
    let Some(Content::Message(snap)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected zone-2 snapshot")
    };
    assert_eq!(snap.message_id, 500);
    assert_eq!(snap.body, b"zone2-snapshot");

    // 客户端在同一连接上继续发消息，自动路由到 zone-2。
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Message(protocol::SceneMessage {
                    message_id: 20,
                    seq: 2,
                    body: b"cast".to_vec(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Message(reply)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected zone-2 reply")
    };
    assert_eq!(reply.body, b"zone-2:cast");

    let recorded = backend.events.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![
            Observed::Entered("zone-1".into(), "world-p1".into(), b"spawn".to_vec()),
            Observed::Entered("zone-2".into(), "world-p1".into(), b"pos=100,200".to_vec()),
            Observed::Left("zone-1".into(), "world-p1".into(), LeaveReason::Switched),
            Observed::Message("zone-2".into(), "world-p1".into(), 20, b"cast".to_vec()),
        ]
    );

    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn duplicate_subject_replaces_old_scene_connection_and_invalid_entry_is_rejected() {
    let tokens = Arc::new(SignedSceneTokens::ephemeral().unwrap());
    let backend = MockBattleBackend::new();
    let (addr, sessions, stop, task) = start_scene_gateway(Arc::clone(&tokens), &backend).await;
    let codec = SceneFrameCodec::new(4096, Duration::from_secs(2)).unwrap();

    // 1. 无效令牌被拒绝。
    let mut bad = TcpStream::connect(addr).await.unwrap();
    codec
        .write(
            &mut bad,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Enter(protocol::EnterRequest {
                    token: "forged-token".into(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Entered(err)) = codec.read(&mut bad).await.unwrap().unwrap().content else {
        panic!("expected Entered error")
    };
    assert_eq!(err.error_code, ErrorCode::AuthenticationFailed as u32);

    // 2. 未入场直接发消息被拒绝。
    let mut unauth = TcpStream::connect(addr).await.unwrap();
    codec
        .write(
            &mut unauth,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Message(protocol::SceneMessage {
                    message_id: 1,
                    seq: 1,
                    body: vec![],
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Error(err)) = codec.read(&mut unauth).await.unwrap().unwrap().content else {
        panic!("expected ControlError")
    };
    assert_eq!(err.error_code, ErrorCode::Unauthenticated as u32);

    // 3. 同主体新连接替换旧连接。
    let token = tokens
        .issue(
            &SceneClaims {
                subject_id: "dup-p1".into(),
                target: SceneTarget {
                    node_id: "battle-1".into(),
                    service_name: "battle".into(),
                    scene_id: "room-9".into(),
                },
                metadata: vec![],
            },
            Duration::from_secs(60),
        )
        .unwrap();
    let mut conn1 = TcpStream::connect(addr).await.unwrap();
    codec
        .write(
            &mut conn1,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Enter(protocol::EnterRequest {
                    token: token.clone(),
                })),
            },
        )
        .await
        .unwrap();
    let _ = codec.read(&mut conn1).await.unwrap().unwrap();

    let mut conn2 = TcpStream::connect(addr).await.unwrap();
    codec
        .write(
            &mut conn2,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Enter(protocol::EnterRequest { token })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Entered(e2)) = codec.read(&mut conn2).await.unwrap().unwrap().content else {
        panic!("expected Entered for conn2")
    };
    assert_eq!(e2.error_code, 0);
    assert_eq!(sessions.active_count(), 1);
    assert!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Observed::Left(s, p, LeaveReason::Replaced) if s == "room-9" && p == "dup-p1"))
    );

    stop.cancel();
    task.await.unwrap().unwrap();
}
