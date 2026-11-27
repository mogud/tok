//! 真实 UDP/KCP 传输与 Scene 接入组件的端到端集成测试（含战斗服直连与无缝热切流）。
#![cfg(feature = "kcp")]

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tok_core::Identity;
use tok_gateway::{
    ErrorCode, Gateway, GatewayError,
    scene::{
        Config as SceneConfig, Ingress, SceneFrameCodec, VERSION,
        protocol::{self, SceneFrame, scene_frame::Content},
    },
    transport::kcp::{self, KcpStream},
};
use tok_session::scene::{
    Downlink, LeaveReason, SceneClaims, SceneEvent, SceneMessage, ScenePipeline, SceneTarget,
    SceneTokenCodec, SignedSceneTokens,
};
use tokio_util::sync::CancellationToken;

struct BattleRooms {
    downlinks: Mutex<BTreeMap<(String, String), Downlink>>,
    left: Mutex<Vec<(String, String, LeaveReason)>>,
}

impl BattleRooms {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            downlinks: Mutex::new(BTreeMap::new()),
            left: Mutex::new(Vec::new()),
        })
    }

    fn pipeline(self: &Arc<Self>) -> ScenePipeline {
        let rooms = Arc::clone(self);
        ScenePipeline::from_service(tower::service_fn(
            move |request: tok_execution::Request<SceneEvent>| {
                let rooms = Arc::clone(&rooms);
                async move {
                    match request.input {
                        SceneEvent::Entered {
                            identity,
                            target,
                            downlink,
                            ..
                        } => {
                            rooms
                                .downlinks
                                .lock()
                                .unwrap()
                                .insert((target.scene_id, identity.subject_id), downlink);
                        }
                        SceneEvent::Message {
                            identity,
                            target,
                            message,
                        } => {
                            if let Some(downlink) = rooms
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
                            rooms
                                .downlinks
                                .lock()
                                .unwrap()
                                .remove(&(target.scene_id.clone(), identity.subject_id.clone()));
                            rooms.left.lock().unwrap().push((
                                target.scene_id,
                                identity.subject_id,
                                reason,
                            ));
                        }
                    }
                    Ok::<_, GatewayError>(tok_execution::Response::new(()))
                }
            },
        ))
    }
}

#[tokio::test]
async fn kcp_scene_direct_mode_handles_token_bidirectional_messages_and_heartbeat() {
    let kcp_cfg = kcp::Config::default();
    let listener = kcp::bind("127.0.0.1:0".parse().unwrap(), &kcp_cfg)
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();

    let tokens = Arc::new(SignedSceneTokens::ephemeral().unwrap());
    let rooms = BattleRooms::new();
    let scene_cfg = SceneConfig::default();
    let owner = Identity {
        node_id: "battle-kcp-1".into(),
        service_name: "battle".into(),
    };
    let pipeline = rooms.pipeline();
    let gateway = Gateway::new(owner, scene_cfg.gateway_limits(), |handle| {
        Ingress::<KcpStream>::new(
            handle,
            scene_cfg,
            Arc::<SignedSceneTokens>::clone(&tokens),
            pipeline,
        )
    })
    .unwrap();
    let sessions = gateway.ingress().sessions();
    let stop = CancellationToken::new();
    let server = tokio::spawn(gateway.serve(listener, stop.clone()));

    let token = tokens
        .issue(
            &SceneClaims {
                subject_id: "kcp-p1".into(),
                target: SceneTarget {
                    node_id: "battle-kcp-1".into(),
                    service_name: "battle".into(),
                    scene_id: "arena-1".into(),
                },
                metadata: b"hero=archer".to_vec(),
            },
            Duration::from_secs(60),
        )
        .unwrap();

    let client_kcp = kcp_cfg.to_kcp_config().unwrap();
    let mut stream = KcpStream::connect(&client_kcp, addr).await.unwrap();
    let codec = SceneFrameCodec::new(4096, Duration::from_secs(3)).unwrap();

    // 1. 凭令牌入场。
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
        panic!("expected Entered over KCP")
    };
    assert_eq!(entered.error_code, 0);
    assert_eq!(entered.subject_id, "kcp-p1");
    assert_eq!(entered.scene_id, "arena-1");
    assert_eq!(sessions.active_count(), 1);

    // 2. 连续多帧高频交互。
    for seq in 1..=5 {
        codec
            .write(
                &mut stream,
                &SceneFrame {
                    version: VERSION,
                    content: Some(Content::Message(protocol::SceneMessage {
                        message_id: 1,
                        seq,
                        body: format!("tick-{seq}").into_bytes(),
                    })),
                },
            )
            .await
            .unwrap();
        let Some(Content::Message(resp)) = codec.read(&mut stream).await.unwrap().unwrap().content
        else {
            panic!("expected SceneMessage over KCP")
        };
        assert_eq!(resp.message_id, 101);
        assert_eq!(resp.seq, seq);
        assert_eq!(resp.body, format!("arena-1:tick-{seq}").into_bytes());
    }

    // 3. KCP 链路上的轻量心跳。
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Heartbeat(protocol::Heartbeat {
                    client_time_ms: 42_000,
                    server_time_ms: 0,
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Heartbeat(hb)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected Heartbeat over KCP")
    };
    assert_eq!(hb.client_time_ms, 42_000);
    assert!(hb.server_time_ms > 0);

    // 4. 在同一条 KCP 连接上执行无缝热切流至 arena-2。
    sessions
        .switch_target(
            "kcp-p1",
            SceneTarget {
                node_id: "battle-kcp-2".into(),
                service_name: "battle".into(),
                scene_id: "arena-2".into(),
            },
            vec![],
        )
        .await
        .unwrap();
    codec
        .write(
            &mut stream,
            &SceneFrame {
                version: VERSION,
                content: Some(Content::Message(protocol::SceneMessage {
                    message_id: 2,
                    seq: 6,
                    body: b"after-switch".to_vec(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Message(resp)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected switched SceneMessage over KCP")
    };
    assert_eq!(resp.body, b"arena-2:after-switch");
    assert!(
        rooms
            .left
            .lock()
            .unwrap()
            .iter()
            .any(|(s, p, r)| s == "arena-1" && p == "kcp-p1" && *r == LeaveReason::Switched)
    );

    stop.cancel();
    server.await.unwrap().unwrap();
}

#[test]
fn invalid_kcp_config_is_rejected() {
    for cfg in [
        kcp::Config {
            mtu: 200,
            ..Default::default()
        },
        kcp::Config {
            interval_ms: 0,
            ..Default::default()
        },
        kcp::Config {
            snd_wnd: 8,
            ..Default::default()
        },
        kcp::Config {
            session_expire_ms: 500,
            ..Default::default()
        },
    ] {
        assert_eq!(
            cfg.to_kcp_config().unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }
}
