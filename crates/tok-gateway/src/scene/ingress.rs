//! Scene 泛型流接入组件：支持战斗服直连、独立网关转发与无缝大世界热切流。

use super::{Config, SceneFrameCodec, VERSION};
use crate::{ErrorCode, GatewayIngress, GatewayTask, Result, rate_limit::FrameRateLimiter};
use std::{
    marker::PhantomData,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tok_session::scene::{
    LeaveReason, MAX_SCENE_TOKEN_BYTES, SceneManager, SceneMessage, SceneOutbound, ScenePipeline,
    SceneTokenCodec,
    protocol::{self, SceneFrame, scene_frame::Content},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

/// 场景接入组件；默认适配 TCP，也可通过泛型参数复用至 TLS、内存流与 KCP 传输。
pub struct Ingress<C = TcpStream> {
    config: Arc<Config>,
    codec: SceneFrameCodec,
    sessions: SceneManager,
    _connection: PhantomData<fn(C) -> C>,
}

impl<C> Ingress<C> {
    /// 基于外部已组装好的 [`SceneManager`] 构造场景接入组件。
    pub fn from_manager(config: Config, sessions: SceneManager) -> Result<Self> {
        config.validate().map_err(|_| ErrorCode::InvalidRequest)?;
        let codec = SceneFrameCodec::new(
            config.max_frame_size,
            Duration::from_millis(config.io_timeout_ms),
        )?;
        Ok(Self {
            config: Arc::new(config),
            codec,
            sessions,
            _connection: PhantomData,
        })
    }

    /// 在网关作用域内构造场景接入组件与 [`SceneManager`]。
    pub fn new(
        gateway: crate::Handle,
        config: Config,
        tokens: Arc<dyn SceneTokenCodec>,
        pipeline: ScenePipeline,
    ) -> Result<Self> {
        config.validate().map_err(|_| ErrorCode::InvalidRequest)?;
        let mut extensions = gateway.extensions().clone();
        extensions.insert(gateway.clone());
        let sessions = SceneManager::new(
            gateway.identity().clone(),
            config.max_sessions,
            Duration::from_millis(config.dispatch_timeout_ms),
            pipeline,
            tokens,
            extensions,
            gateway.cancellation().child_token(),
        )?;
        Self::from_manager(config, sessions)
    }

    /// 获取活跃场景会话管理器（供无缝大世界服务调用 `switch_target` 热切流）。
    pub fn sessions(&self) -> SceneManager {
        self.sessions.clone()
    }
}

impl<C> GatewayIngress for Ingress<C>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Connection = C;

    fn connection(&self, stream: C, shutdown: CancellationToken) -> GatewayTask {
        let config = Arc::clone(&self.config);
        let codec = self.codec.clone();
        let sessions = self.sessions.clone();
        Box::pin(async move {
            serve_scene_connection(stream, config, codec, sessions, shutdown)
                .await
                .map_err(std::io::Error::other)
        })
    }

    fn stop(&self) {
        self.sessions.close_all();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

async fn serve_scene_connection<S>(
    stream: S,
    config: Arc<Config>,
    codec: SceneFrameCodec,
    sessions: SceneManager,
    shutdown: CancellationToken,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);

    // 1. 首包必须为 EnterRequest（带连接令牌），验签通过才进入双向高频循环。
    let first = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return Ok(()),
        frame = codec.read(&mut reader) => frame,
    };
    let enter = match first {
        Ok(Some(SceneFrame {
            content: Some(Content::Enter(enter)),
            ..
        })) => enter,
        Ok(None) => return Ok(()),
        Ok(_) => {
            if let Err(write_err) = codec
                .write(
                    &mut writer,
                    &SceneFrame {
                        version: VERSION,
                        content: Some(Content::Error(protocol::ControlError {
                            error_code: ErrorCode::Unauthenticated as u32,
                        })),
                    },
                )
                .await
            {
                tracing::debug!(code = ?write_err.code, "写出场景未认证错误帧失败");
            }
            return Err(ErrorCode::Unauthenticated.into());
        }
        Err(error) => {
            if let Err(write_err) = codec
                .write(
                    &mut writer,
                    &SceneFrame {
                        version: VERSION,
                        content: Some(Content::Error(protocol::ControlError {
                            error_code: error.code as u32,
                        })),
                    },
                )
                .await
            {
                tracing::debug!(code = ?write_err.code, "写出场景首包错误帧失败");
            }
            return Err(error);
        }
    };

    let (outbound_tx, mut outbound_rx) = mpsc::channel(config.outbound_capacity);
    let entered = if enter.token.is_empty() || enter.token.len() > MAX_SCENE_TOKEN_BYTES {
        Err(ErrorCode::AuthenticationFailed.into())
    } else {
        sessions.enter(&enter.token, outbound_tx.clone()).await
    };
    let bound = match entered {
        Ok(bound) => {
            let identity = bound.identity()?;
            codec
                .write(
                    &mut writer,
                    &SceneFrame {
                        version: VERSION,
                        content: Some(Content::Entered(protocol::EnterResponse {
                            error_code: 0,
                            subject_id: identity.subject_id,
                            scene_id: identity.scene_id,
                            connection_id: identity.connection_id,
                        })),
                    },
                )
                .await?;
            bound
        }
        Err(error) => {
            if let Err(write_err) = codec
                .write(
                    &mut writer,
                    &SceneFrame {
                        version: VERSION,
                        content: Some(Content::Entered(protocol::EnterResponse {
                            error_code: error.code as u32,
                            ..Default::default()
                        })),
                    },
                )
                .await
            {
                tracing::debug!(code = ?write_err.code, "写出场景入场失败回应失败");
            }
            return Err(error);
        }
    };

    // 2. 双向高频异步读写循环；心跳由网关直接回显，业务消息按当前热路由派发。
    let writing = async {
        while let Some(item) = outbound_rx.recv().await {
            let frame = match item {
                SceneOutbound::Message(message) => SceneFrame {
                    version: VERSION,
                    content: Some(Content::Message(protocol::SceneMessage {
                        message_id: message.message_id,
                        seq: message.seq,
                        body: message.body,
                    })),
                },
                SceneOutbound::Frame(frame) => frame,
            };
            codec.write(&mut writer, &frame).await?;
        }
        Ok::<(), crate::GatewayError>(())
    };

    let bound_cancel = bound.cancellation();
    let mut rate_limiter = config.max_frames_per_sec.map(FrameRateLimiter::new);
    let reading = async {
        loop {
            let frame = tokio::select! {
                biased;
                _ = bound_cancel.cancelled() => return Ok(LeaveReason::Replaced),
                frame = codec.read(&mut reader) => frame,
            };
            if matches!(frame, Ok(Some(_)))
                && let Some(limiter) = &mut rate_limiter
                && !limiter.allow()
            {
                metrics::counter!("tok_gateway_rate_limited_total", "ingress" => "scene")
                    .increment(1);
                if outbound_tx
                    .try_send(SceneOutbound::Frame(SceneFrame {
                        version: VERSION,
                        content: Some(Content::Error(protocol::ControlError {
                            error_code: ErrorCode::RateLimited as u32,
                        })),
                    }))
                    .is_err()
                {
                    tracing::debug!("场景限流错误帧发送队列已满");
                }
                return Err(ErrorCode::RateLimited.into());
            }
            match frame {
                Ok(Some(SceneFrame {
                    content: Some(Content::Message(msg)),
                    ..
                })) => {
                    bound
                        .dispatch_message(SceneMessage {
                            message_id: msg.message_id,
                            seq: msg.seq,
                            body: msg.body,
                        })
                        .await?;
                }
                Ok(Some(SceneFrame {
                    content: Some(Content::Heartbeat(hb)),
                    ..
                })) => {
                    outbound_tx
                        .try_send(SceneOutbound::Frame(SceneFrame {
                            version: VERSION,
                            content: Some(Content::Heartbeat(protocol::Heartbeat {
                                client_time_ms: hb.client_time_ms,
                                server_time_ms: now_ms(),
                            })),
                        }))
                        .map_err(|_| ErrorCode::QueueFull)?;
                }
                Ok(None) => return Ok(LeaveReason::Disconnected),
                Ok(_) => return Err(ErrorCode::InvalidState.into()),
                Err(error) => return Err(error),
            }
        }
    };

    let (result, reason) = tokio::select! {
        biased;
        _ = shutdown.cancelled() => (Ok(()), LeaveReason::Shutdown),
        res = writing => match res {
            Ok(()) => (Ok(()), LeaveReason::Disconnected),
            Err(error) => (Err(error), LeaveReason::Error),
        },
        res = reading => match res {
            Ok(reason) => (Ok(()), reason),
            Err(error) => (Err(error), LeaveReason::Error),
        },
    };
    bound.leave(reason).await;
    result
}
