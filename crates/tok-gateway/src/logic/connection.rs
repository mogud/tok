//! Logic 接入的帧协议处理、登录认证与主体 session 绑定，适用于任意异步字节流。

use super::ingress::MAX_CREDENTIAL_BYTES;
use crate::{
    ErrorCode, GatewayError, PeerAddr, PeerInfo, Result,
    codec::{FrameCodec, VERSION},
    logic::{AuthenticatedIdentity, Config},
    protocol::{self, Frame, frame::Content},
    rate_limit::FrameRateLimiter,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tok_session::logic::{
    SessionManager,
    session::{self, BoundSession, Outbound, OutboundSender},
};
use tok_session::{LogicalMessage, MessageKind};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
// 连接任务退出时解除本代绑定；session 是否保留由通信通道的宽限期决定。
struct ConnectionGuard(Mutex<Option<BoundSession>>);
impl ConnectionGuard {
    fn close_session(&self) {
        if let Ok(Some(binding)) = self.0.lock().as_deref() {
            binding.close_session();
        }
    }
}
impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Ok(Some(session)) = self.0.get_mut() {
            session.detach();
        }
    }
}

pub(super) async fn serve_connection<S>(
    stream: S,
    config: Arc<Config>,
    codec: FrameCodec,
    authenticator: super::auth::Service,
    sessions: SessionManager,
    shutdown: CancellationToken,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + PeerInfo + Unpin + Send + 'static,
{
    let peer_addr = stream.peer_addr().map(PeerAddr);
    let (mut reader, writer) = tokio::io::split(stream);
    let writer = Arc::new(AsyncMutex::new(writer));
    let (sender, mut outgoing) = mpsc::channel(config.outbound_capacity);
    let binding = Arc::new(ConnectionGuard::default());
    let writing = async {
        while let Some(channel) = outgoing.recv().await {
            match channel {
                Outbound::Frame(frame, written) => {
                    let mut guard = writer.lock().await;
                    codec.write(&mut *guard, &frame).await?;
                    drop(guard);
                    if let Some(written) = written {
                        #[expect(
                            clippy::let_underscore_must_use,
                            reason = "确认等待方可能已超时退出，socket 写入已完成，不重试确认。"
                        )]
                        let _ = written.send(());
                    }
                }
                Outbound::Encoded(body) => {
                    let mut guard = writer.lock().await;
                    codec.write_body(&mut *guard, &body).await?;
                }
                Outbound::Replay(recovery) => {
                    let w1 = Arc::clone(&writer);
                    let w2 = Arc::clone(&writer);
                    let c1 = codec.clone();
                    let c2 = codec.clone();
                    let result = tokio::time::timeout(
                        Duration::from_millis(config.io_timeout_ms),
                        recovery.execute(
                            move |frame| {
                                let w = Arc::clone(&w1);
                                let c = c1.clone();
                                async move {
                                    let mut guard = w.lock().await;
                                    c.write(&mut *guard, &frame).await
                                }
                            },
                            move |body| {
                                let w = Arc::clone(&w2);
                                let c = c2.clone();
                                async move {
                                    let mut guard = w.lock().await;
                                    c.write_body(&mut *guard, &body).await
                                }
                            },
                        ),
                    )
                    .await
                    .map_err(|_| GatewayError::from(ErrorCode::Timeout))
                    .and_then(|result| result);
                    if let Err(error) = result {
                        if error.code == ErrorCode::ResumeUnavailable {
                            let mut guard = writer.lock().await;
                            codec
                                .write(
                                    &mut *guard,
                                    &Frame {
                                        version: VERSION,
                                        content: Some(Content::Error(protocol::ControlError {
                                            request_id: 0,
                                            error_code: error.code as u32,
                                        })),
                                    },
                                )
                                .await?;
                        }
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    };
    let reading = handle_frames(
        &mut reader,
        &config,
        &codec,
        peer_addr,
        authenticator,
        sessions,
        sender,
        Arc::clone(&binding),
    );
    tokio::select! { biased; _ = shutdown.cancelled() => Ok(()), result = writing => result, result = reading => result }
}

// 将内容包装为协议帧并非阻塞入队，实际 socket 写入由连接写循环负责。
fn enqueue_content(sender: &OutboundSender, content: Content) -> Result<()> {
    sender
        .try_send(Outbound::Frame(
            Frame {
                version: VERSION,
                content: Some(content),
            },
            None,
        ))
        .map_err(|_| ErrorCode::SessionClosed.into())
}

// 发送错误并有限等待本地写入；关闭连接由调用方返回和守卫清理完成。
async fn send_error(sender: &OutboundSender, code: ErrorCode, timeout: Duration) {
    let (written, completed) = oneshot::channel();
    let frame = Frame {
        version: VERSION,
        content: Some(Content::Error(protocol::ControlError {
            request_id: 0,
            error_code: code as u32,
        })),
    };
    if sender
        .try_send(Outbound::Frame(frame, Some(written)))
        .is_ok()
    {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "错误帧仅尽力等待写入，超时或确认方退出后均关闭连接。"
        )]
        let _ = tokio::time::timeout(timeout, completed).await;
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "连接读循环集中接收编解码、对端地址、认证链、会话管理器与发送通道。"
)]
async fn handle_frames<R: AsyncRead + Unpin>(
    reader: &mut R,
    config: &Config,
    codec: &FrameCodec,
    peer_addr: Option<PeerAddr>,
    authenticator: super::auth::Service,
    sessions: SessionManager,
    sender: OutboundSender,
    binding: Arc<ConnectionGuard>,
) -> Result<()> {
    let mut session: Option<BoundSession> = None;
    let mut last_request_id = 0;
    let mut rate_limiter = config.max_frames_per_sec.map(FrameRateLimiter::new);
    loop {
        let cancellation = session.as_ref().map(BoundSession::cancellation);
        let lost_session = async {
            if let Some(cancellation) = cancellation {
                cancellation.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let frame = tokio::select! { biased; _ = lost_session => return Ok(()), frame = codec.read(reader) => frame };
        let frame = match frame {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(()),
            Err(error) => {
                send_error(
                    &sender,
                    error.code,
                    Duration::from_millis(config.io_timeout_ms),
                )
                .await;
                if !matches!(error.code, ErrorCode::Timeout | ErrorCode::SessionClosed) {
                    binding.close_session();
                }
                return Err(error);
            }
        };
        if let Some(limiter) = &mut rate_limiter
            && !limiter.allow()
        {
            metrics::counter!("tok_gateway_rate_limited_total", "ingress" => "logic").increment(1);
            send_error(
                &sender,
                ErrorCode::RateLimited,
                Duration::from_millis(config.io_timeout_ms),
            )
            .await;
            return Err(ErrorCode::RateLimited.into());
        }
        match frame.content.ok_or(ErrorCode::InvalidRequest)? {
            Content::Login(login) => {
                let error = if login.request_id == 0 || login.request_id <= last_request_id {
                    Some(ErrorCode::InvalidRequest)
                } else if session.is_some() {
                    Some(ErrorCode::InvalidState)
                } else if (login.resume_token.is_empty()
                    && (login.credential.is_empty()
                        || login.credential.len() > MAX_CREDENTIAL_BYTES))
                    || (!login.resume_token.is_empty()
                        && (!login.credential.is_empty()
                            || login.resume_token.len()
                                > tok_session::resume_token::MAX_RESUME_TOKEN_BYTES))
                {
                    Some(ErrorCode::AuthenticationFailed)
                } else {
                    None
                };
                last_request_id = last_request_id.max(login.request_id);
                let authenticated = if let Some(code) = error {
                    Err(GatewayError::from(code))
                } else if !login.resume_token.is_empty() {
                    sessions
                        .authenticate_resume_token(&login.resume_token)
                        .map(|claims| {
                            (
                                AuthenticatedIdentity {
                                    subject_id: claims.subject_id.clone(),
                                },
                                Some(claims),
                                tok_core::Extensions::default(),
                            )
                        })
                } else {
                    let context = tok_execution::Context::new(
                        sessions.owner().clone(),
                        "gateway/authenticate",
                        Duration::from_millis(config.auth_timeout_ms),
                        sessions.cancellation().child_token(),
                    )
                    .map_err(|_| ErrorCode::Internal)?;
                    let mut request = tok_execution::Request::new(context, login.credential)
                        .with_extensions(sessions.extensions());
                    if let Some(peer) = peer_addr {
                        request.extensions_mut().insert(peer);
                    }
                    authenticator.authenticate(request).await.map(|response| {
                        let (identity, auth_extensions) = response.into_parts();
                        (identity, None, auth_extensions)
                    })
                };
                let opened = match authenticated {
                    Ok((logic, previous, auth_extensions))
                        if !logic.subject_id.trim().is_empty() && logic.subject_id.len() <= 256 =>
                    {
                        sessions
                            .create_session_with_extensions(
                                logic.subject_id,
                                sender.clone(),
                                previous,
                                auth_extensions,
                            )
                            .await
                    }
                    Ok(_) => Err(ErrorCode::AuthenticationFailed.into()),
                    Err(error) => Err(error),
                };
                let auth_kind = if login.resume_token.is_empty() {
                    "credential"
                } else {
                    "relogin"
                };
                let response = match opened {
                    Ok(opened) => {
                        let identity = opened.identity().clone();
                        let response = protocol::LoginResponse {
                            request_id: login.request_id,
                            error_code: 0,
                            subject_id: identity.subject_id,
                            session_id: identity.session_id,
                            epoch: identity.epoch,
                            resume_token: opened.resume_token().to_owned(),
                            resume_token_ttl_ms: config.resume_token_ttl_ms,
                        };
                        let attached = match opened.complete_login(Frame {
                            version: VERSION,
                            content: Some(Content::LoggedIn(response)),
                        }) {
                            Ok(attached) => attached,
                            Err(error) => {
                                metrics::counter!(
                                    "tok_gateway_auth_total",
                                    "kind" => auth_kind,
                                    "result" => "error"
                                )
                                .increment(1);
                                opened.close();
                                return Err(error);
                            }
                        };
                        metrics::counter!(
                            "tok_gateway_auth_total",
                            "kind" => auth_kind,
                            "result" => "ok"
                        )
                        .increment(1);
                        *binding.0.lock().map_err(|_| ErrorCode::Internal)? =
                            Some(attached.clone());
                        session = Some(attached);
                        continue;
                    }
                    Err(error) => {
                        metrics::counter!(
                            "tok_gateway_auth_total",
                            "kind" => auth_kind,
                            "result" => "error"
                        )
                        .increment(1);
                        protocol::LoginResponse {
                            request_id: login.request_id,
                            error_code: error.code as u32,
                            subject_id: String::new(),
                            session_id: String::new(),
                            ..Default::default()
                        }
                    }
                };
                enqueue_content(&sender, Content::LoggedIn(response))?;
            }
            Content::Resume(resume) => {
                let result = if resume.request_id == 0 || resume.request_id <= last_request_id {
                    Err(ErrorCode::InvalidRequest.into())
                } else if session.is_some() {
                    Err(ErrorCode::InvalidState.into())
                } else {
                    sessions
                        .resume_session(
                            &resume.resume_token,
                            resume.ack_seq,
                            resume.request_id,
                            sender.clone(),
                        )
                        .await
                };
                last_request_id = last_request_id.max(resume.request_id);
                match result {
                    Ok(attached) => {
                        metrics::counter!("tok_gateway_resume_total", "result" => "ok")
                            .increment(1);
                        last_request_id = last_request_id.max(attached.last_request_id()?);
                        *binding.0.lock().map_err(|_| ErrorCode::Internal)? =
                            Some(attached.clone());
                        session = Some(attached);
                    }
                    Err(error) => {
                        metrics::counter!("tok_gateway_resume_total", "result" => "error")
                            .increment(1);
                        enqueue_content(
                            &sender,
                            Content::Resumed(protocol::ResumeResponse {
                                request_id: resume.request_id,
                                error_code: error.code as u32,
                                ..Default::default()
                            }),
                        )?;
                    }
                }
            }
            Content::RefreshResumeToken(refresh) => {
                let result = if refresh.request_id == 0 || refresh.request_id <= last_request_id {
                    Err(ErrorCode::InvalidRequest.into())
                } else if let Some(bound) = &session {
                    sessions
                        .refresh_resume_token(bound, refresh.request_id)
                        .await
                } else {
                    Err(ErrorCode::Unauthenticated.into())
                };
                last_request_id = last_request_id.max(refresh.request_id);
                if let Err(error) = result {
                    enqueue_content(
                        &sender,
                        Content::ResumeTokenRefreshed(protocol::RefreshResumeTokenResponse {
                            request_id: refresh.request_id,
                            error_code: error.code as u32,
                            ..Default::default()
                        }),
                    )?;
                }
            }
            Content::Request(request) => {
                let request = LogicalMessage {
                    kind: MessageKind::Request,
                    message_id: request.message_id,
                    request_id: request.request_id,
                    server_seq: None,
                    error_code: 0,
                    body: request.body,
                };
                let result = if request.request_id == 0
                    || request.request_id <= last_request_id
                    || request.message_id == 0
                {
                    Err(ErrorCode::InvalidRequest.into())
                } else if let Some(session) = &session {
                    session.submit(request.clone()).await
                } else {
                    Err(ErrorCode::Unauthenticated.into())
                };
                last_request_id = last_request_id.max(request.request_id);
                if let Err(error) = result {
                    if let Some(session) = &session {
                        session
                            .publish_response(
                                session::error_response(&request, error.code),
                                request.message_id,
                            )
                            .await?;
                    } else {
                        enqueue_content(
                            &sender,
                            Content::Error(protocol::ControlError {
                                request_id: request.request_id,
                                error_code: error.code as u32,
                            }),
                        )?;
                    }
                }
            }
            Content::Ack(ack) => {
                let result = session
                    .as_ref()
                    .ok_or_else(|| GatewayError::from(ErrorCode::Unauthenticated))
                    .and_then(|session| session.acknowledge(ack.ack_seq));
                if let Err(error) = result {
                    send_error(
                        &sender,
                        error.code,
                        Duration::from_millis(config.io_timeout_ms),
                    )
                    .await;
                    binding.close_session();
                    return Err(error);
                }
            }
            _ => {
                send_error(
                    &sender,
                    ErrorCode::InvalidState,
                    Duration::from_millis(config.io_timeout_ms),
                )
                .await;
                binding.close_session();
                return Err(ErrorCode::InvalidState.into());
            }
        }
    }
}
