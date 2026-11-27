#![expect(
    clippy::module_name_repetitions,
    reason = "TLS 接入包装保留 Tls 前缀，跨模块导入时与明文接入组件明确区分。"
)]
//! 可插拔 TLS 接入适配：在受监督连接任务内完成有界握手，避免慢客户端阻塞 accept 循环。
//!
//! 证书、私钥、ALPN 与可选客户端认证由应用通过 [`rustls::ServerConfig`] 配置，
//! 框架不另造证书文件模型；断线恢复不迁移旧连接的 TLS 流量密钥。

use crate::{ErrorCode, GatewayIngress, GatewayTask, Result};
use std::{marker::PhantomData, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_util::sync::CancellationToken;

pub use tokio_rustls::{TlsAcceptor, rustls, server::TlsStream};

impl<C: super::PeerInfo> super::PeerInfo for TlsStream<C> {
    fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        self.get_ref().0.peer_addr()
    }
}

/// 将任意面向 [`TlsStream`] 的接入组件包装为接收底层明文字节流的 [`GatewayIngress`]。
///
/// 握手在每个连接任务内独立执行并受 `handshake_timeout` 与网关取消信号约束，
/// 不阻塞 `Gateway::serve` 的 accept 循环，也不在握手前创建逻辑会话。
pub struct TlsIngress<I, C = TcpStream> {
    inner: Arc<I>,
    acceptor: TlsAcceptor,
    handshake_timeout: Duration,
    _connection: PhantomData<fn(C) -> C>,
}

impl<I, C> TlsIngress<I, C> {
    /// 使用调用方提供的 `rustls::ServerConfig` 和有界握手期限包装内层接入组件。
    ///
    /// 握手期限须在 1 毫秒至 60 秒之间。
    pub fn new(
        inner: I,
        config: Arc<rustls::ServerConfig>,
        handshake_timeout: Duration,
    ) -> Result<Self> {
        if handshake_timeout.is_zero() || handshake_timeout > Duration::from_secs(60) {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(Self {
            inner: Arc::new(inner),
            acceptor: TlsAcceptor::from(config),
            handshake_timeout,
            _connection: PhantomData,
        })
    }

    /// 访问被包装的内层接入组件（例如取得 `logic::Ingress::sessions()`）。
    pub fn inner(&self) -> &I {
        &self.inner
    }
}

impl<I, C> GatewayIngress for TlsIngress<I, C>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    I: GatewayIngress<Connection = TlsStream<C>>,
{
    type Connection = C;

    fn initialize(&self) -> Result<()> {
        self.inner.initialize()
    }

    fn connection(&self, stream: C, shutdown: CancellationToken) -> GatewayTask {
        let inner = Arc::clone(&self.inner);
        let acceptor = self.acceptor.clone();
        let timeout = self.handshake_timeout;
        Box::pin(async move {
            let accepted = tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    metrics::counter!("tok_gateway_tls_handshake_total", "result" => "cancelled")
                        .increment(1);
                    return Ok(());
                }
                result = tokio::time::timeout(timeout, acceptor.accept(stream)) => result,
            };
            let tls_stream = match accepted {
                Ok(Ok(stream)) => {
                    metrics::counter!("tok_gateway_tls_handshake_total", "result" => "ok")
                        .increment(1);
                    stream
                }
                Ok(Err(error)) => {
                    metrics::counter!("tok_gateway_tls_handshake_total", "result" => "error")
                        .increment(1);
                    tracing::debug!(kind = ?error.kind(), "TLS 握手失败");
                    return Err(error);
                }
                Err(_) => {
                    metrics::counter!("tok_gateway_tls_handshake_total", "result" => "timeout")
                        .increment(1);
                    tracing::debug!("TLS 握手超时");
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "TLS 握手超时",
                    ));
                }
            };
            inner.connection(tls_stream, shutdown).await
        })
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn finish(&self) -> GatewayTask {
        self.inner.finish()
    }
}
