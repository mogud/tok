//! 统一 Gateway 的传输接入契约，默认提供 TCP 监听适配，按 feature 可选启用 TLS 与 KCP 传输。

#[cfg(feature = "kcp")]
pub mod kcp;
#[cfg(feature = "tls")]
pub mod tls;

use std::{future::Future, net::SocketAddr, pin::Pin};
use tokio::net::{TcpListener, TcpStream};

/// 客户端连接对端网络地址元信息；由网关自动注入认证请求 `Extensions`，不跨进程序列化。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PeerAddr(pub SocketAddr);

/// 可选的连接对端地址查询契约；TCP、TLS 与 KCP 连接自动提供真实对端地址，测试内存流默认返回 `None`。
pub trait PeerInfo {
    /// 返回对端网络地址（若底层流无网络地址则返回 `None`）。
    fn peer_addr(&self) -> Option<SocketAddr> {
        None
    }
}

impl PeerInfo for TcpStream {
    fn peer_addr(&self) -> Option<SocketAddr> {
        TcpStream::peer_addr(self).ok()
    }
}

impl PeerInfo for tokio::io::DuplexStream {}

/// 等待一项接入的异步操作，必须可取消且不能遗留后台任务。
pub type AcceptTask<'a, C> = Pin<Box<dyn Future<Output = std::io::Result<C>> + Send + 'a>>;

/// 监听接入适配；连接对象由组件解释，不强制其他协议套用 TCP socket。
#[expect(
    clippy::module_name_repetitions,
    reason = "公开传输契约明确限定网关接入，避免与内部 RPC 传输混淆。"
)]
pub trait GatewayTransport: Send {
    /// 每次接入交给组件处理的对象。
    type Connection: Send + 'static;
    /// 等待一次接入，取消后应可继续等待，不能丢失已交付给调用方的连接。
    fn accept(&mut self) -> AcceptTask<'_, Self::Connection>;
}
impl GatewayTransport for TcpListener {
    type Connection = TcpStream;
    fn accept(&mut self) -> AcceptTask<'_, TcpStream> {
        Box::pin(async move {
            let (stream, _) = TcpListener::accept(self).await?;
            stream.set_nodelay(true)?;
            Ok(stream)
        })
    }
}
