#![expect(
    clippy::module_name_repetitions,
    reason = "KCP 传输类型保留 Kcp 前缀，跨模块导入时与 TCP/TLS 明确区分。"
)]
//! 可插拔 KCP（UDP）传输适配，面向局内低延迟高频场景（如战斗服直连或 Scene 网关）。
//!
//! [`KcpListener`] 实现 [`GatewayTransport`]，每次接入产出实现 `AsyncRead + AsyncWrite`
//! 的 [`KcpStream`]，可直接组合 [`crate::scene::Ingress<KcpStream>`] 或外层 [`crate::transport::tls::TlsIngress`]。

use super::{AcceptTask, GatewayTransport};
use crate::{ErrorCode, Result};
use serde::Deserialize;
use std::{net::SocketAddr, time::Duration};

pub use tokio_kcp::{KcpConfig, KcpListener, KcpNoDelayConfig, KcpStream};

impl super::PeerInfo for KcpStream {}

/// KCP 低延迟传输配置；默认值面向局内高频低延迟（开启 nodelay、10ms 刷新、快速重传与流模式）。
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// 单个 UDP 报文的最大传输单元（字节），允许 512 至 1500。
    pub mtu: usize,
    /// 是否启用 KCP nodelay 极速模式。
    pub nodelay: bool,
    /// 内部刷新间隔（毫秒），允许 1 至 1000。
    pub interval_ms: i32,
    /// 快速重传触发次数，允许 0 至 10。
    pub resend: i32,
    /// 是否关闭拥塞流控以换取更低尾延迟。
    pub nc: bool,
    /// 发送窗口大小（包数），允许 16 至 4096。
    pub snd_wnd: u16,
    /// 接收窗口大小（包数），允许 16 至 4096。
    pub rcv_wnd: u16,
    /// 是否采用流模式；配合长度前缀分帧编解码器时应保持为 `true`。
    pub stream: bool,
    /// 无数据包交互后的 KCP 会话超时（毫秒），允许 1000 至 300000。
    pub session_expire_ms: u64,
    /// 写入后立即刷出以降低延迟。
    pub flush_write: bool,
    /// 收到对端数据包后立即回 ACK。
    pub flush_acks_input: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            mtu: 1400,
            nodelay: true,
            interval_ms: 10,
            resend: 2,
            nc: true,
            snd_wnd: 128,
            rcv_wnd: 128,
            stream: true,
            session_expire_ms: 30_000,
            flush_write: true,
            flush_acks_input: true,
        }
    }
}

impl Config {
    /// 校验配置边界并转换为 `tokio_kcp::KcpConfig`。
    pub fn to_kcp_config(&self) -> Result<KcpConfig> {
        if !(512..=1500).contains(&self.mtu)
            || !(1..=1000).contains(&self.interval_ms)
            || !(0..=10).contains(&self.resend)
            || !(16..=4096).contains(&self.snd_wnd)
            || !(16..=4096).contains(&self.rcv_wnd)
            || !(1_000..=300_000).contains(&self.session_expire_ms)
        {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(KcpConfig {
            mtu: self.mtu,
            nodelay: KcpNoDelayConfig {
                nodelay: self.nodelay,
                interval: self.interval_ms,
                resend: self.resend,
                nc: self.nc,
            },
            wnd_size: (self.snd_wnd, self.rcv_wnd),
            session_expire: Duration::from_millis(self.session_expire_ms),
            flush_write: self.flush_write,
            flush_acks_input: self.flush_acks_input,
            stream: self.stream,
            allow_recv_empty_packet: false,
        })
    }
}

/// 校验配置并绑定 UDP/KCP 监听端口。
pub async fn bind(addr: SocketAddr, config: &Config) -> std::io::Result<KcpListener> {
    let kcp_config = config
        .to_kcp_config()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "KCP 配置无效"))?;
    KcpListener::bind(kcp_config, addr)
        .await
        .map_err(Into::into)
}

impl GatewayTransport for KcpListener {
    type Connection = KcpStream;

    fn accept(&mut self) -> AcceptTask<'_, KcpStream> {
        Box::pin(async move {
            KcpListener::accept(self)
                .await
                .map(|(stream, _)| stream)
                .map_err(Into::into)
        })
    }
}
