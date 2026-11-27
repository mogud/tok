//! Scene 接入组件的连接、队列与超时参数。

use serde::Deserialize;

/// Scene 接入配置校验失败。
#[derive(Debug, thiserror::Error)]
#[error("场景接入配置错误：{0}")]
pub struct ConfigError(pub String);

/// Scene 接入运行参数；不含局外所有权租约、timer 或下行补发缓存参数。
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// 同时持有的场景连接上限。
    pub max_connections: usize,
    /// 同时登记的活跃场景会话上限。
    pub max_sessions: usize,
    /// 单条连接下行有界发送队列容量。
    pub outbound_capacity: usize,
    /// 单帧正文最大字节数（不含 4 字节长度前缀），上限 4 MiB。
    pub max_frame_size: usize,
    /// 帧读写超时（兼空闲心跳超时），单位毫秒。
    pub io_timeout_ms: u64,
    /// 后端入场、消息与离场派发超时，单位毫秒。
    pub dispatch_timeout_ms: u64,
    /// 可选的单连接每秒最大入站帧数（令牌桶突发容量等于 1 秒配额）；`None` 表示不启用连接级限流。
    pub max_frames_per_sec: Option<u32>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_connections: 256,
            max_sessions: 1024,
            outbound_capacity: 128,
            max_frame_size: 262_144,
            io_timeout_ms: 15_000,
            dispatch_timeout_ms: 3_000,
            max_frames_per_sec: None,
        }
    }
}

impl Config {
    /// 提取通用网关连接与后台任务容量配置。
    pub fn gateway_limits(&self) -> crate::GatewayConfig {
        crate::GatewayConfig {
            max_connections: self.max_connections,
            max_tasks: self.max_sessions.clamp(1, 65_536),
            connection_drain_timeout: crate::DEFAULT_CONNECTION_DRAIN_TIMEOUT,
        }
    }

    /// 校验正数容量与有限期限。
    pub fn validate(&self) -> Result<(), ConfigError> {
        if [
            self.max_connections,
            self.max_sessions,
            self.outbound_capacity,
        ]
        .iter()
        .any(|value| *value == 0 || *value > 65_536)
            || self.max_frame_size == 0
            || self.max_frame_size > 4 * 1024 * 1024
            || self.io_timeout_ms == 0
            || self.io_timeout_ms > 86_400_000
            || self.dispatch_timeout_ms == 0
            || self.dispatch_timeout_ms > 60_000
            || self.max_frames_per_sec == Some(0)
        {
            return Err(ConfigError(
                "场景接入需要有限的正数容量、帧大小与读写/派发期限".into(),
            ));
        }
        Ok(())
    }
}
