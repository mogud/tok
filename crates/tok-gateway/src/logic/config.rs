//! Ingress 的协议、session 与租约参数；由服务工厂显式选择使用。

use serde::Deserialize;

/// 主体接入运行参数校验失败。
#[derive(Debug, thiserror::Error)]
#[error("主体接入配置错误：{0}")]
pub struct ConfigError(pub String);

/// Logic 接入组件的 TCP、串行 session、租约、恢复与跨网关交接参数。
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// 显式开启跨网关交接，需组装本地共用密钥及内部端点。
    pub handoff_enabled: bool,
    /// 目录中的网关内部 RPC 服务名，同节点按 owner.service_name 分发。
    pub gateway_rpc_service_name: String,
    /// 整次交接的总期限，单位毫秒。
    pub handoff_timeout_ms: u64,
    /// 每节点保留的交接记录数量上限。
    pub max_handoffs: usize,
    /// 单次交接快照的 protobuf 编码字节上限。
    pub max_handoff_bytes: usize,
    /// 同时持有的 TCP 连接数。
    pub max_connections: usize,
    /// 主体执行目录的最大条目数，关闭且无人使用的条目可回收。
    pub max_sessions: usize,
    /// 每个主体等待执行的请求数，不包含正在执行的请求。
    pub queue_capacity: usize,
    /// 每条连接等待发送的控制、回应与通知数。
    pub outbound_capacity: usize,
    /// TCP 正文最大字节数，不包含 4 字节长度前缀。
    pub max_frame_size: usize,
    /// 完整帧读写期限，单位毫秒。
    pub io_timeout_ms: u64,
    /// 认证扩展点期限，单位毫秒。
    pub auth_timeout_ms: u64,
    /// logic 执行与所有权后端操作期限，单位毫秒。
    pub rpc_timeout_ms: u64,
    /// 所有权租期，单位毫秒。
    pub ownership_ttl_ms: u64,
    /// 空闲 session 的续租间隔，单位毫秒。
    pub renew_interval_ms: u64,
    /// 每个逻辑 session 加入的事件主题上限，最多 1024。
    pub max_topics: usize,
    /// 每个 session 的 timer 数量上限。
    pub max_timers: usize,
    /// 每个 session 所有 timer 的 ID 与正文总字节上限。
    pub max_timer_bytes: usize,
    /// 下行缓存从原始发布时间起的保留时长，单位毫秒。
    pub replay_ttl_ms: u64,
    /// 每个 session 的下行缓存条数上限，允许淘汰未确认记录。
    pub replay_capacity: usize,
    /// 每个 session 的编码下行正文总字节上限，不小于 max_frame_size。
    pub replay_max_bytes: usize,
    /// 断线后保留 session、租约、timer 与缓存的时长；零表示立即关闭，单位毫秒。
    pub disconnect_grace_ms: u64,
    /// 恢复凭证的身份有效期，独立于会话宽限期，单位毫秒。
    pub resume_token_ttl_ms: u64,
    /// 可选的单连接每秒最大入站帧数（令牌桶突发容量等于 1 秒配额）；`None` 表示不启用连接级限流。
    pub max_frames_per_sec: Option<u32>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            handoff_enabled: false,
            gateway_rpc_service_name: "gateway-rpc".into(),
            handoff_timeout_ms: 15000,
            max_handoffs: 16,
            max_handoff_bytes: 8 * 1024 * 1024,
            max_connections: 128,
            max_sessions: 1024,
            queue_capacity: 64,
            outbound_capacity: 64,
            max_frame_size: 1_048_576,
            io_timeout_ms: 15_000,
            auth_timeout_ms: 5000,
            rpc_timeout_ms: 5000,
            ownership_ttl_ms: 30_000,
            renew_interval_ms: 10_000,
            max_timers: 128,
            max_topics: 64,
            max_timer_bytes: 1_048_576,
            replay_ttl_ms: 30_000,
            replay_capacity: 256,
            replay_max_bytes: 4_194_304,
            disconnect_grace_ms: 30_000,
            resume_token_ttl_ms: 3_600_000,
            max_frames_per_sec: None,
        }
    }
}

impl Config {
    /// 提取逻辑会话运行时参数，不包含连接数和连接读写/认证超时。
    pub fn session_config(&self) -> tok_session::logic::Config {
        tok_session::logic::Config {
            handoff_enabled: self.handoff_enabled,
            gateway_rpc_service_name: self.gateway_rpc_service_name.clone(),
            handoff_timeout_ms: self.handoff_timeout_ms,
            max_handoffs: self.max_handoffs,
            max_handoff_bytes: self.max_handoff_bytes,
            max_sessions: self.max_sessions,
            queue_capacity: self.queue_capacity,
            outbound_capacity: self.outbound_capacity,
            max_frame_size: self.max_frame_size,
            rpc_timeout_ms: self.rpc_timeout_ms,
            ownership_ttl_ms: self.ownership_ttl_ms,
            renew_interval_ms: self.renew_interval_ms,
            max_topics: self.max_topics,
            max_timers: self.max_timers,
            max_timer_bytes: self.max_timer_bytes,
            replay_ttl_ms: self.replay_ttl_ms,
            replay_capacity: self.replay_capacity,
            replay_max_bytes: self.replay_max_bytes,
            disconnect_grace_ms: self.disconnect_grace_ms,
            resume_token_ttl_ms: self.resume_token_ttl_ms,
        }
    }
    /// 从主体参数提取通用连接和后台任务容量；session 数量限制由主体目录同时执行。
    pub fn gateway_limits(&self) -> crate::GatewayConfig {
        crate::GatewayConfig {
            max_connections: self.max_connections,
            max_tasks: self
                .max_sessions
                .saturating_add(if self.handoff_enabled {
                    self.max_handoffs
                } else {
                    0
                })
                .min(65536),
            connection_drain_timeout: crate::DEFAULT_CONNECTION_DRAIN_TIMEOUT,
        }
    }
    /// 验证正数、容量上限及租期对调用和续租间隔的覆盖。
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_connections == 0
            || self.max_connections > 65_536
            || self.io_timeout_ms == 0
            || self.io_timeout_ms > 86_400_000
            || self.auth_timeout_ms == 0
            || self.auth_timeout_ms > 86_400_000
            || self.max_frames_per_sec == Some(0)
        {
            return Err(ConfigError(
                "主体网关需要有限的正数连接容量与读写、认证期限".into(),
            ));
        }
        self.session_config()
            .validate()
            .map_err(|error| ConfigError(error.0))
    }
}
