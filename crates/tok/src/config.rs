//! TOML 配置解析与校验。端点描述不自动创建监听。

use std::{collections::BTreeSet, net::SocketAddr};

use serde::Deserialize;
use tok_core::ServiceDescriptor;

/// 应用配置解析或跨组件配置校验失败。
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// 无效配置及具体原因，不包含凭据。
    #[error("应用配置错误：{0}")]
    Invalid(String),
}
/// 应用配置操作结果。
pub type Result<T> = std::result::Result<T, Error>;

/// 配置选定的服务发现后端。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DiscoveryBackend {
    /// 单进程内存目录。
    Memory,
    /// 多进程开发用 Redis 租约注册与本地缓存。
    Redis,
    /// 配置可校验，运行后端尚未实现。
    Kubernetes,
}

/// session 所有权后端，独立于服务发现选择。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OwnershipBackend {
    /// 默认单进程内存所有权。
    #[default]
    Memory,
    /// 多网关共享 Redis 所有权；普通登录拒绝抢占，Resume 可显式协作交接。
    Redis,
}

/// 业务服务身份、可选初始化工厂及端点引用；实例加锁策略由组装层决定。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::module_name_repetitions,
    reason = "同一模块公开应用、端点和服务等配置类型，保留角色名称区分配置用途。"
)]
pub struct ServiceConfig {
    /// 节点内唯一的业务服务名，由游戏定义。
    pub service_name: String,
    /// 可选端点引用；纯事件或后台服务省略，不发布网络地址。
    #[serde(default)]
    pub endpoint: Option<String>,
    /// 可选的初始化工厂名称；省略时使用 service_name 查找注册工厂。
    #[serde(default)]
    pub factory: Option<String>,
}

impl ServiceConfig {
    /// 返回实际使用的工厂名称；显式指定优先，否则使用服务名。
    pub fn factory_name(&self) -> &str {
        self.factory.as_deref().unwrap_or(&self.service_name)
    }
}

/// 节点内可共享的监听端点；协议名由传输实现解释。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::module_name_repetitions,
    reason = "同一模块公开应用、端点和服务等配置类型，保留角色名称区分配置用途。"
)]
pub struct EndpointConfig {
    /// 节点内唯一的端点名称。
    pub name: String,
    /// 由传输实现解释，例如 grpc 或 tcp。
    pub protocol: String,
    /// 监听地址；发现后端应提供远端可连接地址。
    pub address: SocketAddr,
    /// 发现目录中发布的可连接地址，省略时使用 address。
    #[serde(default)]
    pub advertise_address: Option<SocketAddr>,
}

/// 一个游戏进程的配置；未知字段、重复名称与无效引用均被拒绝。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::module_name_repetitions,
    reason = "同一模块公开应用、端点和服务等配置类型，保留角色名称区分配置用途。"
)]
pub struct AppConfig {
    /// 可选 Core NATS 即时事件连接，独立于发现和 session 所有权。
    #[serde(default)]
    pub events: Option<tok_nats::Config>,
    /// 可选的本地固定共享密钥；省略时使用单进程临时密钥。
    #[serde(default)]
    pub resume_token: Option<tok_session::resume_token::Config>,
    /// 部署节点身份，节点内的所有业务服务共享此 ID。
    pub node_id: String,
    /// 服务发现后端选择。
    pub discovery: DiscoveryBackend,
    /// 仅在 discovery=redis 时配置的开发发现后端。
    #[serde(default)]
    pub redis_discovery: Option<tok_infra::discovery::redis::RedisDiscoveryConfig>,
    /// session 所有权后端；省略时使用 Memory，选择不随 discovery 隐式变化。
    #[serde(default)]
    pub ownership: OwnershipBackend,
    /// ownership=redis 时必需的共享所有权配置。
    #[serde(default)]
    pub redis_ownership: Option<tok_infra::ownership::redis::RedisOwnershipConfig>,
    /// 节点声明的端点列表，实际监听需显式组装；纯事件应用可以省略。
    #[serde(default)]
    pub endpoints: Vec<EndpointConfig>,
    /// 本进程启用的业务服务与可选端点绑定。
    pub services: Vec<ServiceConfig>,
    /// 进程级日志、指标和追踪配置。
    #[serde(default)]
    pub observability: tok_observability::Config,
    /// 玩家 TCP 网关的容量与期限；未组装网关时不创建监听。
    #[serde(default)]
    pub logic_gateway: tok_gateway::logic::Config,
    /// 局内 Scene 网关的容量、队列与超时；未组装 Scene 网关时不创建监听。
    #[serde(default)]
    pub scene_gateway: tok_gateway::scene::Config,
}

impl AppConfig {
    /// 从指定路径读取 TOML 文件并立即校验，包括可观测参数。
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let source = std::fs::read_to_string(path)
            .map_err(|error| Error::Invalid(format!("读取配置文件失败：{error}")))?;
        Self::from_toml(&source)
    }

    /// 解析并立即验证 TOML，包括可观测参数。
    pub fn from_toml(source: &str) -> Result<Self> {
        let config: Self =
            toml::from_str(source).map_err(|error| Error::Invalid(error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// 验证身份、端点和服务绑定，不连接外部依赖。
    pub fn validate(&self) -> Result<()> {
        if let Some(events) = &self.events {
            events
                .validate()
                .map_err(|error| Error::Invalid(error.to_string()))?;
        }
        if let Some(keys) = &self.resume_token {
            keys.validate()
                .map_err(|error| Error::Invalid(error.to_string()))?;
        }
        if self.logic_gateway.handoff_enabled
            && (self.resume_token.is_none()
                || self.ownership != OwnershipBackend::Redis
                || self.discovery == DiscoveryBackend::Memory)
        {
            return Err(Error::Invalid(
                "跨进程交接需要本地共用签名密钥、Redis 所有权及多节点发现".into(),
            ));
        }
        match (self.ownership, &self.redis_ownership) {
            (OwnershipBackend::Redis, Some(redis)) => {
                redis
                    .validate()
                    .map_err(|error| Error::Invalid(error.to_string()))?;
                if redis.operation_timeout_ms > self.logic_gateway.rpc_timeout_ms {
                    return Err(Error::Invalid("所有权操作期限不能大于网关调用期限".into()));
                }
            }
            (OwnershipBackend::Redis, None) => {
                return Err(Error::Invalid(
                    "Redis 所有权需要 redis_ownership 配置".into(),
                ));
            }
            (_, Some(_)) => {
                return Err(Error::Invalid(
                    "redis_ownership 仅适用于 Redis 所有权".into(),
                ));
            }
            _ => {}
        }
        match (self.discovery, &self.redis_discovery) {
            (DiscoveryBackend::Redis, Some(redis)) => redis
                .validate()
                .map_err(|error| Error::Invalid(error.to_string()))?,
            (DiscoveryBackend::Redis, None) => {
                return Err(Error::Invalid("Redis 发现需要 redis_discovery 配置".into()));
            }
            (_, Some(_)) => {
                return Err(Error::Invalid("redis_discovery 仅适用于 Redis 发现".into()));
            }
            _ => {}
        }
        self.logic_gateway
            .validate()
            .map_err(|error| Error::Invalid(error.to_string()))?;
        self.observability
            .validate()
            .map_err(|error| Error::Invalid(error.to_string()))?;
        if self.node_id.trim().is_empty() {
            return Err(Error::Invalid("node_id 不能为空".into()));
        }
        if self.discovery == DiscoveryBackend::Redis
            && (self.node_id.len() > 256 || self.services.len() > 64)
        {
            return Err(Error::Invalid(
                "Redis 发现限制 node_id 为 256 字节、每节点最多 64 个服务".into(),
            ));
        }
        if self.services.is_empty() {
            return Err(Error::Invalid("至少需要配置一个服务".into()));
        }
        let mut endpoint_names = BTreeSet::new();
        for endpoint in &self.endpoints {
            let advertised = endpoint.advertise_address.unwrap_or(endpoint.address);
            if advertised.port() == 0
                || (self.discovery == DiscoveryBackend::Redis && advertised.ip().is_unspecified())
            {
                return Err(Error::Invalid("Redis 发现需要可连接的发布地址".into()));
            }
            if endpoint.name.trim().is_empty()
                || endpoint.protocol.trim().is_empty()
                || endpoint.address.port() == 0
            {
                return Err(Error::Invalid("端点需要名称、协议和非零端口".into()));
            }
            if !endpoint_names.insert(&endpoint.name) {
                return Err(Error::Invalid(format!("重复的端点名称：{}", endpoint.name)));
            }
        }
        let mut identities = BTreeSet::new();
        for service in &self.services {
            if service
                .factory
                .as_ref()
                .is_some_and(|name| name.trim().is_empty() || name.len() > 64)
            {
                return Err(Error::Invalid("工厂名称无效".into()));
            }
            if service.service_name.trim().is_empty() {
                return Err(Error::Invalid("服务名不能为空".into()));
            }
            if let Some(endpoint) = &service.endpoint
                && !endpoint_names.contains(endpoint)
            {
                return Err(Error::Invalid(format!(
                    "服务 {} 引用了不存在的端点：{}",
                    service.service_name, endpoint
                )));
            }
            if !identities.insert(&service.service_name) {
                return Err(Error::Invalid(format!(
                    "节点内重复的服务名：{}",
                    service.service_name
                )));
            }
        }
        self.scene_gateway
            .validate()
            .map_err(|error| Error::Invalid(error.to_string()))?;
        Ok(())
    }

    /// 按配置构建本地签名恢复凭证组件：提供 `resume_token` 时使用固定密钥，否则生成单进程开发用临时密钥。
    pub fn build_resume_tokens(
        &self,
    ) -> Result<std::sync::Arc<tok_session::resume_token::SignedResumeTokens>> {
        let tokens = match &self.resume_token {
            Some(config) => tok_session::resume_token::SignedResumeTokens::new(config.clone())
                .map_err(|error| Error::Invalid(error.to_string()))?,
            None => tok_session::resume_token::SignedResumeTokens::ephemeral()
                .map_err(|error| Error::Invalid(error.to_string()))?,
        };
        Ok(std::sync::Arc::new(tokens))
    }

    /// 返回有网络端点的配置描述；无端点服务不进入发现，不表示服务已经启动或就绪。
    pub fn service_descriptors(&self) -> Result<Vec<ServiceDescriptor>> {
        self.services
            .iter()
            .filter(|service| service.endpoint.is_some())
            .map(|service| {
                let endpoint = self
                    .endpoints
                    .iter()
                    .find(|endpoint| Some(endpoint.name.as_str()) == service.endpoint.as_deref())
                    .ok_or_else(|| {
                        Error::Invalid(format!("服务端点不存在：{}", service.service_name))
                    })?;
                Ok(ServiceDescriptor {
                    node_id: self.node_id.clone(),
                    service_name: service.service_name.clone(),
                    protocol: endpoint.protocol.clone(),
                    address: endpoint.advertise_address.unwrap_or(endpoint.address),
                })
            })
            .collect()
    }
}
