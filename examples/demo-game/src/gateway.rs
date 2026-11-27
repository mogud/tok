//! 本地开发的 TCP 网关组装与示例认证，生产应用应替换认证实现和安全适配。

mod middleware;
use std::{sync::Arc, time::Duration};
use tok::core::{BoxFuture, Identity as SessionOwner};
use tok::{
    ServiceContext,
    gateway::{ErrorCode, Gateway, logic},
    grpc::Client,
    infra::routing::RendezvousRouter,
    lifecycle::task::BoxError,
    session::ownership::Store as OwnershipStore,
};

/// 仅供本地开发的 demo:<正整数 ID> 凭证，不是生产认证方案。
pub fn demo_authentication() -> logic::auth::Service {
    logic::auth::Service::new(tok::session::logic::rpc::tower::service_fn(
        |request: tok::execution::Request<String>| async move {
            let subject_id = request
                .input
                .strip_prefix("demo:")
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .ok_or(ErrorCode::AuthenticationFailed)?;
            Ok(tok::execution::Response::new(
                logic::AuthenticatedIdentity {
                    subject_id: subject_id.to_string(),
                },
            ))
        },
    ))
}

/// 初始化 TCP 监听并组装统一 Gateway 与 logic::Ingress。
pub struct PlayerIngressFactory {
    events: Option<tok::nats::Config>,
    config: logic::Config,
    ownership: Arc<dyn OwnershipStore>,
    tokens: Option<Arc<dyn tok::session::credentials::ResumeTokenCodec>>,
    gateway_rpc: Option<tok::session::logic::handoff::HandoffRpcService>,
}
impl PlayerIngressFactory {
    /// 配置经验证的开发网关，注入内存或共享 Redis 所有权。
    pub fn new(config: logic::Config, ownership: Arc<dyn OwnershipStore>) -> Self {
        Self {
            events: None,
            config,
            ownership,
            tokens: None,
            gateway_rpc: None,
        }
    }
    /// 显式开启 Core NATS；启动时确认订阅，消费任务由 Gateway 监督。
    pub fn with_events(mut self, events: tok::nats::Config) -> Self {
        self.events = Some(events);
        self
    }
    /// 注入本地恢复凭证组件。
    pub fn with_resume_token_codec(
        mut self,
        tokens: Arc<dyn tok::session::credentials::ResumeTokenCodec>,
    ) -> Self {
        self.tokens = Some(tokens);
        self
    }
    /// 注入统一交接内部 RPC 服务，由初始化后的玩家接入登记管理器。
    pub fn with_gateway_rpc(
        mut self,
        service: tok::session::logic::handoff::HandoffRpcService,
    ) -> Self {
        self.gateway_rpc = Some(service);
        self
    }
}
impl tok::Service for PlayerIngressFactory {
    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let binding = ctx
                .binding()
                .cloned()
                .ok_or_else(|| std::io::Error::other("示例玩家网关缺少端点配置"))?;
            if binding.service.protocol != "tcp" {
                return Err(std::io::Error::other("示例玩家网关要求 tcp 端点").into());
            }
            let listener = tokio::net::TcpListener::bind(binding.listen_address).await?;
            let config = self.config.clone();
            let clients = Arc::new(Client::new(
                Duration::from_millis(config.rpc_timeout_ms),
                64,
            )?);
            let executor = tok::session::logic::RpcService::new(
                "player",
                Arc::new(RendezvousRouter::new(Arc::clone(&binding.directory))),
                tok::session::logic::rpc::Client::new(clients),
            )?;
            let pipeline = tok::session::logic::Pipeline::from_service(executor)
                .with_admission_layer(middleware::Observe)
                .with_request_layer(middleware::Observe)
                .with_event_layer(middleware::Observe)
                .with_timer_layer(middleware::Observe)
                .with_downlink_layer(middleware::Observe);
            let tokens: Arc<dyn tok::session::credentials::ResumeTokenCodec> = match &self.tokens {
                Some(tokens) => Arc::clone(tokens),
                None => Arc::new(tok::session::resume_token::SignedResumeTokens::ephemeral()?),
            };
            let limits = config.gateway_limits();
            let bus = match &self.events {
                Some(events) => Some(tok::nats::Bus::connect(events.clone()).await?),
                None => None,
            };
            let ownership = Arc::clone(&self.ownership);
            let gateway_rpc = self.gateway_rpc.clone();
            let init_identity = ctx.identity().clone();
            let init_tasks = ctx.tasks();
            let gateway = Gateway::new_in(limits, ctx.init(), |gateway_context| {
                let ingress = logic::Ingress::new_with_components(
                    gateway_context,
                    config.clone(),
                    SessionOwner {
                        node_id: binding.service.node_id,
                        service_name: binding.service.service_name,
                    },
                    demo_authentication(),
                    ownership,
                    pipeline,
                    tokens,
                )?
                .with_session_extension(Arc::new(middleware::SessionStatistics))?;
                let ingress = match gateway_rpc {
                    Some(service) => ingress.with_gateway_rpc(binding.directory, &service),
                    None => ingress,
                };
                if let Some(bus) = &bus {
                    let ingress =
                        ingress.with_topic_policy(|_| Ok(vec![crate::events::TOPIC.into()]));
                    let sessions = ingress.sessions();
                    let capabilities = sessions.extensions();
                    let topics = tok::events::TopicFilter::Exact(tok::events::Topic::default());
                    // 内置组件只投递本地成员，各网关独立消费；同组组件须自行承担目标路由。
                    let components = vec![
                        (
                            "player.forward".into(),
                            crate::events::player_forwarder(
                                init_identity.clone(),
                                sessions.clone(),
                                topics.clone(),
                                None,
                            )
                            .map_err(|_| tok::gateway::ErrorCode::InvalidRequest)?
                            .with_extensions(capabilities.clone()),
                        ),
                        (
                            "player.notify".into(),
                            crate::events::value_notifier(init_identity, sessions, topics, None)
                                .map_err(|_| tok::gateway::ErrorCode::InvalidRequest)?
                                .with_extensions(capabilities),
                        ),
                    ];
                    let pool = tok::events::interest::Pool::new(
                        Default::default(),
                        Arc::new(bus.clone()),
                        init_tasks,
                        components,
                    )
                    .map_err(|_| tok::gateway::ErrorCode::InvalidRequest)?;
                    return ingress.with_topic_interests(
                        pool,
                        vec!["player.forward".into(), "player.notify".into()],
                    );
                }
                Ok(ingress)
            })?;
            let gateway = tok::application::gateway_task(gateway, listener, ctx.service_handle());
            ctx.spawn_task(
                "gateway",
                Box::pin(async move {
                    let result = gateway.await;
                    if let Some(bus) = bus {
                        bus.close().await?;
                    }
                    result?;
                    Ok(())
                }),
            )
            .await?;
            Ok(())
        })
    }
}
