//! Logic 接入组件：将任意异步字节流连接桥接到 `tok-session` 逻辑会话管理器，不拥有监听循环。

use crate::{
    ErrorCode, Gateway, GatewayIngress, GatewayTask, Result, codec::FrameCodec, logic::Config,
};
use std::{marker::PhantomData, sync::Arc, time::Duration};
use tok_core::Identity as SessionOwner;
use tok_session::{
    logic::{
        Pipeline, SessionManager,
        handoff::{HandoffRpcService, HandoffService},
    },
    ownership::Store as OwnershipStore,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_util::sync::CancellationToken;

/// 登录凭证的最大 UTF-8 字节数，不作为日志字段。
pub const MAX_CREDENTIAL_BYTES: usize = 1024;

/// 主体接入组件；默认适配 TCP，也可通过泛型参数复用至 TLS、内存流等任意异步字节流。
pub struct Ingress<C = TcpStream> {
    topic_interests: Option<tok_events::interest::Pool>,
    config: Arc<Config>,
    authenticator: super::auth::Service,
    sessions: SessionManager,
    codec: FrameCodec,
    rpc: Option<HandoffRpcService>,
    _connection: PhantomData<fn(C) -> C>,
}

impl<C> Ingress<C> {
    /// 直接基于外部已组装好的 `SessionManager` 构造接入组件，便于自由组合会话与传输层。
    pub fn from_manager(
        config: Config,
        authenticator: super::auth::Service,
        sessions: SessionManager,
    ) -> Result<Self> {
        config.validate().map_err(|_| ErrorCode::InvalidRequest)?;
        let codec = FrameCodec::new(
            config.max_frame_size,
            Duration::from_millis(config.io_timeout_ms),
        )?;
        Ok(Self {
            topic_interests: None,
            config: Arc::new(config),
            authenticator,
            sessions,
            codec,
            rpc: None,
            _connection: PhantomData,
        })
    }

    /// 安装使用共同执行上下文的 Tower 认证链。
    pub fn with_authentication_service<S>(mut self, service: S) -> Self
    where
        S: tower::Service<
                tok_execution::Request<String>,
                Response = tok_execution::Response<super::AuthenticatedIdentity>,
                Error = crate::GatewayError,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        self.authenticator = super::auth::Service::new(service);
        self
    }

    /// 根据已认证身份与本地能力计算初始主题，登录开放前通过同一异步成员入口完成。
    /// 回调必须短小且不阻塞；交接保留原主题，不重新应用新登录策略。
    pub fn with_topic_policy<F>(mut self, policy: F) -> Self
    where
        F: Fn(tok_execution::Request<tok_session::SessionIdentity>) -> Result<Vec<String>>
            + Send
            + Sync
            + 'static,
    {
        self.sessions = self.sessions.with_topic_policy(policy);
        self
    }

    /// 绑定跟随会话成员主题的组件，固定兴趣由组装层独立持有；接入前仅允许安装一次。
    /// Pool 的模板可捕获此 Ingress 的 sessions；弱绑定避免反向引用环。
    pub fn with_topic_interests(
        mut self,
        pool: tok_events::interest::Pool,
        components: Vec<String>,
    ) -> Result<Self> {
        self.sessions.bind_topic_interests(&pool, components)?;
        self.topic_interests = Some(pool);
        Ok(self)
    }

    /// 安装每会话扩展状态、生命周期通知与显式交接快照适配。
    pub fn with_session_extension(
        mut self,
        extension: Arc<dyn tok_session::logic::session::extension::Factory>,
    ) -> Result<Self> {
        self.sessions = self.sessions.with_session_extension(extension)?;
        Ok(self)
    }

    /// 在开始接入前安装准入、请求、事件、timer 和新下行处理链。
    pub fn with_pipeline(mut self, pipeline: Pipeline) -> Self {
        self.sessions = self.sessions.with_pipeline(pipeline);
        self
    }

    /// 初始化主体管理器作用域能力；开始接入前完成安装。
    pub fn with_extensions(mut self, extensions: tok_core::Extensions) -> Self {
        self.sessions = self.sessions.with_extensions(extensions);
        self
    }

    /// 注入交接内部 RPC 目录并登记主体管理器，不受交接开关限制。
    pub fn with_gateway_rpc(
        mut self,
        directory: Arc<dyn tok_core::ServiceDirectory>,
        service: &HandoffRpcService,
    ) -> Self {
        self.sessions = self.sessions.with_gateway_directory(directory);
        self.rpc = Some(service.clone());
        self
    }

    /// 注入交接出站 Tower 链，状态机仍控制调用顺序与期限。
    pub fn with_handoff_service(mut self, service: HandoffService) -> Self {
        self.sessions = self.sessions.with_handoff_service(service);
        self
    }

    /// 自定义从服务目录选择旧所有者的端点；选择结果仍须属于旧所有者节点。
    /// 此回调同步执行，必须短小且不阻塞。
    pub fn with_handoff_selector<F>(mut self, selector: F) -> Self
    where
        F: Fn(
                &[tok_core::ServiceDescriptor],
                &tok_core::Identity,
            ) -> Option<tok_core::ServiceDescriptor>
            + Send
            + Sync
            + 'static,
    {
        self.sessions = self.sessions.with_handoff_selector(Arc::new(selector));
        self
    }

    /// 组装纯本地签名凭证组件，验证不访问网络。
    pub fn with_resume_token_codec(
        mut self,
        store: Arc<dyn tok_session::credentials::ResumeTokenCodec>,
    ) -> Self {
        self.sessions = self.sessions.with_resume_token_codec(store);
        self
    }

    /// 注入认证、业务链及主体后端；开发模式使用临时恢复凭证。
    pub fn new(
        gateway: crate::Handle,
        config: Config,
        owner: SessionOwner,
        authenticator: super::auth::Service,
        ownership: Arc<dyn OwnershipStore>,
        pipeline: Pipeline,
    ) -> Result<Self> {
        let tokens = Arc::new(
            tok_session::resume_token::SignedResumeTokens::ephemeral()
                .map_err(|_| ErrorCode::Internal)?,
        );
        Self::new_with_components(
            gateway,
            config,
            owner,
            authenticator,
            ownership,
            pipeline,
            tokens,
        )
    }

    /// 显式注入业务链和本地凭证实现，不创建临时密钥。
    pub fn new_with_components(
        gateway: crate::Handle,
        config: Config,
        owner: SessionOwner,
        authenticator: super::auth::Service,
        ownership: Arc<dyn OwnershipStore>,
        pipeline: Pipeline,
        tokens: Arc<dyn tok_session::credentials::ResumeTokenCodec>,
    ) -> Result<Self> {
        config.validate().map_err(|_| ErrorCode::InvalidRequest)?;
        if owner.node_id != gateway.identity().node_id
            || owner.service_name != gateway.identity().service_name
        {
            return Err(ErrorCode::InvalidRequest.into());
        }
        let mut extensions = gateway.extensions().clone();
        extensions.insert(gateway.clone());
        let shutdown = gateway.cancellation().child_token();
        let sessions = SessionManager::new(
            Arc::new(config.session_config()),
            owner,
            ownership,
            pipeline,
            tokens,
            gateway.tasks(),
            extensions,
            shutdown,
        )?;
        Self::from_manager(config, authenticator, sessions)
    }

    /// 获取活动 session 的查询、提交与通知句柄，不能创建未认证会话。
    pub fn sessions(&self) -> SessionManager {
        self.sessions.clone()
    }
}

impl<C> GatewayIngress for Ingress<C>
where
    C: AsyncRead + AsyncWrite + crate::transport::PeerInfo + Unpin + Send + 'static,
{
    type Connection = C;
    fn initialize(&self) -> Result<()> {
        if let Some(service) = &self.rpc {
            service.register_logic(self.sessions.clone())?;
        }
        Ok(())
    }
    fn connection(&self, stream: C, shutdown: CancellationToken) -> GatewayTask {
        let config = Arc::clone(&self.config);
        let codec = self.codec.clone();
        let authenticator = self.authenticator.clone();
        let sessions = self.sessions.clone();
        Box::pin(async move {
            super::connection::serve_connection(
                stream,
                config,
                codec,
                authenticator,
                sessions,
                shutdown,
            )
            .await
            .map_err(std::io::Error::other)
        })
    }
    fn stop(&self) {
        self.sessions.close_all();
        if let Some(service) = &self.rpc
            && let Err(error) = service.unregister_logic(&self.sessions)
        {
            tracing::error!(code=?error.code,"撤销交接 RPC 注册失败");
        }
    }
    fn finish(&self) -> GatewayTask {
        let sessions = self.sessions.clone();
        Box::pin(async move {
            sessions.release_all_ownership().await;
            Ok(())
        })
    }
}

impl Gateway<Ingress<TcpStream>> {
    /// 便捷组装 TCP 主体接入组件；运行时只处理通用接入、任务监督和退出。
    pub fn logic(
        config: Config,
        owner: SessionOwner,
        authenticator: super::auth::Service,
        ownership: Arc<dyn OwnershipStore>,
        pipeline: Pipeline,
    ) -> Result<Self> {
        let limits = config.gateway_limits();
        Self::new(
            tok_core::service::Identity {
                node_id: owner.node_id.clone(),
                service_name: owner.service_name.clone(),
            },
            limits,
            |tasks| Ingress::new(tasks, config, owner, authenticator, ownership, pipeline),
        )
    }
}
