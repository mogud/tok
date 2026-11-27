//! 统一的游戏业务服务抽象：公共服务、玩家逻辑服务、网关服务与后台服务均实现同一 [`Service`] 契约，
//! 仅通过在 `declare` 与 `setup` 中安装不同组件（RPC、Gateway、Reminder、后台任务等）区分职责。

use crate::{
    AppConfig,
    application::{Binding, gateway_task, reminder_task},
};
use std::sync::Arc;
use tok_core::{BoxFuture, Extensions, ServiceDirectory, service::Identity};
use tok_lifecycle::{self as lifecycle, task::BoxError};
use tokio_util::sync::CancellationToken;

/// 服务在注册阶段声明的共享协议入口；网关或纯后台服务无需声明。
#[expect(
    clippy::module_name_repetitions,
    reason = "与 Service / ServiceContext 成对导出，保留 Service 前缀区分其他模块声明类型。"
)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServiceDecl {
    pub(crate) public_rpc: bool,
    pub(crate) logic_rpc: bool,
}

impl ServiceDecl {
    /// 声明本服务在配置的 gRPC 端点上挂载普通业务 RPC 入口（`tok::message::rpc`）。
    pub fn public_rpc(&mut self) -> &mut Self {
        self.public_rpc = true;
        self
    }

    /// 声明本服务在配置的 gRPC 端点上挂载玩家逻辑会话 RPC 入口（`tok::session::logic::rpc`）。
    pub fn logic_rpc(&mut self) -> &mut Self {
        self.logic_rpc = true;
        self
    }
}

/// 服务优雅停服清理阶段的只读上下文。
#[derive(Clone)]
pub struct StopContext {
    identity: Identity,
    config: Arc<AppConfig>,
}

impl StopContext {
    pub(crate) fn new(identity: Identity, config: Arc<AppConfig>) -> Self {
        Self { identity, config }
    }

    /// 当前节点与业务服务身份。
    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// 当前进程已校验的应用配置。
    pub fn config(&self) -> &AppConfig {
        &self.config
    }
}

/// 服务初始化上下文：提供组件安装快捷方法，同时保留底层 `Init` 与能力句柄以便随时下钻定制。
#[expect(
    clippy::module_name_repetitions,
    reason = "与 Service / ServiceDecl 成对导出，保留 Service 前缀区分执行 Context。"
)]
pub struct ServiceContext {
    init: lifecycle::Init,
    config: Arc<AppConfig>,
    directory: Arc<dyn ServiceDirectory>,
    locks: Option<Arc<dyn tok_core::lock::Backend>>,
}

impl ServiceContext {
    pub(crate) fn new(
        init: lifecycle::Init,
        config: Arc<AppConfig>,
        directory: Arc<dyn ServiceDirectory>,
        locks: Option<Arc<dyn tok_core::lock::Backend>>,
    ) -> Self {
        Self {
            init,
            config,
            directory,
            locks,
        }
    }

    /// 当前节点与业务服务身份。
    pub fn identity(&self) -> &Identity {
        &self.init.identity
    }

    /// 当前进程已校验的应用配置。
    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    /// 业务调用使用的服务发现查询目录。
    pub fn directory(&self) -> Arc<dyn ServiceDirectory> {
        Arc::clone(&self.directory)
    }

    /// 进程级注入的请求锁后端（通过 `Application::with_lock_backend` 配置）。
    pub fn locks(&self) -> Option<Arc<dyn tok_core::lock::Backend>> {
        self.locks.clone()
    }

    /// 当前服务的网络端点绑定信息（无端点后台服务为 `None`）。
    pub fn binding(&self) -> Option<&Binding> {
        self.init.extensions.get::<Binding>()
    }

    /// 所属服务的生命周期句柄。
    pub fn service_handle(&self) -> &lifecycle::Handle {
        &self.init.service
    }

    /// 受监督后台任务入口。
    pub fn tasks(&self) -> lifecycle::task::Handle {
        self.init.service.tasks()
    }

    /// 当前服务的协作退出取消令牌。
    pub fn cancellation(&self) -> CancellationToken {
        self.init.service.cancellation()
    }

    /// 初始化扩展容器（包含框架注入的 `Binding` 与 RPC 绑定）。
    pub fn extensions(&self) -> &Extensions {
        &self.init.extensions
    }

    /// 访问底层 `tok_lifecycle::Init`（用于 `Gateway::new_in` 等细粒度组装）。
    pub fn init(&self) -> &lifecycle::Init {
        &self.init
    }

    /// 可变访问底层 `tok_lifecycle::Init`。
    pub fn init_mut(&mut self) -> &mut lifecycle::Init {
        &mut self.init
    }

    /// 安装普通业务 RPC 处理链（需在 `declare` 中声明 `decl.public_rpc()`）。
    pub fn install_public_rpc<S>(&self, handler: S) -> Result<(), BoxError>
    where
        S: tower::Service<
                tok_execution::Request<(
                    tok_message::rpc::CallContext,
                    tok_message::rpc::protocol::internal::v1::Payload,
                )>,
                Response = tok_execution::Response<
                    tok_message::rpc::protocol::internal::v1::CallResponse,
                >,
                Error = tok_grpc::tonic::Status,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let binding = self
            .init
            .extensions
            .get::<tok_message::rpc::Binding>()
            .ok_or_else(|| {
                std::io::Error::other(
                    "缺少普通业务 RPC 绑定；请在 Service::declare 中调用 decl.public_rpc()",
                )
            })?;
        binding.install(&self.init, handler)?;
        Ok(())
    }

    /// 使用进程级请求锁后端包装 [`crate::router::PublicRouter`] 并安装为普通业务 RPC 处理链。
    ///
    /// 要求应用已通过 `Application::with_lock_backend` 注入锁后端，且 `Service::declare` 已声明 `decl.public_rpc()`。
    pub fn install_locked_public_rpc(
        &self,
        router: crate::router::PublicRouter,
    ) -> Result<(), BoxError> {
        let locks = self.locks().ok_or_else(|| {
            std::io::Error::other(
                "缺少进程级请求锁后端；请在组装时调用 Application::with_lock_backend",
            )
        })?;
        let handler = router.into_locked_service(locks, &self.identity().service_name)?;
        self.install_public_rpc(handler)
    }

    /// 安装玩家逻辑会话 RPC 处理链（需在 `declare` 中声明 `decl.logic_rpc()`）。
    pub fn install_logic_rpc<S>(&self, handler: S) -> Result<(), BoxError>
    where
        S: tower::Service<
                tok_execution::Request<tok_session::logic::rpc::Input>,
                Response = tok_execution::Response<tok_session::logic::rpc::Output>,
                Error = tok_grpc::tonic::Status,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let binding = self
            .init
            .extensions
            .get::<tok_session::logic::rpc::Binding>()
            .ok_or_else(|| {
                std::io::Error::other(
                    "缺少玩家逻辑 RPC 绑定；请在 Service::declare 中调用 decl.logic_rpc()",
                )
            })?;
        binding.install(&self.init, handler)?;
        Ok(())
    }

    /// 将已组装的任意 `Gateway` 与传输（TCP / TLS / KCP / 自定义传输）作为受监督组件挂载到本服务。
    pub async fn install_gateway<I, T>(
        &self,
        gateway: tok_gateway::Gateway<I>,
        transport: T,
    ) -> Result<(), BoxError>
    where
        I: tok_gateway::GatewayIngress,
        T: tok_gateway::transport::GatewayTransport<Connection = I::Connection> + 'static,
    {
        let task = gateway_task(gateway, transport, &self.init.service);
        self.init.service.tasks().launch("gateway", task).await?;
        Ok(())
    }

    /// 快捷绑定 TCP 端点并挂载逻辑会话网关组件，返回 [`tok_session::logic::SessionManager`]。
    pub async fn install_tcp_logic_gateway(
        &self,
        authenticator: tok_gateway::logic::auth::Service,
        ownership: Arc<dyn tok_session::ownership::Store>,
        pipeline: tok_session::logic::Pipeline,
    ) -> Result<tok_session::logic::SessionManager, BoxError> {
        let binding = self
            .binding()
            .cloned()
            .ok_or_else(|| std::io::Error::other("TCP 逻辑网关服务缺少端点 Binding"))?;
        let listener = tokio::net::TcpListener::bind(binding.listen_address).await?;
        let tokens = self.config.build_resume_tokens()?;
        let gateway_config = self.config.logic_gateway.clone();
        let limits = gateway_config.gateway_limits();
        let owner = self.identity().clone();
        let gateway = tok_gateway::Gateway::new_in(limits, &self.init, move |handle| {
            tok_gateway::logic::Ingress::new_with_components(
                handle,
                gateway_config,
                owner,
                authenticator,
                ownership,
                pipeline,
                tokens,
            )
        })?;
        let sessions = gateway.ingress().sessions();
        self.install_gateway(gateway, listener).await?;
        Ok(sessions)
    }

    /// 快捷绑定 TCP 端点并挂载局内 Scene 网关组件，返回 [`tok_session::scene::SceneManager`]。
    pub async fn install_tcp_scene_gateway(
        &self,
        tokens: Arc<dyn tok_session::scene::SceneTokenCodec>,
        pipeline: tok_session::scene::ScenePipeline,
    ) -> Result<tok_session::scene::SceneManager, BoxError> {
        let binding = self
            .binding()
            .cloned()
            .ok_or_else(|| std::io::Error::other("TCP Scene 网关服务缺少端点 Binding"))?;
        let listener = tokio::net::TcpListener::bind(binding.listen_address).await?;
        let scene_config = self.config.scene_gateway.clone();
        let limits = scene_config.gateway_limits();
        let gateway = tok_gateway::Gateway::new_in(limits, &self.init, move |handle| {
            tok_gateway::scene::Ingress::new(handle, scene_config, tokens, pipeline)
        })?;
        let sessions = gateway.ingress().sessions();
        self.install_gateway(gateway, listener).await?;
        Ok(sessions)
    }

    /// 在本服务内挂载受监督的公共服务 Reminder 后台调度组件。
    pub async fn install_reminder<S>(
        &self,
        service: tok_reminder::ReminderService,
        config: tok_reminder::RunnerConfig,
        handler: S,
    ) -> Result<(), BoxError>
    where
        S: tower::Service<
                tok_execution::Request<tok_reminder::TriggeredReminder>,
                Response = tok_execution::Response<tok_reminder::TriggerOutcome>,
                Error = tok_reminder::Error,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let runner = tok_reminder::Runner::new(service, self.identity().clone(), config, handler)?
            .with_extensions(self.init.extensions.clone());
        let task = reminder_task(runner, &self.init.service);
        self.init.service.tasks().launch("reminder", task).await?;
        Ok(())
    }

    /// 启动受本服务生命周期监督的自定义后台任务。
    pub async fn spawn_task(
        &self,
        name: impl Into<String>,
        task: lifecycle::task::Task,
    ) -> Result<(), BoxError> {
        self.init.service.tasks().launch(name, task).await?;
        Ok(())
    }
}

/// 统一的游戏业务服务契约。
///
/// 公共服务、玩家逻辑服务、网关服务与后台服务均实现本 trait，通过 `Application::mount`
/// 以完全一致的样式注册到应用进程，仅在 `declare` 与 `setup` 中安装各自所需的组件。
pub trait Service: Send + Sync + 'static {
    /// 声明本服务需要挂载的共享 gRPC 协议入口（默认不挂载）。
    fn declare(&self, _decl: &mut ServiceDecl) {}

    /// 初始化本服务并按需安装组件（RPC 处理链、Gateway、Reminder、事件订阅、后台任务等）。
    ///
    /// 接收 `Arc<Self>` 以便直接调用 `#[tok::public_service]` / `#[tok::logic_service]` 生成的路由方法，
    /// 或将自身克隆进后台任务与回调中，无需额外拆分 `Handlers` 包装结构体。
    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>>;

    /// 可选：停服信号到达且受监督组件停止后执行的优雅清理。
    fn on_stop<'a>(self: Arc<Self>, _ctx: &'a StopContext) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}
