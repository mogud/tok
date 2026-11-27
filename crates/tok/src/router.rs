//! Axum 风格的类型自动路由：从业务函数签名自动推导请求/响应消息 ID 与 protobuf 编解码，
//! 产出标准 Tower `Service`，可自由叠加请求锁与任意中间件 `Layer`。

use std::{future::Future, sync::Arc};
use tok_core::Extensions;
use tok_execution::{Context, Request, Response};
use tok_grpc::tonic::Status;
use tok_message::{
    Registry, Reply,
    rpc::{CallContext as PublicCallContext, RegistryHandler, lock},
};
use tok_protobuf::{message::RegistryExt as _, session::RegistryExt as _};
use tok_session::{
    SessionIdentity, TimerUpdate,
    logic::rpc::{CallContext as LogicCallContext, HandlerRegistry, HandlerReply, RegistryService},
};
use tower::Layer as _;

/// 声明一条 RPC 请求消息与其响应类型、消息 ID 的静态映射，供 [`PublicRouter`] 与 [`LogicRouter`] 自动路由。
pub trait RpcRequest: prost::Message + Default + Send + 'static {
    /// 请求消息编号。
    const REQUEST_ID: u32;
    /// 对应的响应消息类型。
    type Response: prost::Message + Send + 'static;
    /// 响应消息编号。
    const RESPONSE_ID: u32;
}

/// 普通公共业务 RPC 的简洁调用上下文。
pub struct PublicCtx {
    execution: Context,
    extensions: Extensions,
    call: PublicCallContext,
}

impl PublicCtx {
    /// 当前执行上下文（服务身份、操作名、预算、取消与追踪）。
    pub fn execution(&self) -> &Context {
        &self.execution
    }

    /// 本地请求扩展（包含框架与中间件注入的能力）。
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// 底层 RPC 调用元数据。
    pub fn call(&self) -> &PublicCallContext {
        &self.call
    }

    /// 可选业务实体目标 ID（例如公会 ID、排行榜 ID）。
    pub fn bid(&self) -> Option<&str> {
        self.call.bid.as_deref()
    }

    /// 要求必须存在非空 `bid`，否则返回 `Status::invalid_argument`。
    pub fn require_bid(&self) -> Result<&str, Status> {
        self.bid()
            .filter(|bid| !bid.trim().is_empty())
            .ok_or_else(|| Status::invalid_argument("调用缺少有效业务目标 bid"))
    }
}

/// 普通公共业务 RPC 自动路由器，底层构建在 `tok_message::Registry` 之上。
#[expect(
    clippy::module_name_repetitions,
    reason = "与 LogicRouter 成对导出，保留 Router 后缀明确路由角色。"
)]
pub struct PublicRouter {
    registry: Registry<PublicCallContext, (), Status>,
}

impl Default for PublicRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl PublicRouter {
    /// 创建空的公共业务路由器。
    pub fn new() -> Self {
        Self {
            registry: Registry::new(),
        }
    }

    /// 注册一条自动路由 handler；消息 ID 与响应类型由 `Req: RpcRequest` 自动推导。
    pub fn route<Req, E, F, Fut>(mut self, handler: F) -> Result<Self, tok_message::Error>
    where
        Req: RpcRequest,
        E: Into<Status>,
        F: Fn(PublicCtx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Req::Response, E>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.registry.register(
            Req::REQUEST_ID,
            Req::RESPONSE_ID,
            move |request: Request<(PublicCallContext, Req)>| {
                let handler = Arc::clone(&handler);
                async move {
                    let (execution, (call, body), extensions) = request.into_parts();
                    let ctx = PublicCtx {
                        execution,
                        extensions,
                        call,
                    };
                    let message = handler(ctx, body).await.map_err(Into::into)?;
                    Ok(Response::new(Reply {
                        message,
                        output: (),
                    }))
                }
            },
        )?;
        Ok(self)
    }

    /// 转换为标准的普通业务 RPC Tower `Service`。
    pub fn into_service(self) -> RegistryHandler<PublicCallContext, Status> {
        RegistryHandler::new(
            Arc::new(self.registry),
            |ctx| Ok(ctx.clone()),
            |status| status,
        )
    }

    /// 包装请求级分布式互斥锁（按 `bid` 加锁）并转换为标准 Tower `Service`。
    pub fn into_locked_service(
        self,
        backend: Arc<dyn tok_core::lock::Backend>,
        namespace: &str,
    ) -> Result<lock::Service<RegistryHandler<PublicCallContext, Status>>, tok_message::rpc::Error>
    {
        let layer = lock::Layer::new(backend, namespace, tok_execution::lock::Config::default())?;
        Ok(layer.layer(self.into_service()))
    }
}

/// 玩家逻辑会话 RPC 的简洁调用上下文。
pub struct LogicCtx {
    execution: Context,
    extensions: Extensions,
    call: LogicCallContext,
}

impl LogicCtx {
    /// 当前执行上下文（服务身份、操作名、预算、取消与追踪）。
    pub fn execution(&self) -> &Context {
        &self.execution
    }

    /// 本地请求扩展（包含框架与中间件注入的能力）。
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// 底层玩家逻辑 RPC 调用元数据。
    pub fn call(&self) -> &LogicCallContext {
        &self.call
    }

    /// 可选玩家会话身份。
    pub fn session(&self) -> Option<&SessionIdentity> {
        self.call.session.as_ref()
    }

    /// 要求必须存在已认证玩家主体 ID，否则返回 `Status::failed_precondition`。
    pub fn subject_id(&self) -> Result<&str, Status> {
        self.session()
            .map(|session| session.subject_id.as_str())
            .ok_or_else(|| Status::failed_precondition("缺少玩家会话身份"))
    }
}

/// 玩家逻辑会话 RPC 自动路由器，底层构建在 `tok_session::logic::rpc::HandlerRegistry` 之上。
#[expect(
    clippy::module_name_repetitions,
    reason = "与 PublicRouter 成对导出，保留 Router 后缀明确路由角色。"
)]
pub struct LogicRouter {
    registry: HandlerRegistry,
}

impl Default for LogicRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl LogicRouter {
    /// 创建空的玩家逻辑路由器。
    pub fn new() -> Self {
        Self {
            registry: HandlerRegistry::new(),
        }
    }

    /// 注册一条普通玩家请求自动路由 handler（不修改 timer）。
    pub fn route<Req, E, F, Fut>(
        mut self,
        handler: F,
    ) -> Result<Self, tok_session::logic::rpc::Error>
    where
        Req: RpcRequest,
        E: Into<Status>,
        F: Fn(LogicCtx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Req::Response, E>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.registry.register_with_timers(
            Req::REQUEST_ID,
            Req::RESPONSE_ID,
            move |request: Request<(LogicCallContext, Req)>| {
                let handler = Arc::clone(&handler);
                async move {
                    let (execution, (call, body), extensions) = request.into_parts();
                    let ctx = LogicCtx {
                        execution,
                        extensions,
                        call,
                    };
                    let message = handler(ctx, body).await.map_err(Into::into)?;
                    Ok(Response::new(HandlerReply {
                        message,
                        timers: None,
                    }))
                }
            },
        )?;
        Ok(self)
    }

    /// 注册一条可返回 [`TimerUpdate`] 的玩家请求自动路由 handler。
    pub fn route_with_timers<Req, E, F, Fut>(
        mut self,
        handler: F,
    ) -> Result<Self, tok_session::logic::rpc::Error>
    where
        Req: RpcRequest,
        E: Into<Status>,
        F: Fn(LogicCtx, Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(Req::Response, Option<TimerUpdate>), E>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.registry.register_with_timers(
            Req::REQUEST_ID,
            Req::RESPONSE_ID,
            move |request: Request<(LogicCallContext, Req)>| {
                let handler = Arc::clone(&handler);
                async move {
                    let (execution, (call, body), extensions) = request.into_parts();
                    let ctx = LogicCtx {
                        execution,
                        extensions,
                        call,
                    };
                    let (message, timers) = handler(ctx, body).await.map_err(Into::into)?;
                    Ok(Response::new(HandlerReply { message, timers }))
                }
            },
        )?;
        Ok(self)
    }

    /// 访问底层 `HandlerRegistry`（用于注册自定义 timer 或玩家事件处理器）。
    pub fn registry_mut(&mut self) -> &mut HandlerRegistry {
        &mut self.registry
    }

    /// 消费路由器并返回底层 `HandlerRegistry`。
    pub fn into_registry(self) -> HandlerRegistry {
        self.registry
    }

    /// 转换为标准的玩家逻辑 RPC Tower `Service`。
    pub fn into_service(
        self,
    ) -> RegistryService<
        tok_message::codec::Table<u32, LogicCallContext, Option<TimerUpdate>, Status>,
    > {
        self.registry.into_service()
    }
}
