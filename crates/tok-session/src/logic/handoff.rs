#![expect(
    clippy::module_name_repetitions,
    reason = "交接契约与服务保留 Handoff 前缀，跨模块导入时不与普通 RPC 服务混淆。"
)]
//! 逻辑会话跨节点交接的出站与入站 RPC 服务；由组装层绑定到受信内部端点。

use super::session::{HandoffAction, SessionManager};
use crate::logic::rpc::{
    protocol::internal::v1 as proto,
    tonic::{self, Request, Response, Status},
};
use crate::{ErrorCode, Result, SessionError};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;

/// 网关交接操作；状态机决定操作顺序及补偿，不由传输实现重试。
#[derive(Clone, Copy)]
pub enum HandoffOperation {
    /// 冻结并准备源会话。
    Prepare,
    /// 提交所有权转移。
    Commit,
    /// 取消未提交的准备。
    Cancel,
    /// 完成交接并释放源端状态。
    Complete,
}
impl HandoffOperation {
    fn as_label(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Commit => "commit",
            Self::Cancel => "cancel",
            Self::Complete => "complete",
        }
    }
}
/// 单次交接调用及其目标，由接入组件创建。
pub struct HandoffCall {
    /// 源网关服务地址。
    pub target: tok_core::ServiceDescriptor,
    /// 此调用的协议正文。
    pub request: proto::HandoffRequest,
    /// 交接状态机选择的操作。
    pub operation: HandoffOperation,
    /// 编解码消息大小上限。
    pub max_message_bytes: usize,
}
/// 可组合的跨网关交接出站处理链。
#[derive(Clone)]
pub struct HandoffService {
    inner: tower::util::BoxCloneSyncService<
        tok_execution::Request<HandoffCall>,
        tok_execution::Response<proto::HandoffResponse>,
        Status,
    >,
}
impl HandoffService {
    /// 安装自定义交接传输或完整 Tower 链。
    pub fn new<S>(service: S) -> Self
    where
        S: tower::Service<
                tok_execution::Request<HandoffCall>,
                Response = tok_execution::Response<proto::HandoffResponse>,
                Error = Status,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        Self {
            inner: tower::util::BoxCloneSyncService::new(service),
        }
    }
    /// 使用共享 gRPC 客户端创建默认交接传输。
    pub fn grpc(client: Arc<tok_grpc::Client>) -> Self {
        Self::new(tower::service_fn(
            move |request: tok_execution::Request<HandoffCall>| {
                let client = Arc::clone(&client);
                async move {
                    let (context, call, extensions) = request.into_parts();
                    client
                        .execute(
                            &call.target,
                            tok_execution::Request::from_parts(
                                context,
                                tonic::Request::new(call.request),
                                extensions,
                            ),
                            move |channel, request| async move {
                                let mut client =
                                    proto::gateway_rpc_client::GatewayRpcClient::new(channel)
                                        .max_decoding_message_size(call.max_message_bytes)
                                        .max_encoding_message_size(call.max_message_bytes);
                                match call.operation {
                                    HandoffOperation::Prepare => {
                                        client.prepare_handoff(request).await
                                    }
                                    HandoffOperation::Commit => {
                                        client.commit_handoff(request).await
                                    }
                                    HandoffOperation::Cancel => {
                                        client.cancel_handoff(request).await
                                    }
                                    HandoffOperation::Complete => {
                                        client.complete_handoff(request).await
                                    }
                                }
                            },
                        )
                        .await
                }
            },
        ))
    }
    pub(crate) async fn call(
        &self,
        request: tok_execution::Request<HandoffCall>,
    ) -> std::result::Result<tok_execution::Response<proto::HandoffResponse>, Status> {
        use tower::Layer as _;
        let operation = request.input.operation.as_label();
        let result = tok_execution::Layer
            .layer(self.inner.clone())
            .oneshot(request)
            .await
            .map_err(|error| match error {
                tok_execution::Error::Inner(error) => error,
                tok_execution::Error::Stopped(tok_execution::StopReason::Cancelled) => {
                    Status::cancelled("交接调用已取消")
                }
                tok_execution::Error::Stopped(tok_execution::StopReason::DeadlineExceeded) => {
                    Status::deadline_exceeded("交接调用预算已耗尽")
                }
            });
        metrics::counter!(
            "tok_gateway_handoff_total",
            "direction" => "outbound",
            "operation" => operation,
            "result" => if result.is_ok() { "ok" } else { "error" }
        )
        .increment(1);
        result
    }
}

impl tower::Service<tok_execution::Request<HandoffCall>> for HandoffService {
    type Response = tok_execution::Response<proto::HandoffResponse>;
    type Error = Status;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<Self::Response, Status>> + Send>,
    >;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), Status>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: tok_execution::Request<HandoffCall>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move { HandoffService::call(&service, request).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    #[derive(Clone)]
    struct NeverReady(Arc<AtomicUsize>);
    impl tower::Service<tok_execution::Request<HandoffCall>> for NeverReady {
        type Response = tok_execution::Response<proto::HandoffResponse>;
        type Error = Status;
        type Future = std::future::Ready<std::result::Result<Self::Response, Status>>;
        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Status>> {
            std::task::Poll::Pending
        }
        fn call(&mut self, _: tok_execution::Request<HandoffCall>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(Status::internal("unexpected call")))
        }
    }

    #[tokio::test]
    async fn custom_handoff_readiness_is_bounded_by_context() {
        let calls = Arc::new(AtomicUsize::new(0));
        let service = HandoffService::new(NeverReady(Arc::clone(&calls)));
        let context = tok_execution::Context::new(
            tok_core::Identity {
                node_id: "source".into(),
                service_name: "gateway".into(),
            },
            "gateway/handoff",
            Duration::from_millis(5),
            tokio_util::sync::CancellationToken::new(),
        )
        .unwrap();
        let input = HandoffCall {
            target: tok_core::ServiceDescriptor {
                node_id: "target".into(),
                service_name: "gateway-rpc".into(),
                protocol: "grpc".into(),
                address: "127.0.0.1:1".parse().unwrap(),
            },
            request: proto::HandoffRequest::default(),
            operation: HandoffOperation::Prepare,
            max_message_bytes: 1024,
        };
        let error = service
            .call(tok_execution::Request::new(context, input))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

/// 网关内部 RPC 服务，复用按网关服务名登记的会话管理器；当前提供会话交接方法。
type HandoffHandler = tower::util::BoxCloneSyncService<
    tok_execution::Request<HandoffInput>,
    tok_execution::Response<proto::HandoffResponse>,
    Status,
>;

/// 已选定本地管理器的内部交接调用，供受信任的 Tower 中间件使用。
pub struct HandoffInput {
    /// 目标网关的逻辑会话管理器。
    pub manager: SessionManager,
    /// 经协议适配后的交接正文。
    pub request: proto::HandoffRequest,
    /// 来源端要求的操作。
    pub operation: HandoffOperation,
}

/// 逻辑会话内部交接 RPC 服务，复用按服务名登记的会话管理器。
#[derive(Clone)]
pub struct HandoffRpcService {
    logic_managers: Arc<Mutex<BTreeMap<String, SessionManager>>>,
    max_handoff_bytes: usize,
    handler: HandoffHandler,
}
impl HandoffRpcService {
    /// 设置单次快照上限；RPC 额外预留有界信封空间。
    pub fn new(max_handoff_bytes: usize) -> Result<Self> {
        if !(65536..=134217728).contains(&max_handoff_bytes) {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(Self {
            logic_managers: Arc::new(Mutex::new(BTreeMap::new())),
            max_handoff_bytes,
            handler: HandoffHandler::new(tower::service_fn(
                |request: tok_execution::Request<HandoffInput>| async move {
                    let (context, input, extensions) = request.into_parts();
                    let request =
                        tok_execution::Request::from_parts(context, input.request, extensions);
                    match input.operation {
                        HandoffOperation::Prepare => input.manager.prepare_handoff(request).await,
                        HandoffOperation::Commit => {
                            input
                                .manager
                                .finish_handoff(request.input, HandoffAction::Commit)
                                .await
                        }
                        HandoffOperation::Cancel => {
                            input
                                .manager
                                .finish_handoff(request.input, HandoffAction::Cancel)
                                .await
                        }
                        HandoffOperation::Complete => {
                            input
                                .manager
                                .finish_handoff(request.input, HandoffAction::Complete)
                                .await
                        }
                    }
                    .map(tok_execution::Response::new)
                    .map_err(handoff_status)
                },
            )),
        })
    }
    /// 为受信任的入站交接处理安装 Tower 中间件。
    pub fn with_handoff_layer<L>(mut self, layer: L) -> Self
    where
        L: tower::Layer<HandoffHandler>,
        L::Service: tower::Service<
                tok_execution::Request<HandoffInput>,
                Response = tok_execution::Response<proto::HandoffResponse>,
                Error = Status,
            > + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as tower::Service<tok_execution::Request<HandoffInput>>>::Future:
            Send + 'static,
    {
        self.handler = HandoffHandler::new(layer.layer(self.handler));
        self
    }
    /// 在网关启动前登记玩家会话管理器，按网关服务名分发，重复名称拒绝。
    pub fn register_logic(&self, manager: SessionManager) -> Result<()> {
        let mut logic_managers = self
            .logic_managers
            .lock()
            .map_err(|_| ErrorCode::Internal)?;
        let name = manager.service_name().to_owned();
        if logic_managers.contains_key(&name) {
            return Err(ErrorCode::InvalidState.into());
        }
        logic_managers.insert(name, manager);
        Ok(())
    }
    /// 撤销已登记的会话管理器。
    pub fn unregister_logic(&self, manager: &SessionManager) -> Result<()> {
        let mut managers = self
            .logic_managers
            .lock()
            .map_err(|_| ErrorCode::Internal)?;
        if managers
            .get(manager.service_name())
            .is_some_and(|current| current.same_instance(manager))
        {
            managers.remove(manager.service_name());
        }
        Ok(())
    }
    /// 生成可由 Listener 显式绑定的 tonic 服务。
    pub fn into_rpc(self) -> proto::gateway_rpc_server::GatewayRpcServer<Self> {
        let limit = self.max_handoff_bytes + 65536;
        proto::gateway_rpc_server::GatewayRpcServer::new(self)
            .max_decoding_message_size(limit)
            .max_encoding_message_size(limit)
    }
    async fn invoke(
        &self,
        request: Request<proto::HandoffRequest>,
        action: Option<HandoffAction>,
    ) -> std::result::Result<Response<proto::HandoffResponse>, Status> {
        let manager = self.logic_manager(&request.get_ref().source_service_name)?;
        let server = tok_grpc::Server::new(manager.owner().clone())
            .and_then(|server| {
                server.with_execution(
                    std::time::Duration::from_millis(manager.handoff_budget_ms()),
                    manager.cancellation(),
                    manager.extensions(),
                )
            })
            .map_err(|_| Status::internal("会话交接执行配置无效"))?;
        let operation = match action {
            None => "gateway/prepare_handoff",
            Some(HandoffAction::Commit) => "gateway/commit_handoff",
            Some(HandoffAction::Cancel) => "gateway/cancel_handoff",
            Some(HandoffAction::Complete) => "gateway/complete_handoff",
        };
        let metadata = request.metadata().clone();
        let mut input = request.into_inner();
        let request = server.request(&metadata, operation, ())?;
        if action.is_none() {
            input.budget_ms = input
                .budget_ms
                .min(request.context.remaining().as_millis() as u64);
        }
        let operation = match action {
            None => HandoffOperation::Prepare,
            Some(HandoffAction::Commit) => HandoffOperation::Commit,
            Some(HandoffAction::Cancel) => HandoffOperation::Cancel,
            Some(HandoffAction::Complete) => HandoffOperation::Complete,
        };
        let result = server
            .execute(
                request.map(|()| HandoffInput {
                    manager,
                    request: input,
                    operation,
                }),
                self.handler.clone(),
            )
            .await
            .map(|response| Response::new(response.output));
        metrics::counter!(
            "tok_gateway_handoff_total",
            "direction" => "inbound",
            "operation" => operation.as_label(),
            "result" => if result.is_ok() { "ok" } else { "error" }
        )
        .increment(1);
        result
    }
    fn logic_manager(&self, service_name: &str) -> std::result::Result<SessionManager, Status> {
        self.logic_managers
            .lock()
            .map_err(|_| Status::internal("网关 RPC 入口不可用"))?
            .get(service_name)
            .cloned()
            .ok_or_else(|| Status::unavailable("网关未就绪或不存在"))
    }
}
fn handoff_status(error: SessionError) -> Status {
    match error.code {
        ErrorCode::CapacityExceeded => Status::resource_exhausted("交接容量不足"),
        ErrorCode::InvalidRequest => Status::invalid_argument("交接参数无效"),
        ErrorCode::Timeout => Status::deadline_exceeded("交接超时"),
        ErrorCode::Unavailable => Status::unavailable("交接依赖不可用"),
        _ => Status::failed_precondition("原会话无法完成交接"),
    }
}
#[tonic::async_trait]
impl proto::gateway_rpc_server::GatewayRpc for HandoffRpcService {
    async fn prepare_handoff(
        &self,
        request: Request<proto::HandoffRequest>,
    ) -> std::result::Result<Response<proto::HandoffResponse>, Status> {
        self.invoke(request, None).await
    }
    async fn commit_handoff(
        &self,
        request: Request<proto::HandoffRequest>,
    ) -> std::result::Result<Response<proto::HandoffResponse>, Status> {
        self.invoke(request, Some(HandoffAction::Commit)).await
    }
    async fn cancel_handoff(
        &self,
        request: Request<proto::HandoffRequest>,
    ) -> std::result::Result<Response<proto::HandoffResponse>, Status> {
        self.invoke(request, Some(HandoffAction::Cancel)).await
    }
    async fn complete_handoff(
        &self,
        request: Request<proto::HandoffRequest>,
    ) -> std::result::Result<Response<proto::HandoffResponse>, Status> {
        self.invoke(request, Some(HandoffAction::Complete)).await
    }
}
