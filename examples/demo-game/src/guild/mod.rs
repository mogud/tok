//! 公会公共服务示例：单一 `Service` 结构体同时承载业务状态、`#[tok::public_service]` 自动路由与 `tok::Service` 生命周期。

use crate::protocol::v1::{GetGuildRequest, GetGuildResponse};
use std::sync::Arc;
use tok::{
    PublicCtx, ServiceContext, ServiceDecl, core::BoxFuture, grpc::tonic::Status,
    lifecycle::task::BoxError,
};

/// 公会业务处理错误，自动映射为 gRPC 状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// 请求正文与可信业务目标不一致。
    TargetMismatch,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TargetMismatch => f.write_str("公会请求与目标业务 ID 不匹配"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for Status {
    fn from(error: Error) -> Self {
        Status::invalid_argument(error.to_string())
    }
}

/// 统一实现 `tok::Service` 的公会公共服务单元。
pub struct Service {
    locks: Arc<dyn tok::core::lock::Backend>,
}

impl Service {
    /// 使用指定请求锁后端创建公会服务。
    pub fn new(locks: Arc<dyn tok::core::lock::Backend>) -> Self {
        Self { locks }
    }
}

#[tok::public_service]
impl Service {
    #[tok::route]
    fn get_guild(&self, ctx: PublicCtx, req: GetGuildRequest) -> Result<GetGuildResponse, Status> {
        let guild_id: u64 = ctx
            .require_bid()?
            .parse()
            .map_err(|_| Status::invalid_argument("公会调用需要有效目标 ID"))?;
        if guild_id != req.guild_id {
            return Err(Error::TargetMismatch.into());
        }
        Ok(GetGuildResponse {
            guild_id: req.guild_id,
        })
    }
}

/// 返回由 `#[tok::public_service]` 自动生成的公会路由表，可供本地直接分发或 RPC 入口共用。
pub fn router() -> Result<tok::PublicRouter, BoxError> {
    let locks: Arc<dyn tok::core::lock::Backend> = Arc::new(tok::infra::locks::Memory::new(64)?);
    Ok(Arc::new(Service::new(locks)).public_router()?)
}

impl tok::Service for Service {
    fn declare(&self, decl: &mut ServiceDecl) {
        decl.public_rpc();
    }

    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let locks = Arc::clone(&self.locks);
            let router = self.public_router()?;
            let handler = router.into_locked_service(locks, &ctx.identity().service_name)?;
            ctx.install_public_rpc(handler)?;
            Ok(())
        })
    }
}
