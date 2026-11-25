//! 由游戏注入的凭证校验，不从业务正文取得主体身份。

use crate::Result;
use std::{future::Future, pin::Pin};
use tok_execution::{Request, Response};
use tower::{ServiceExt, util::BoxCloneSyncService};

/// 认证扩展点产生的可信主体身份。
#[derive(Debug, Clone)]
pub struct AuthenticatedIdentity {
    /// 游戏确认并规范化的非空主体业务 ID，别名必须映射到同一 ID。
    pub subject_id: String,
}

/// 凭证校验 future，受网关的认证期限控制。
pub type AuthenticationTask<'a> =
    Pin<Box<dyn Future<Output = Result<AuthenticatedIdentity>> + Send + 'a>>;

/// 可组合的认证处理链；凭证仅在当前调用内传递，调用方不得记录正文。
#[derive(Clone)]
pub struct Service {
    inner:
        BoxCloneSyncService<Request<String>, Response<AuthenticatedIdentity>, crate::GatewayError>,
}
impl Service {
    /// 安装使用共同执行上下文的 Tower 认证链。
    pub fn new<S>(service: S) -> Self
    where
        S: tower::Service<
                Request<String>,
                Response = Response<AuthenticatedIdentity>,
                Error = crate::GatewayError,
            > + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        Self {
            inner: BoxCloneSyncService::new(service),
        }
    }
    pub(super) async fn authenticate(
        &self,
        request: Request<String>,
    ) -> Result<Response<AuthenticatedIdentity>> {
        use tower::Layer as _;
        tok_execution::Layer
            .layer(self.inner.clone())
            .oneshot(request)
            .await
            .map_err(|error| match error {
                tok_execution::Error::Inner(error) => error,
                tok_execution::Error::Stopped(tok_execution::StopReason::Cancelled) => {
                    crate::ErrorCode::SessionClosed.into()
                }
                tok_execution::Error::Stopped(tok_execution::StopReason::DeadlineExceeded) => {
                    crate::ErrorCode::Timeout.into()
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    #[derive(Clone)]
    struct NeverReady;
    impl tower::Service<Request<String>> for NeverReady {
        type Response = Response<AuthenticatedIdentity>;
        type Error = crate::GatewayError;
        type Future = std::future::Ready<Result<Self::Response>>;
        fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<Result<()>> {
            std::task::Poll::Pending
        }
        fn call(&mut self, _: Request<String>) -> Self::Future {
            std::future::ready(Err(crate::ErrorCode::Internal.into()))
        }
    }

    #[tokio::test]
    async fn readiness_and_execution_respect_cancellation_and_deadline() {
        let not_ready = Service::new(NeverReady);
        let context = tok_execution::Context::new(
            tok_core::Identity {
                node_id: "node".into(),
                service_name: "gateway".into(),
            },
            "gateway/authenticate",
            Duration::from_millis(5),
            CancellationToken::new(),
        )
        .unwrap();
        assert!(
            matches!(not_ready.authenticate(Request::new(context, "secret".into())).await, Err(error) if error.code == crate::ErrorCode::Timeout)
        );
        let service = Service::new(tower::service_fn(|_: Request<String>| async {
            std::future::pending::<Result<Response<AuthenticatedIdentity>>>().await
        }));
        let context = tok_execution::Context::new(
            tok_core::Identity {
                node_id: "node".into(),
                service_name: "gateway".into(),
            },
            "gateway/authenticate",
            Duration::from_millis(5),
            CancellationToken::new(),
        )
        .unwrap();
        assert!(
            matches!(service.authenticate(Request::new(context, "secret".into())).await, Err(error) if error.code == crate::ErrorCode::Timeout)
        );
        let cancellation = CancellationToken::new();
        let context = tok_execution::Context::new(
            tok_core::Identity {
                node_id: "node".into(),
                service_name: "gateway".into(),
            },
            "gateway/authenticate",
            Duration::from_secs(1),
            cancellation.clone(),
        )
        .unwrap();
        cancellation.cancel();
        assert!(
            matches!(service.authenticate(Request::new(context, "secret".into())).await, Err(error) if error.code == crate::ErrorCode::SessionClosed)
        );
    }
}
