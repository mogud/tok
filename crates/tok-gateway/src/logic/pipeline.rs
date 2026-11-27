//! 主体准入、执行与新下行使用共同 Tower 协议，调度与编解码仍由网关掌握。
use super::{EventInput, Reply, RequestInput, TimerInput};
use crate::{GatewayError, Result};
#[cfg(test)]
use std::sync::Arc;
use tok_execution::{Request, Response};
use tok_session::{LogicalMessage, TimerUpdate};
use tower::{Layer, Service, ServiceExt, util::BoxCloneSyncService};
type Chain<I, O> = BoxCloneSyncService<Request<I>, Response<O>, GatewayError>;

/// 进入逻辑会话串行处理链的可信来源。
pub enum Input {
    /// 客户端业务请求。
    Request(RequestInput),
    /// 服务器事件。
    Event(EventInput),
    /// 内部 timer。
    Timer(TimerInput),
}

/// 与逻辑会话处理来源匹配的执行结果。
pub enum Output {
    /// 客户端请求结果。
    Request(Reply),
    /// 事件只产生计时更新。
    Event(Option<TimerUpdate>),
    /// timer 内部结果，不包含客户端回应。
    Timer(TimerReply),
}

/// timer 执行的内部结果；业务错误码只用于记录，不发送给客户端。
pub struct TimerReply {
    /// 需要应用的计时更新。
    pub timers: Option<TimerUpdate>,
    /// 非零业务错误码；`None` 表示执行成功。
    pub error_code: Option<std::num::NonZeroU32>,
}

/// 一个服务组装的主体处理链集合；克隆共享用户 Layer 自身声明的并发状态。
/// 不取代 FIFO、认证、所有权及下行编号，不将事件转换为客户端回应。
#[derive(Clone)]
pub struct Pipeline {
    admission: Chain<LogicalMessage, Request<LogicalMessage>>,
    request: Chain<RequestInput, Reply>,
    event: Chain<EventInput, Option<TimerUpdate>>,
    timer: Chain<TimerInput, TimerReply>,
    downlink: Chain<LogicalMessage, LogicalMessage>,
}
impl Pipeline {
    /// 直接安装统一 Tower 业务处理链；框架继续负责来源隔离和 session 调度。
    pub fn from_service<S>(service: S) -> Self
    where
        S: Service<Request<Input>, Response = Response<Output>, Error = GatewayError>
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let service = Chain::new(service);
        let request = service.clone();
        let event = service.clone();
        Self {
            admission: Chain::new(tower::service_fn(
                |request: Request<LogicalMessage>| async move { Ok(Response::new(request)) },
            )),
            downlink: Chain::new(tower::service_fn(
                |request: Request<LogicalMessage>| async move { Ok(Response::new(request.input)) },
            )),
            request: Chain::new(tower::service_fn(move |input: Request<RequestInput>| {
                let service = request.clone();
                async move {
                    let response = service.oneshot(input.map(Input::Request)).await?;
                    response.try_map(|output| match output {
                        Output::Request(reply) => Ok(reply),
                        _ => Err(crate::ErrorCode::Internal.into()),
                    })
                }
            })),
            event: Chain::new(tower::service_fn(move |input: Request<EventInput>| {
                let service = event.clone();
                async move {
                    let response = service.oneshot(input.map(Input::Event)).await?;
                    response.try_map(|output| match output {
                        Output::Event(timers) => Ok(timers),
                        _ => Err(crate::ErrorCode::Internal.into()),
                    })
                }
            })),
            timer: Chain::new(tower::service_fn(move |input: Request<TimerInput>| {
                let service = service.clone();
                async move {
                    let response = service.oneshot(input.map(Input::Timer)).await?;
                    response.try_map(|output| match output {
                        Output::Timer(reply) => Ok(reply),
                        _ => Err(crate::ErrorCode::Internal.into()),
                    })
                }
            })),
        }
    }
    /// 安装可信连接业务准入 Layer，完成后仍须校验连接代次和队列。
    pub fn with_admission_layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Chain<LogicalMessage, Request<LogicalMessage>>>,
        L::Service: Service<
                Request<LogicalMessage>,
                Response = Response<Request<LogicalMessage>>,
                Error = GatewayError,
            > + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as Service<Request<LogicalMessage>>>::Future: Send + 'static,
    {
        self.admission = Chain::new(layer.layer(self.admission));
        self
    }
    /// 安装 session FIFO 内的请求执行 Layer，不能绕过所有权校验。
    pub fn with_request_layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Chain<RequestInput, Reply>>,
        L::Service: Service<Request<RequestInput>, Response = Response<Reply>, Error = GatewayError>
            + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as Service<Request<RequestInput>>>::Future: Send + 'static,
    {
        self.request = Chain::new(layer.layer(self.request));
        self
    }
    /// 安装内部事件执行 Layer，结果不含客户端回应。
    pub fn with_event_layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Chain<EventInput, Option<TimerUpdate>>>,
        L::Service: Service<
                Request<EventInput>,
                Response = Response<Option<TimerUpdate>>,
                Error = GatewayError,
            > + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as Service<Request<EventInput>>>::Future: Send + 'static,
    {
        self.event = Chain::new(layer.layer(self.event));
        self
    }
    /// 安装内部 timer 执行 Layer，保留计时来源与时刻。
    pub fn with_timer_layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Chain<TimerInput, TimerReply>>,
        L::Service: Service<Request<TimerInput>, Response = Response<TimerReply>, Error = GatewayError>
            + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as Service<Request<TimerInput>>>::Future: Send + 'static,
    {
        self.timer = Chain::new(layer.layer(self.timer));
        self
    }
    /// 安装新下行 Layer，在编号、编码和缓存前执行，补发不重复执行。
    pub fn with_downlink_layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Chain<LogicalMessage, LogicalMessage>>,
        L::Service: Service<
                Request<LogicalMessage>,
                Response = Response<LogicalMessage>,
                Error = GatewayError,
            > + Clone
            + Send
            + Sync
            + 'static,
        <L::Service as Service<Request<LogicalMessage>>>::Future: Send + 'static,
    {
        self.downlink = Chain::new(layer.layer(self.downlink));
        self
    }
    pub(super) async fn admit(
        &self,
        request: Request<LogicalMessage>,
    ) -> Result<Response<Request<LogicalMessage>>> {
        self.admission.clone().oneshot(request).await
    }
    pub(in crate::logic) async fn downlink(
        &self,
        request: Request<LogicalMessage>,
    ) -> Result<Response<LogicalMessage>> {
        self.downlink.clone().oneshot(request).await
    }
    pub(in crate::logic) async fn execute_request(
        &self,
        request: Request<RequestInput>,
    ) -> Result<Response<Reply>> {
        self.request.clone().oneshot(request).await
    }
    pub(in crate::logic) async fn execute_event(
        &self,
        request: Request<EventInput>,
    ) -> Result<Response<Option<TimerUpdate>>> {
        self.event.clone().oneshot(request).await
    }
    pub(in crate::logic) async fn execute_timer(
        &self,
        request: Request<TimerInput>,
    ) -> Result<Response<TimerReply>> {
        self.timer.clone().oneshot(request).await
    }
}

#[cfg(test)]
pub(crate) fn test_pipeline() -> Arc<Pipeline> {
    struct Reject;
    impl crate::logic::test_executor::Executor for Reject {
        fn execute_request(
            &self,
            _: Request<RequestInput>,
        ) -> crate::logic::test_executor::Task<'_> {
            Box::pin(async { Err(crate::ErrorCode::UnknownMessage.into()) })
        }
    }
    Arc::new(crate::logic::test_executor::pipeline(Arc::new(Reject)))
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
    impl tower::Service<Request<Input>> for NeverReady {
        type Response = Response<Output>;
        type Error = GatewayError;
        type Future = std::future::Ready<Result<Self::Response>>;
        fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<Result<()>> {
            std::task::Poll::Pending
        }
        fn call(&mut self, _: Request<Input>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(crate::ErrorCode::Internal.into()))
        }
    }

    #[tokio::test]
    async fn unified_service_readiness_obeys_original_deadline() {
        let calls = Arc::new(AtomicUsize::new(0));
        let pipeline = Pipeline::from_service(NeverReady(Arc::clone(&calls)));
        let context = tok_execution::Context::new(
            tok_core::Identity {
                node_id: "node".into(),
                service_name: "gateway".into(),
            },
            "test",
            Duration::from_millis(5),
            tokio_util::sync::CancellationToken::new(),
        )
        .unwrap();
        let message = LogicalMessage {
            kind: tok_session::MessageKind::Request,
            message_id: 1,
            request_id: 1,
            server_seq: None,
            error_code: 0,
            body: vec![],
        };
        let service = tok_execution::Layer.layer(tower::service_fn(|request| {
            pipeline.execute_request(request)
        }));
        let result = service
            .oneshot(Request::new(
                context,
                RequestInput {
                    identity: identity(),
                    message,
                },
            ))
            .await;
        assert!(matches!(
            result,
            Err(tok_execution::Error::Stopped(
                tok_execution::StopReason::DeadlineExceeded
            ))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    fn request<T>(input: T) -> Request<T> {
        Request::new(
            tok_execution::Context::new(
                tok_core::Identity {
                    node_id: "node".into(),
                    service_name: "gateway".into(),
                },
                "test",
                Duration::from_secs(1),
                tokio_util::sync::CancellationToken::new(),
            )
            .unwrap(),
            input,
        )
    }
    fn identity() -> tok_session::SessionIdentity {
        tok_session::SessionIdentity {
            subject_id: "subject".into(),
            session_id: "session".into(),
            epoch: 1,
        }
    }

    #[tokio::test]
    async fn tower_service_handles_all_sources_and_checks_response_kind() {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let service = tower::service_fn(move |request: Request<Input>| {
            let observed = Arc::clone(&observed);
            async move {
                observed.fetch_add(1, Ordering::SeqCst);
                let output = match request.input {
                    Input::Request(_) => Output::Request(Reply {
                        response: None,
                        timers: None,
                    }),
                    Input::Event(_) => Output::Event(None),
                    Input::Timer(_) => Output::Timer(TimerReply {
                        timers: None,
                        error_code: None,
                    }),
                };
                Ok::<_, GatewayError>(Response::new(output))
            }
        });
        let pipeline = Pipeline::from_service(service);
        let message = LogicalMessage {
            kind: tok_session::MessageKind::Request,
            message_id: 1,
            request_id: 1,
            server_seq: None,
            error_code: 0,
            body: vec![],
        };
        assert!(
            pipeline
                .execute_request(request(RequestInput {
                    identity: identity(),
                    message
                }))
                .await
                .is_ok()
        );
        let event = tok_events::Message {
            topic: tok_events::Topic::default(),
            event_id: tok_events::EventId::new("id").unwrap(),
            event_type: "event".into(),
            body: vec![],
            trace_context: Default::default(),
        };
        assert!(
            pipeline
                .execute_event(request(EventInput {
                    identity: identity(),
                    request_id: 1,
                    event: Arc::new(event)
                }))
                .await
                .is_ok()
        );
        let spec = tok_session::TimerSpec {
            timer_id: "timer".into(),
            message_id: 1,
            body: vec![],
            due_at_ms: 1,
            interval_ms: None,
        };
        let trigger = tok_session::TimerTrigger {
            timer_id: "timer".into(),
            scheduled_at_ms: 1,
            fired_at_ms: 1,
        };
        let result = pipeline
            .execute_timer(request(TimerInput {
                identity: identity(),
                request_id: 1,
                spec,
                trigger,
            }))
            .await
            .unwrap();
        assert!(result.output.error_code.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let invalid = Pipeline::from_service(tower::service_fn(|_: Request<Input>| async {
            Ok::<_, GatewayError>(Response::new(Output::Event(None)))
        }));
        let message = LogicalMessage {
            kind: tok_session::MessageKind::Request,
            message_id: 1,
            request_id: 1,
            server_seq: None,
            error_code: 0,
            body: vec![],
        };
        assert!(
            matches!(invalid.execute_request(request(RequestInput { identity: identity(), message })).await, Err(error) if error.code == crate::ErrorCode::Internal)
        );
    }
}
