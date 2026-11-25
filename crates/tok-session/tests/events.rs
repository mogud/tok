//! 独立事件 RPC：来源隔离、身份校验、稳定 ID 与 timer 更新。
#[path = "../../../tests/support_codec/codec.rs"]
mod test_codec;
#[path = "../../../tests/support_codec/events.rs"]
mod test_events;
#[path = "../../../tests/support_codec/session.rs"]
mod test_session;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use test_session::EventRegistryExt as _;
use tok_core::ServiceDescriptor;
use tok_events::{Event, EventId};
use tok_grpc::{Client, Listener};
use tok_session::logic::rpc::CallContext;
use tok_session::logic::rpc::{
    HandlerRegistry, Service as RpcService, protocol::internal::v1::Payload,
};
use tok_session::{SessionIdentity, TimerUpdate};
use tokio_util::sync::CancellationToken;
#[derive(Clone, PartialEq, prost::Message)]
struct Update {
    #[prost(int64, tag = "1")]
    value: i64,
}
impl Event for Update {
    const NAME: &'static str = "test.update.v1";
    fn topic(&self) -> Result<tok_events::Topic, tok_events::Error> {
        tok_events::Topic::named("realm:42")
    }
}
struct RejectDecoder;
impl tok_core::codec::Decode<Update> for RejectDecoder {
    type Error = std::io::Error;
    fn decode(&self, _: &[u8]) -> Result<Update, Self::Error> {
        Err(std::io::Error::other("unexpected replacement"))
    }
}
#[tokio::test]
async fn event_handlers_are_inaccessible_to_requests_and_timers_and_require_session_identity() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let mut registry = HandlerRegistry::new();
    registry
        .register_event::<Update, _>(move |request| {
            // RPC 关联信息与事件元信息可同时存在，不再互斥选择来源。
            assert_eq!(
                request.extensions().get::<CallContext>(),
                Some(&*request.input.state)
            );
            assert_eq!(
                request.extensions().get::<EventId>(),
                Some(&request.input.event.event_id)
            );
            assert_eq!(
                request.extensions().get::<tok_events::Topic>(),
                Some(&request.input.event.topic)
            );
            let original = request
                .extensions()
                .get::<Arc<tok_events::Message>>()
                .unwrap();
            assert_eq!(original.event_id, request.input.event.event_id);
            assert_eq!(original.trace_context, request.input.event.trace_context);
            assert_eq!(
                original.trace_context.traceparent.as_deref(),
                Some("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
            );
            assert_eq!(
                original.trace_context.tracestate.as_deref(),
                Some("vendor=value")
            );
            let context = request.input.state;
            let id = &request.input.event.event_id;
            assert_eq!(request.input.event.topic.as_str(), Some("realm:42"));
            let event = &request.input.event.payload;
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                assert_eq!(context.session.as_ref().unwrap().subject_id, "42");
                assert_eq!(id.as_str(), "operation-1");
                assert_eq!(event.value, 7);
                assert!(context.timer.is_none());
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(tok_execution::Response::new(Some(TimerUpdate::ReplaceAll(
                    vec![],
                ))))
            })
        })
        .unwrap();
    assert!(
        registry
            .register_event_with_codec::<Update, _, _>(RejectDecoder, |_| Box::pin(async {
                Ok(tok_execution::Response::new(None))
            }))
            .is_err()
    );
    registry
        .register_event_handler::<Update, _>(|_| {
            Box::pin(async { Ok(tok_execution::Response::new(None)) })
        })
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Listener::new()
        .add_service(
            "player",
            RpcService::new(
                "node",
                "player",
                tok_session::logic::rpc::RegistryService::new(Arc::new(registry)),
            )
            .unwrap()
            .into_logic(),
        )
        .unwrap();
    endpoint.readiness().set("player", true);
    let stop = CancellationToken::new();
    let server = tokio::spawn(endpoint.serve(listener, stop.clone()).unwrap());
    let clients = Arc::new(Client::new(Duration::from_secs(2), 2).unwrap());
    let player_client = tok_session::logic::rpc::Client::new(Arc::clone(&clients));
    let target = ServiceDescriptor {
        node_id: "node".into(),
        service_name: "player".into(),
        protocol: "grpc".into(),
        address,
    };
    let context = CallContext {
        node_id: "node".into(),
        service_name: "player".into(),
        bid: Some("42".into()),
        request_id: 1,
        session: Some(SessionIdentity {
            subject_id: "42".into(),
            session_id: "s".into(),
            epoch: 1,
        }),
        timer: None,
    };
    use prost::Message;
    let event = tok_events::Message {
        topic: tok_events::Topic::named("realm:42").unwrap(),
        event_id: EventId::new("operation-1").unwrap(),
        event_type: Update::NAME.into(),
        body: Update { value: 7 }.encode_to_vec(),
        trace_context: tok_events::TraceContext {
            traceparent: Some("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into()),
            tracestate: Some("vendor=value".into()),
        },
    };
    assert_eq!(
        player_client
            .call(
                &target,
                root(
                    (
                        context.clone(),
                        Payload {
                            message_id: 1,
                            body: event.body.clone()
                        }
                    ),
                    tracing::Span::current()
                )
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    let mut timer = context.clone();
    timer.timer = Some(tok_session::TimerTrigger {
        timer_id: "t".into(),
        scheduled_at_ms: 1,
        fired_at_ms: 1,
    });
    assert_eq!(
        player_client
            .call(
                &target,
                root(
                    (
                        timer,
                        Payload {
                            message_id: 1,
                            body: event.body.clone()
                        }
                    ),
                    tracing::Span::current()
                )
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    let mut missing = context.clone();
    missing.session = None;
    assert_eq!(
        player_client
            .handle_event(
                &target,
                root(
                    (missing, std::sync::Arc::new((event).clone())),
                    tracing::Span::current()
                )
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let mut invalid = event.clone();
    invalid.body = vec![255];
    assert_eq!(
        player_client
            .handle_event(
                &target,
                root(
                    (context.clone(), std::sync::Arc::new((invalid).clone())),
                    tracing::Span::current()
                )
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let mut unknown = event.clone();
    unknown.event_type = "test.unknown".into();
    assert_eq!(
        player_client
            .handle_event(
                &target,
                root(
                    (context.clone(), std::sync::Arc::new((unknown).clone())),
                    tracing::Span::current()
                )
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let response = player_client
        .handle_event(
            &target,
            root(
                (context, std::sync::Arc::new((event).clone())),
                tracing::Span::current(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(response.output.request_id, 1);
    assert!(
        matches!(tok_session::logic::rpc::timer::decode_update(response.output.timers.unwrap()).unwrap(),TimerUpdate::ReplaceAll(timers) if timers.is_empty())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn invalid_timer_result_stops_later_handlers_for_all_registration_paths() {
    use tower::ServiceExt;
    for direct_registration in [false, true] {
        let mut registry = HandlerRegistry::new();
        assert!(registry.events_mut().set_capacity(0).is_err());
        registry.events_mut().set_capacity(2).unwrap();
        if direct_registration {
            registry
                .events_mut()
                .register_service::<Update, _>(tok_events::handler(|_| {
                    Box::pin(async {
                        Ok(tok_execution::Response::new(Some(TimerUpdate::ReplaceAll(
                            vec![tok_session::TimerSpec {
                                timer_id: "bad".into(),
                                message_id: 0,
                                body: vec![],
                                due_at_ms: 1,
                                interval_ms: None,
                            }],
                        ))))
                    })
                }))
                .unwrap();
            registry
                .events_mut()
                .enable_codec::<Update, _>(test_codec::Codec)
                .unwrap();
        } else {
            registry
                .register_event::<Update, _>(|_| {
                    Box::pin(async {
                        Ok(tok_execution::Response::new(Some(TimerUpdate::ReplaceAll(
                            vec![tok_session::TimerSpec {
                                timer_id: "bad".into(),
                                message_id: 0,
                                body: vec![],
                                due_at_ms: 1,
                                interval_ms: None,
                            }],
                        ))))
                    })
                })
                .unwrap();
        }
        let called = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&called);
        registry
            .register_event_handler::<Update, _>(move |_| {
                let observed = Arc::clone(&observed);
                Box::pin(async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Ok(tok_execution::Response::new(None))
                })
            })
            .unwrap();
        registry.events_mut().set_capacity(3).unwrap();
        assert!(registry.events_mut().set_capacity(1).is_err());
        let envelope = tok_events::Envelope::new(EventId::generate(), Update { value: 7 }).unwrap();
        let context = CallContext {
            node_id: "node".into(),
            service_name: "player".into(),
            bid: None,
            request_id: 1,
            session: None,
            timer: None,
        };
        let mut local = context.clone();
        assert!(
            registry
                .events()
                .dispatch(&mut local, root(&envelope, tracing::Span::none()))
                .await
                .is_err()
        );
        let event = Arc::new(test_events::immediate(&envelope).unwrap());
        let result = registry
            .into_service()
            .oneshot(root(
                tok_session::logic::rpc::Input::Event(context, event),
                tracing::Span::none(),
            ))
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
        assert_eq!(called.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn ordered_event_handlers_compose_timer_effects_without_client_payloads() {
    fn spec(id: &str) -> tok_session::TimerSpec {
        tok_session::TimerSpec {
            timer_id: id.into(),
            message_id: 1,
            body: vec![],
            due_at_ms: 1,
            interval_ms: None,
        }
    }
    let cases = vec![
        (
            vec![
                TimerUpdate::Patch {
                    upsert: vec![spec("a")],
                    cancel: vec!["b".into()],
                },
                TimerUpdate::Patch {
                    upsert: vec![spec("b")],
                    cancel: vec!["a".into()],
                },
            ],
            TimerUpdate::Patch {
                upsert: vec![spec("b")],
                cancel: vec!["a".into()],
            },
        ),
        (
            vec![
                TimerUpdate::Patch {
                    upsert: vec![spec("a")],
                    cancel: vec![],
                },
                TimerUpdate::ReplaceAll(vec![spec("c")]),
                TimerUpdate::Patch {
                    upsert: vec![spec("d")],
                    cancel: vec!["c".into()],
                },
            ],
            TimerUpdate::ReplaceAll(vec![spec("d")]),
        ),
    ];
    for (effects, expected) in cases {
        let mut registry = HandlerRegistry::new();
        for (index, effect) in effects.into_iter().enumerate() {
            if index == 0 {
                registry
                    .register_event::<Update, _>(move |_| {
                        let effect = effect.clone();
                        Box::pin(async move { Ok(tok_execution::Response::new(Some(effect))) })
                    })
                    .unwrap();
            } else {
                registry
                    .register_event_handler::<Update, _>(move |_| {
                        let effect = effect.clone();
                        Box::pin(async move { Ok(tok_execution::Response::new(Some(effect))) })
                    })
                    .unwrap();
            }
        }
        let id = EventId::generate();
        let event = Arc::new(
            test_events::immediate(
                &tok_events::Envelope::new(id.clone(), Update { value: 7 }).unwrap(),
            )
            .unwrap(),
        );
        let execution = tok_execution::Context::new(
            tok_core::service::Identity {
                node_id: "node".into(),
                service_name: "player".into(),
            },
            "event",
            Duration::from_secs(1),
            CancellationToken::new(),
        )
        .unwrap();
        let call = CallContext {
            node_id: "node".into(),
            service_name: "player".into(),
            bid: None,
            request_id: 1,
            session: None,
            timer: None,
        };
        use tower::ServiceExt;
        let response = tok_session::logic::rpc::RegistryService::new(Arc::new(registry))
            .oneshot(tok_execution::Request::new(
                execution,
                tok_session::logic::rpc::Input::Event(call, event),
            ))
            .await
            .unwrap();
        let tok_session::logic::rpc::Output::Event(response) = response.output else {
            panic!("事件结果类型错误")
        };
        assert_eq!(
            tok_session::logic::rpc::timer::decode_update(response.timers.unwrap()).unwrap(),
            expected
        );
    }
}

fn root<T>(input: T, span: tracing::Span) -> tok_execution::Request<T> {
    tok_execution::Request::new(
        tok_execution::Context::new(
            tok_core::Identity {
                node_id: "local".into(),
                service_name: "test-caller".into(),
            },
            "test-call",
            std::time::Duration::from_secs(30),
            tokio_util::sync::CancellationToken::new(),
        )
        .unwrap()
        .with_span(span),
        input,
    )
}
