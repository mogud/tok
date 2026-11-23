//! 请求与显式追踪载体的优先级在三种发布入口一致。
use opentelemetry::trace::TracerProvider as _;
use std::{sync::Arc, time::Duration};
use tok_events::{
    DeliveryPolicy, Envelope, Event, EventId, Handler, Message, Outcome, Publication, Publisher,
    Subscriber, Task, TopicFilter, TraceContext,
};
use tok_execution::{Context, Request, Response};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use tracing_subscriber::prelude::*;

struct EventValue;
impl Event for EventValue {
    const NAME: &'static str = "test.trace.priority";
}
struct Codec;
impl tok_core::codec::Encode<EventValue> for Codec {
    type Error = std::convert::Infallible;
    fn encode(&self, _: &EventValue) -> Result<Vec<u8>, Self::Error> {
        Ok(vec![])
    }
}
struct Capture(tokio::sync::mpsc::UnboundedSender<TraceContext>);
impl Handler for Capture {
    fn event_types(&self) -> Vec<&str> {
        vec![EventValue::NAME]
    }
    fn handle(&self, request: Request<Arc<Message>>) -> Task<'_> {
        let trace = request.input.trace_context.clone();
        Box::pin(async move {
            self.0.send(trace).unwrap();
            Ok(Response::new(Outcome::Handled))
        })
    }
}
#[tokio::test]
#[ignore = "需要真实 NATS"]
async fn explicit_trace_precedes_request_span_and_empty_trace_uses_request_span() {
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    let dispatch = tracing::Dispatch::new(subscriber);
    let span = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("request"));
    let context = Context::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "publisher".into(),
        },
        "publish",
        Duration::from_secs(3),
        CancellationToken::new(),
    )
    .unwrap()
    .with_span(span);
    let bus = tok_nats::Bus::connect(tok_nats::Config {
        url: std::env::var("TOK_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into()),
        namespace: format!("trace-{}", EventId::generate()),
        ..Default::default()
    })
    .await
    .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let subscriber = Subscriber::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "consumer".into(),
        },
        Arc::new(Capture(tx)),
        TopicFilter::All,
        None,
    )
    .unwrap();
    let stop = CancellationToken::new();
    let consumer = tokio::spawn(bus.subscribe(subscriber).await.unwrap().run(stop.clone()));
    let explicit = TraceContext {
        traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into()),
        tracestate: None,
    };
    for include_explicit in [false, true] {
        let mut envelope = Envelope::new(EventId::generate(), EventValue).unwrap();
        if include_explicit {
            envelope.trace_context = explicit.clone();
        }
        let message = tracing::dispatcher::with_default(&dispatch, || {
            let ambient = tracing::info_span!("ambient");
            let _guard = ambient.enter();
            assert!(TraceContext::capture().traceparent.is_some());
            Message::from_codec(&envelope, &Codec).unwrap()
        });
        assert_eq!(message.trace_context, envelope.trace_context);
        bus.publisher()
            .oneshot(Request::new(context.clone(), message.clone()))
            .await
            .unwrap();
        Publisher::publish(
            &bus,
            Request::new(
                context.clone(),
                Publication {
                    message,
                    delivery: DeliveryPolicy::Immediate,
                },
            ),
        )
        .await
        .unwrap();
        bus.publish_request_with(Request::new(context.clone(), envelope), |event| {
            Message::from_codec(event, &Codec).map_err(|error| match error {
                tok_events::EncodeError::Event(error) => error,
                tok_events::EncodeError::Body(never) => match never {},
            })
        })
        .await
        .unwrap();
        for _ in 0..3 {
            let trace = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            if include_explicit {
                assert_eq!(trace, explicit);
            } else {
                assert!(trace.traceparent.is_some());
                assert_ne!(trace, explicit);
            }
        }
    }
    stop.cancel();
    consumer.await.unwrap().unwrap();
    bus.close().await.unwrap();
}
