//! 不依赖 protobuf 的自定义远程事件正文解码。
use std::{sync::Arc, time::Duration};
use tok_events::{Event, EventId, Outcome, Registry};
use tok_execution::{Context, Request, Response};
use tokio_util::sync::CancellationToken;

struct Changed(u8);
impl Event for Changed {
    const NAME: &'static str = "test.custom";
}
struct ByteCodec;
struct FailingEncoder;
impl tok_core::codec::Encode<Changed> for FailingEncoder {
    type Error = std::io::Error;
    fn encode(&self, _: &Changed) -> Result<Vec<u8>, Self::Error> {
        Err(std::io::Error::other("具体编码失败"))
    }
}
#[test]
fn encoding_error_preserves_source_and_does_not_inherit_ambient_trace() {
    use std::error::Error as _;
    let envelope = tok_events::Envelope::new(EventId::generate(), Changed(7)).unwrap();
    let span = tracing::info_span!("ambient");
    let _guard = span.enter();
    let message = tok_events::Message::from_codec(&envelope, &ByteCodec).unwrap();
    assert_eq!(message.trace_context, tok_events::TraceContext::default());
    let error = tok_events::Message::from_codec(&envelope, &FailingEncoder).unwrap_err();
    assert!(
        error
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .is_some()
    );
}
impl tok_core::codec::Encode<Changed> for ByteCodec {
    type Error = std::convert::Infallible;
    fn encode(&self, value: &Changed) -> Result<Vec<u8>, Self::Error> {
        Ok(vec![value.0])
    }
}
impl tok_core::codec::Decode<Changed> for ByteCodec {
    type Error = tok_events::Error;
    fn decode(&self, body: &[u8]) -> Result<Changed, Self::Error> {
        match body {
            [value] => Ok(Changed(*value)),
            _ => Err(tok_events::Error::InvalidInput("正文无效")),
        }
    }
}

#[tokio::test]
async fn custom_decoder_drives_the_same_event_registry() {
    let mut registry = Registry::<()>::new(1).unwrap();
    registry
        .register::<Changed, _>(|request| {
            Box::pin(async move {
                assert_eq!(request.input.event.payload.0, 7);
                Ok(Response::new(Outcome::Handled))
            })
        })
        .unwrap();
    registry.enable_codec::<Changed, _>(ByteCodec).unwrap();
    let envelope = tok_events::Envelope::new(EventId::generate(), Changed(7)).unwrap();
    let message = Arc::new(
        tok_events::Publication::with_codec(&envelope, &ByteCodec)
            .unwrap()
            .message,
    );
    let context = Context::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "service".into(),
        },
        "consume",
        Duration::from_secs(1),
        CancellationToken::new(),
    )
    .unwrap();
    let result = registry
        .receive(&mut (), Request::new(context, message))
        .await
        .unwrap();
    assert_eq!(result.output, vec![Outcome::Handled]);

    let bad = Arc::new(tok_events::Message {
        topic: Default::default(),
        event_id: EventId::generate(),
        event_type: Changed::NAME.into(),
        body: vec![],
        trace_context: Default::default(),
    });
    let context = Context::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "service".into(),
        },
        "consume",
        Duration::from_secs(1),
        CancellationToken::new(),
    )
    .unwrap();
    let error = registry
        .receive(&mut (), Request::new(context, bad))
        .await
        .unwrap_err();
    match error {
        tok_events::DispatchError::Decode(source) => {
            assert!(source.downcast_ref::<tok_events::Error>().is_some())
        }
        _ => panic!("应保留具体解码错误"),
    }
}

struct LargeCodec;
impl tok_core::codec::Decode<Changed> for LargeCodec {
    type Error = std::io::Error;
    fn decode(&self, body: &[u8]) -> Result<Changed, Self::Error> {
        if body.len() == 1_048_577 {
            Ok(Changed(7))
        } else {
            Err(std::io::Error::other("正文大小无效"))
        }
    }
}
#[tokio::test]
async fn remote_registry_does_not_apply_a_transport_size_limit() {
    let mut registry = Registry::<()>::new(1).unwrap();
    registry
        .register::<Changed, _>(|request| {
            Box::pin(async move {
                assert_eq!(request.input.event.payload.0, 7);
                Ok(Response::new(Outcome::Handled))
            })
        })
        .unwrap();
    registry.enable_codec::<Changed, _>(LargeCodec).unwrap();
    let context = Context::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "test".into(),
        },
        "consume",
        Duration::from_secs(1),
        CancellationToken::new(),
    )
    .unwrap();
    let message = tok_events::Message {
        topic: Default::default(),
        event_id: EventId::generate(),
        event_type: Changed::NAME.into(),
        body: vec![0; 1_048_577],
        trace_context: Default::default(),
    };
    assert_eq!(
        registry
            .receive(&mut (), Request::new(context, Arc::new(message)))
            .await
            .unwrap()
            .output,
        vec![Outcome::Handled]
    );
}
