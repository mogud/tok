//! 逻辑会话的 protobuf 注册扩展。
#![cfg(feature = "session")]
use tok_execution::{Request, Response};
use tok_protobuf::events::RegistryExt as _;
use tok_protobuf::session::{EventRegistryExt as _, RegistryExt as _, TimerRegistryExt as _};
use tok_session::logic::rpc::{CallContext, HandlerRegistry};

#[derive(Clone, PartialEq, prost::Message)]
struct Value {
    #[prost(uint32, tag = "1")]
    number: u32,
}

#[test]
fn protobuf_notification_uses_session_codec_contract() {
    use prost::Message as _;
    let message = tok_protobuf::session::notification(7, &Value { number: 42 }).unwrap();
    assert_eq!(Value::decode(message.body.as_slice()).unwrap().number, 42);
    assert!(tok_protobuf::session::notification(0, &Value { number: 42 }).is_err());
}
impl tok_events::Event for Value {
    const NAME: &'static str = "test.protobuf.session";
}
#[test]
fn protobuf_registers_request_event_and_timer_on_the_same_registry() {
    let mut registry = HandlerRegistry::new();
    registry
        .register(1, 2, |request: Request<(CallContext, Value)>| async move {
            Ok(Response::new(request.input.1))
        })
        .unwrap();
    registry
        .register_event::<Value, _>(|_| Box::pin(async { Ok(Response::new(None)) }))
        .unwrap();
    registry.events_mut().enable_protobuf::<Value>().unwrap();
    registry
        .register_timer(3, |_: Request<(CallContext, Value)>| async {
            Ok(Response::new(None))
        })
        .unwrap();
}
