//! 验证 protobuf 发布扩展保留 JetStream 持久投递语义。
#![cfg(feature = "nats")]

use std::time::Duration;
use tok_core::codec::Decode as _;
use tok_events::{DeliveryPolicy, Envelope, Event, EventId};
use tok_execution::{Context, Request};
use tok_protobuf::nats::PublisherExt as _;
use tokio_util::sync::CancellationToken;

#[derive(Clone, PartialEq, prost::Message)]
struct Saved {
    #[prost(uint32, tag = "1")]
    value: u32,
}
impl Event for Saved {
    const NAME: &'static str = "test.protobuf.persistent";
    const DELIVERY: DeliveryPolicy = DeliveryPolicy::Persistent;
}

#[tokio::test]
#[ignore = "需要启用 JetStream 的真实 NATS"]
async fn protobuf_publisher_persists_both_entry_points_without_downgrading() {
    let url =
        std::env::var("TOK_TEST_JETSTREAM_URL").unwrap_or_else(|_| "nats://127.0.0.1:14223".into());
    let suffix = EventId::generate().to_string().replace('-', "");
    let namespace = format!("protobuf_{suffix}");
    let stream_name = format!("P{suffix}");
    let client = async_nats::connect(&url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let bus = tok_nats::Bus::connect(tok_nats::Config {
        url,
        namespace: namespace.clone(),
        ..Default::default()
    })
    .await
    .unwrap();

    let missing = Envelope::new(EventId::generate(), Saved { value: 0 }).unwrap();
    assert!(bus.publish_event(missing).await.is_err());

    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![format!("tok.persistent.{namespace}.>")],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .unwrap();
    bus.publish_event(Envelope::new(EventId::generate(), Saved { value: 7 }).unwrap())
        .await
        .unwrap();
    let context = Context::new(
        tok_core::Identity {
            node_id: "node".into(),
            service_name: "service".into(),
        },
        "publish",
        Duration::from_secs(2),
        CancellationToken::new(),
    )
    .unwrap();
    bus.publish_request(Request::new(
        context,
        Envelope::new(EventId::generate(), Saved { value: 8 }).unwrap(),
    ))
    .await
    .unwrap();

    for (sequence, expected) in [(1, 7), (2, 8)] {
        let stored = stream.get_raw_message(sequence).await.unwrap();
        let message = tok_nats::wire::decode(&stored.payload, 1_048_576).unwrap();
        assert_eq!(message.event_type, Saved::NAME);
        let decoded: Saved = tok_protobuf::Codec.decode(&message.body).unwrap();
        assert_eq!(decoded.value, expected);
    }

    bus.close().await.unwrap();
    js.delete_stream(stream_name).await.unwrap();
}
