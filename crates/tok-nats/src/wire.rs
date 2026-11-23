//! NATS 事件信封的 protobuf 编解码，追踪上下文由 headers 承载。
use prost::Message as _;
use tok_events::{Error, EventId, Message, Topic, TraceContext};
use tok_proto::internal::v1::EventEnvelope;

/// 校验并编码事件信封，完整线格式不得超出上限。
pub fn encode(message: &Message, max_bytes: usize) -> Result<Vec<u8>, Error> {
    message.validate(max_bytes)?;
    let wire = EventEnvelope {
        version: 1,
        topic: message.topic.as_str().map(str::to_owned),
        event_id: message.event_id.to_string(),
        event_type: message.event_type.clone(),
        body: message.body.clone(),
    };
    if wire.encoded_len() > max_bytes {
        return Err(Error::InvalidInput("事件线协议超出上限"));
    }
    Ok(wire.encode_to_vec())
}

/// 在解码前检查总字节数，解码后检查版本、主题和事件内容。
pub fn decode(bytes: &[u8], max_bytes: usize) -> Result<Message, Error> {
    if bytes.len() > max_bytes {
        return Err(Error::InvalidInput("事件线协议超出上限"));
    }
    let wire = EventEnvelope::decode(bytes).map_err(|_| Error::InvalidInput("事件编码无效"))?;
    if wire.version != 1 {
        return Err(Error::InvalidInput("事件版本无效"));
    }
    let message = Message {
        topic: wire
            .topic
            .map_or_else(|| Ok(Topic::default()), Topic::named)?,
        event_id: EventId::new(wire.event_id)?,
        event_type: wire.event_type,
        body: wire.body,
        trace_context: TraceContext::default(),
    };
    message.validate(max_bytes)?;
    Ok(message)
}
