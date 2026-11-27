//! 事件正文的 protobuf 便捷适配。

use tok_events::{EncodeError, Envelope, Error, Event, Message, Publication};

/// 编码事件正文并保留事件契约。
pub fn encode<E: Event + prost::Message>(event: &Envelope<E>) -> Result<Message, Error> {
    match Message::from_codec(event, &crate::Codec) {
        Ok(message) => Ok(message),
        Err(EncodeError::Event(error)) => Err(error),
        Err(EncodeError::Body(never)) => match never {},
    }
}

/// 编码事件为传输无关发布对象。
pub fn publication<E: Event + prost::Message>(event: &Envelope<E>) -> Result<Publication, Error> {
    let message = encode(event)?;
    Ok(Publication { message })
}

/// 为事件注册表安装 protobuf 解码器。
pub trait RegistryExt {
    /// 为已注册类型安装 protobuf 解码器。
    fn enable_protobuf<E: Event + prost::Message + Default>(&mut self) -> Result<(), Error>;
}
impl<C: Send, O, F> RegistryExt for tok_events::Registry<C, O, F> {
    fn enable_protobuf<E: Event + prost::Message + Default>(&mut self) -> Result<(), Error> {
        self.enable_codec::<E, _>(crate::Codec)
    }
}
#[cfg(feature = "session")]
impl RegistryExt for tok_session::logic::rpc::EventRegistryMut<'_> {
    fn enable_protobuf<E: Event + prost::Message + Default>(&mut self) -> Result<(), Error> {
        self.enable_codec::<E, _>(crate::Codec)
    }
}
