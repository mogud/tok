//! 场景协议的长度分帧与版本化 protobuf 信封编解码。

use crate::{ErrorCode, Result};
use prost::Message;
use std::time::Duration;
use tok_session::scene::protocol::SceneFrame;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// 客户端场景协议当前版本。
pub const VERSION: u32 = tok_session::scene::PROTOCOL_VERSION;

/// 有长度上限和整帧期限的场景帧编解码器。
#[derive(Debug, Clone)]
pub struct SceneFrameCodec {
    limit: usize,
    timeout: Duration,
}

impl SceneFrameCodec {
    /// 指定正文上限（1 B 至 4 MiB）与读写期限。
    pub fn new(limit: usize, timeout: Duration) -> Result<Self> {
        if limit == 0
            || limit > 4 * 1024 * 1024
            || timeout.is_zero()
            || timeout > Duration::from_secs(86_400)
        {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(Self { limit, timeout })
    }

    /// 读取完整场景帧；帧边界 EOF 返回 `Ok(None)`，非法长度或版本返回错误。
    pub async fn read<R: AsyncRead + Unpin>(&self, reader: &mut R) -> Result<Option<SceneFrame>> {
        tokio::time::timeout(self.timeout, async {
            let mut length = [0u8; 4];
            let count = reader
                .read(&mut length[..1])
                .await
                .map_err(|_| ErrorCode::SessionClosed)?;
            if count == 0 {
                return Ok(None);
            }
            reader
                .read_exact(&mut length[1..])
                .await
                .map_err(|_| ErrorCode::SessionClosed)?;
            let size = u32::from_be_bytes(length) as usize;
            if size == 0 {
                return Err(ErrorCode::InvalidRequest.into());
            }
            if size > self.limit {
                return Err(ErrorCode::FrameTooLarge.into());
            }
            let mut body = vec![0u8; size];
            reader
                .read_exact(&mut body)
                .await
                .map_err(|_| ErrorCode::SessionClosed)?;
            let frame =
                SceneFrame::decode(body.as_slice()).map_err(|_| ErrorCode::InvalidRequest)?;
            if frame.version != VERSION || frame.content.is_none() {
                return Err(ErrorCode::InvalidRequest.into());
            }
            Ok(Some(frame))
        })
        .await
        .map_err(|_| ErrorCode::Timeout)?
    }

    /// 校验长度与版本后写出完整场景帧。
    pub async fn write<W: AsyncWrite + Unpin>(
        &self,
        writer: &mut W,
        frame: &SceneFrame,
    ) -> Result<()> {
        let size = frame.encoded_len();
        if size == 0 || frame.version != VERSION || frame.content.is_none() {
            return Err(ErrorCode::InvalidRequest.into());
        }
        if size > self.limit {
            return Err(ErrorCode::FrameTooLarge.into());
        }
        let body = frame.encode_to_vec();
        tokio::time::timeout(self.timeout, async {
            writer
                .write_all(&(size as u32).to_be_bytes())
                .await
                .map_err(|_| ErrorCode::SessionClosed)?;
            writer
                .write_all(&body)
                .await
                .map_err(|_| ErrorCode::SessionClosed)?;
            writer.flush().await.map_err(|_| ErrorCode::SessionClosed)?;
            Ok(())
        })
        .await
        .map_err(|_| ErrorCode::Timeout)?
    }
}
