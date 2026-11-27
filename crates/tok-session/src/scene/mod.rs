#![expect(
    clippy::module_name_repetitions,
    reason = "场景契约与管理器保留 Scene 前缀，跨模块导入时与 logic 逻辑会话明确区分。"
)]
//! 面向局内战斗服与大世界场景的轻量会话契约、本地令牌与双模式路由驱动。
//!
//! 与 [`crate::logic`] 完全正交：不复用局外所有权租约、串行 FIFO、timer、下行 replay 与跨网关快照交接。
//! 后端统一采用 `tower::Service<tok_execution::Request<SceneEvent>>`（[`crate::scene::ScenePipeline`]）：
//! - **静态绑定/战斗服直连模式**：连接凭令牌绑定目标战斗服，零额外转发跳数；
//! - **网关动态切流模式（无缝大世界）**：通过 [`crate::scene::SceneManager::switch_target`] 在不断链的情况下
//!   将客户端上行/下行平滑切换至新场景节点。

/// 客户端场景协议当前版本。
pub const PROTOCOL_VERSION: u32 = 1;

/// 客户端场景协议信封，正文由具体游戏定义。
pub use tok_proto::scene::v1 as protocol;

mod manager;
pub mod token;

pub use manager::{BoundSceneSession, SceneManager, SceneOutbound};
pub use token::{
    MAX_SCENE_METADATA_BYTES, MAX_SCENE_TOKEN_BYTES, SceneClaims, SceneTokenCodec,
    SignedSceneTokens,
};

use crate::{ErrorCode, Result, SessionError};
use tok_execution::{Request, Response};
use tokio::sync::mpsc;
use tower::{Layer as _, Service, ServiceExt, util::BoxCloneSyncService};

/// 目标场景服务与场景实例标识。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SceneTarget {
    /// 目标节点 ID（战斗服或场景节点）。
    pub node_id: String,
    /// 目标服务名（如 `battle` / `world-zone`）。
    pub service_name: String,
    /// 目标场景/房间/区块 ID。
    pub scene_id: String,
}

impl SceneTarget {
    /// 校验目标字段非空且长度有界。
    pub fn validate(&self) -> Result<()> {
        if self.node_id.trim().is_empty()
            || self.node_id.len() > 256
            || self.service_name.trim().is_empty()
            || self.service_name.len() > 256
            || self.scene_id.trim().is_empty()
            || self.scene_id.len() > 256
        {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(())
    }
}

/// 单个场景连接会话的可信身份。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SceneSessionIdentity {
    /// 经令牌验签确认的主体业务 ID。
    pub subject_id: String,
    /// 当前所在场景/房间/区块 ID；网关热切流时会更新为新场景 ID。
    pub scene_id: String,
    /// 本次连接的唯一标识，用于区分同主体的断线重连。
    pub connection_id: String,
}

/// 客户端与场景服务之间的双向高频异步业务消息。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SceneMessage {
    /// 非零游戏业务消息 ID。
    pub message_id: u32,
    /// 可选应用层序号，由业务或客户端解释。
    pub seq: u64,
    /// 业务编码正文。
    pub body: Vec<u8>,
}

/// 场景会话向客户端写循环提交下行的有界句柄；慢客户端立即背压拒绝，不阻塞战斗服 tick。
#[derive(Clone)]
pub struct Downlink {
    sender: mpsc::Sender<SceneOutbound>,
}

impl Downlink {
    pub(crate) fn new(sender: mpsc::Sender<SceneOutbound>) -> Self {
        Self { sender }
    }

    /// 非阻塞提交一条下行场景消息；队列满返回 `QueueFull`，连接已断返回 `SessionClosed`。
    pub fn try_send(&self, message: SceneMessage) -> Result<()> {
        if message.message_id == 0 {
            return Err(ErrorCode::InvalidRequest.into());
        }
        self.sender
            .try_send(SceneOutbound::Message(message))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ErrorCode::QueueFull.into(),
                mpsc::error::TrySendError::Closed(_) => ErrorCode::SessionClosed.into(),
            })
    }
}

/// 场景连接离开当前目标节点的原因。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaveReason {
    /// 客户端主动断开或读到 EOF。
    Disconnected,
    /// 同主体新连接接入并替换了旧连接。
    Replaced,
    /// 无缝切流已切换至新目标场景节点。
    Switched,
    /// 网关或节点停机关闭。
    Shutdown,
    /// 传输或协议错误导致连接中止。
    Error,
}

/// 驱动后端战斗服或转发代理的统一场景事件。
pub enum SceneEvent {
    /// 客户端凭有效令牌入场，或经网关热切流迁入新目标节点。
    Entered {
        /// 当前场景连接身份。
        identity: SceneSessionIdentity,
        /// 本次进入的目标节点与场景。
        target: SceneTarget,
        /// 令牌或切流附带的可信元数据。
        metadata: Vec<u8>,
        /// 向客户端发送高频下行的有界句柄。
        downlink: Downlink,
    },
    /// 客户端上行高频异步消息。
    Message {
        /// 当前场景连接身份。
        identity: SceneSessionIdentity,
        /// 当前路由目标（热切流后自动指向新目标）。
        target: SceneTarget,
        /// 客户端业务消息。
        message: SceneMessage,
    },
    /// 客户端离场、断线或热切流迁出旧目标节点。
    Left {
        /// 离开时的连接身份。
        identity: SceneSessionIdentity,
        /// 被离开的目标节点与场景。
        target: SceneTarget,
        /// 离开原因。
        reason: LeaveReason,
    },
}

/// 场景后端的统一 Tower 处理链；可直连本地战斗服房间，也可转发到远端战斗服流。
#[derive(Clone)]
pub struct ScenePipeline {
    inner: BoxCloneSyncService<Request<SceneEvent>, Response<()>, SessionError>,
}

impl ScenePipeline {
    /// 安装使用共同执行上下文的 Tower 场景处理链。
    pub fn from_service<S>(service: S) -> Self
    where
        S: Service<Request<SceneEvent>, Response = Response<()>, Error = SessionError>
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        Self {
            inner: BoxCloneSyncService::new(service),
        }
    }

    pub(crate) async fn dispatch(&self, request: Request<SceneEvent>) -> Result<Response<()>> {
        tok_execution::Layer
            .layer(self.inner.clone())
            .oneshot(request)
            .await
            .map_err(|error| match error {
                tok_execution::Error::Inner(error) => error,
                tok_execution::Error::Stopped(tok_execution::StopReason::Cancelled) => {
                    ErrorCode::SessionClosed.into()
                }
                tok_execution::Error::Stopped(tok_execution::StopReason::DeadlineExceeded) => {
                    ErrorCode::Timeout.into()
                }
            })
    }
}
