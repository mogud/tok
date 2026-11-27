//! 轻量场景连接目录与无缝热切流协调；不依赖外部所有权存储或下行补发缓存。

use super::{
    Downlink, LeaveReason, SceneEvent, SceneMessage, ScenePipeline, SceneSessionIdentity,
    SceneTarget, SceneTokenCodec,
};
use crate::{ErrorCode, Result};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tok_core::{Extensions, Identity};
use tok_execution::{Context, Request};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_util::sync::CancellationToken;

/// 场景连接写循环的工作项。
pub enum SceneOutbound {
    /// 高频异步下行消息。
    Message(SceneMessage),
    /// 网关控制帧（入场回应、心跳回显或错误）。
    Frame(super::protocol::SceneFrame),
}

struct ActiveConnection {
    connection_id: String,
    subject_id: String,
    target: Mutex<SceneTarget>,
    downlink: Downlink,
    cancel: CancellationToken,
    left: AtomicBool,
    // 串行化同一连接的切流与离场，避免并发切流和离场乱序。
    route_gate: AsyncMutex<()>,
}

struct ManagerState {
    owner: Identity,
    max_sessions: usize,
    dispatch_timeout: Duration,
    pipeline: ScenePipeline,
    tokens: Arc<dyn SceneTokenCodec>,
    extensions: Extensions,
    shutdown: CancellationToken,
    connections: Mutex<BTreeMap<String, Arc<ActiveConnection>>>,
}

/// 轻量场景连接管理器；追踪当前节点上的活跃场景连接并支持网关侧热切流。
#[derive(Clone)]
pub struct SceneManager {
    inner: Arc<ManagerState>,
}

impl SceneManager {
    /// 创建有界场景连接管理器。
    pub fn new(
        owner: Identity,
        max_sessions: usize,
        dispatch_timeout: Duration,
        pipeline: ScenePipeline,
        tokens: Arc<dyn SceneTokenCodec>,
        extensions: Extensions,
        shutdown: CancellationToken,
    ) -> Result<Self> {
        if owner.node_id.trim().is_empty()
            || owner.service_name.trim().is_empty()
            || max_sessions == 0
            || max_sessions > 65_536
            || dispatch_timeout.is_zero()
            || dispatch_timeout > Duration::from_secs(60)
        {
            return Err(ErrorCode::InvalidRequest.into());
        }
        Ok(Self {
            inner: Arc::new(ManagerState {
                owner,
                max_sessions,
                dispatch_timeout,
                pipeline,
                tokens,
                extensions,
                shutdown,
                connections: Mutex::new(BTreeMap::new()),
            }),
        })
    }

    /// 当前管理器所属节点与服务身份。
    pub fn owner(&self) -> &Identity {
        &self.inner.owner
    }

    /// 当前活跃场景连接数。
    pub fn active_count(&self) -> usize {
        self.inner
            .connections
            .lock()
            .map(|map| map.len())
            .unwrap_or(0)
    }

    /// 凭连接令牌建立场景会话；同主体已有连接会被替换并收到 `LeaveReason::Replaced`。
    pub async fn enter(
        &self,
        token: &str,
        outbound: mpsc::Sender<SceneOutbound>,
    ) -> Result<BoundSceneSession> {
        if self.inner.shutdown.is_cancelled() {
            return Err(ErrorCode::SessionClosed.into());
        }
        let claims = self
            .inner
            .tokens
            .verify(token)
            .map_err(|_| ErrorCode::Internal)?
            .ok_or(ErrorCode::AuthenticationFailed)?;
        let connection_id = uuid::Uuid::new_v4().to_string();
        let downlink = Downlink::new(outbound);
        let entry = Arc::new(ActiveConnection {
            connection_id: connection_id.clone(),
            subject_id: claims.subject_id.clone(),
            target: Mutex::new(claims.target.clone()),
            downlink: downlink.clone(),
            cancel: self.inner.shutdown.child_token(),
            left: AtomicBool::new(false),
            route_gate: AsyncMutex::new(()),
        });
        let identity = SceneSessionIdentity {
            subject_id: claims.subject_id.clone(),
            scene_id: claims.target.scene_id.clone(),
            connection_id,
        };

        // 先通知后端入场，成功后再登记并替换旧连接，避免失败入场驱逐健康连接。
        self.dispatch(
            "scene/enter",
            entry.cancel.child_token(),
            SceneEvent::Entered {
                identity,
                target: claims.target.clone(),
                metadata: claims.metadata,
                downlink,
            },
        )
        .await?;

        let insert_result = {
            let mut map = self
                .inner
                .connections
                .lock()
                .map_err(|_| ErrorCode::Internal)?;
            if !map.contains_key(&claims.subject_id) && map.len() >= self.inner.max_sessions {
                Err(())
            } else {
                Ok(map.insert(claims.subject_id, Arc::clone(&entry)))
            }
        };
        let replaced = match insert_result {
            Ok(replaced) => replaced,
            Err(()) => {
                if let Err(error) = self
                    .dispatch(
                        "scene/leave",
                        CancellationToken::new(),
                        SceneEvent::Left {
                            identity: SceneSessionIdentity {
                                subject_id: entry.subject_id.clone(),
                                scene_id: claims.target.scene_id.clone(),
                                connection_id: entry.connection_id.clone(),
                            },
                            target: claims.target,
                            reason: LeaveReason::Error,
                        },
                    )
                    .await
                {
                    tracing::debug!(code = ?error.code, "容量超限时回滚离场通知失败");
                }
                return Err(ErrorCode::CapacityExceeded.into());
            }
        };

        if let Some(old) = replaced {
            old.cancel.cancel();
            self.notify_left(&old, LeaveReason::Replaced).await;
        }
        metrics::gauge!("tok_scene_sessions_active").increment(1.0);
        Ok(BoundSceneSession {
            manager: self.clone(),
            entry,
        })
    }

    /// 网关侧无缝热切流：不中断客户端连接，先迁入新目标节点再原子切路由并通知旧节点离场。
    pub async fn switch_target(
        &self,
        subject_id: &str,
        new_target: SceneTarget,
        metadata: Vec<u8>,
    ) -> Result<()> {
        new_target.validate()?;
        if metadata.len() > super::MAX_SCENE_METADATA_BYTES {
            return Err(ErrorCode::InvalidRequest.into());
        }
        let entry = self
            .inner
            .connections
            .lock()
            .map_err(|_| ErrorCode::Internal)?
            .get(subject_id)
            .cloned()
            .ok_or(ErrorCode::SessionClosed)?;

        let _gate = entry.route_gate.lock().await;
        if entry.cancel.is_cancelled() || entry.left.load(Ordering::Acquire) {
            return Err(ErrorCode::SessionClosed.into());
        }
        let old_target = entry
            .target
            .lock()
            .map_err(|_| ErrorCode::Internal)?
            .clone();
        if old_target == new_target {
            return Ok(());
        }

        let new_identity = SceneSessionIdentity {
            subject_id: entry.subject_id.clone(),
            scene_id: new_target.scene_id.clone(),
            connection_id: entry.connection_id.clone(),
        };
        // 1. 先让新目标节点接收同一条客户端 Downlink，建立视野/状态通道；失败时不改变旧路由。
        self.dispatch(
            "scene/switch_enter",
            entry.cancel.child_token(),
            SceneEvent::Entered {
                identity: new_identity,
                target: new_target.clone(),
                metadata,
                downlink: entry.downlink.clone(),
            },
        )
        .await?;

        // 2. 原子切换当前连接路由目标，后续客户端上行自动进入新目标。
        *entry.target.lock().map_err(|_| ErrorCode::Internal)? = new_target;

        // 3. 尽力通知旧目标节点玩家已切走；不因旧节点通知失败而回滚已切换的新目标。
        let old_identity = SceneSessionIdentity {
            subject_id: entry.subject_id.clone(),
            scene_id: old_target.scene_id.clone(),
            connection_id: entry.connection_id.clone(),
        };
        if let Err(error) = self
            .dispatch(
                "scene/switch_leave",
                CancellationToken::new(),
                SceneEvent::Left {
                    identity: old_identity,
                    target: old_target,
                    reason: LeaveReason::Switched,
                },
            )
            .await
        {
            tracing::warn!(code = ?error.code, "通知旧场景节点切出失败");
        }
        metrics::counter!("tok_scene_switches_total", "result" => "ok").increment(1);
        Ok(())
    }

    /// 停止接受新连接并取消全部活跃场景连接。
    pub fn close_all(&self) {
        self.inner.shutdown.cancel();
        if let Ok(map) = self.inner.connections.lock() {
            for entry in map.values() {
                entry.cancel.cancel();
            }
        }
    }

    async fn notify_left(&self, entry: &Arc<ActiveConnection>, reason: LeaveReason) {
        let _gate = entry.route_gate.lock().await;
        if entry.left.swap(true, Ordering::AcqRel) {
            return;
        }
        let target = match entry.target.lock() {
            Ok(target) => target.clone(),
            Err(_) => return,
        };
        if let Ok(mut map) = self.inner.connections.lock()
            && map
                .get(&entry.subject_id)
                .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            map.remove(&entry.subject_id);
        }
        metrics::gauge!("tok_scene_sessions_active").decrement(1.0);
        let identity = SceneSessionIdentity {
            subject_id: entry.subject_id.clone(),
            scene_id: target.scene_id.clone(),
            connection_id: entry.connection_id.clone(),
        };
        if let Err(error) = self
            .dispatch(
                "scene/leave",
                CancellationToken::new(),
                SceneEvent::Left {
                    identity,
                    target,
                    reason,
                },
            )
            .await
        {
            tracing::debug!(code = ?error.code, "场景离场通知失败");
        }
    }

    async fn dispatch(
        &self,
        operation: &str,
        cancellation: CancellationToken,
        event: SceneEvent,
    ) -> Result<()> {
        let context = Context::new(
            self.inner.owner.clone(),
            operation,
            self.inner.dispatch_timeout,
            cancellation,
        )
        .map_err(|_| ErrorCode::Internal)?;
        let mut request =
            Request::new(context, event).with_extensions(self.inner.extensions.clone());
        request.extensions_mut().insert(self.clone());
        self.inner.pipeline.dispatch(request).await.map(|_| ())
    }
}

/// 绑定单条客户端连接的场景会话操作视图；供 `tok-gateway::scene` 驱动。
#[derive(Clone)]
pub struct BoundSceneSession {
    manager: SceneManager,
    entry: Arc<ActiveConnection>,
}

impl BoundSceneSession {
    /// 获取当前场景连接身份（热切流后反映最新 `scene_id`）。
    pub fn identity(&self) -> Result<SceneSessionIdentity> {
        let target = self.entry.target.lock().map_err(|_| ErrorCode::Internal)?;
        Ok(SceneSessionIdentity {
            subject_id: self.entry.subject_id.clone(),
            scene_id: target.scene_id.clone(),
            connection_id: self.entry.connection_id.clone(),
        })
    }

    /// 当前连接的取消信号；被替换或停机时触发。
    pub fn cancellation(&self) -> CancellationToken {
        self.entry.cancel.clone()
    }

    /// 将客户端上行消息路由到当前生效的场景目标。
    pub async fn dispatch_message(&self, message: SceneMessage) -> Result<()> {
        if message.message_id == 0 {
            return Err(ErrorCode::InvalidRequest.into());
        }
        if self.entry.cancel.is_cancelled() || self.entry.left.load(Ordering::Acquire) {
            return Err(ErrorCode::SessionClosed.into());
        }
        let target = self
            .entry
            .target
            .lock()
            .map_err(|_| ErrorCode::Internal)?
            .clone();
        let identity = SceneSessionIdentity {
            subject_id: self.entry.subject_id.clone(),
            scene_id: target.scene_id.clone(),
            connection_id: self.entry.connection_id.clone(),
        };
        let result = self
            .manager
            .dispatch(
                "scene/message",
                self.entry.cancel.child_token(),
                SceneEvent::Message {
                    identity,
                    target,
                    message,
                },
            )
            .await;
        metrics::counter!(
            "tok_scene_messages_total",
            "result" => if result.is_ok() { "ok" } else { "error" }
        )
        .increment(1);
        result
    }

    /// 幂等通知当前目标节点连接已离开并释放槽位。
    pub async fn leave(&self, reason: LeaveReason) {
        self.entry.cancel.cancel();
        self.manager.notify_left(&self.entry, reason).await;
    }
}
