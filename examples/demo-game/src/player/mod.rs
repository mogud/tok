//! 显式注册 player 业务消息，身份来自网关调用上下文。

use tok::protobuf::session::EventRegistryExt as _;
use tok::protobuf::session::RegistryExt as _;
mod production;

use crate::protocol::GameMessage;
use crate::protocol::v1::{
    GetGuildRequest, GetGuildResponse, GetPlayerRequest, GetPlayerResponse, ProductionFinished,
    QueryGuildRequest, QueryGuildResponse, SetPlayerRequest, SetPlayerResponse,
    StartProductionRequest, StartProductionResponse,
};
use prost::Message;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tok::grpc::Client;
use tok::{
    core::ServiceDirectory,
    session::logic::rpc::{
        CallContext, HandlerRegistry, HandlerReply, protocol::internal::v1::Payload, tonic::Status,
    },
    session::{TimerSpec, TimerUpdate},
};
use tokio::sync::Mutex;

const PRODUCTION_TIME_MS: i64 = 50;

/// 模拟游戏存储的有界内存状态，多个 player 请求共享，不创建常驻 player 对象。
pub struct State {
    capacity: usize,
    values: Mutex<BTreeMap<u64, PlayerState>>,
}
#[derive(Clone, Copy, Default)]
struct PlayerState {
    value: i64,
    production_due: Option<i64>,
}

fn production_spec(due_at_ms: i64) -> TimerSpec {
    TimerSpec {
        timer_id: "production".into(),
        message_id: ProductionFinished::MESSAGE_ID,
        body: ProductionFinished {}.encode_to_vec(),
        due_at_ms,
        interval_ms: None,
    }
}

impl State {
    /// 创建具有指定记录上限的示例存储，capacity 必须大于零。
    pub fn new(capacity: usize) -> Result<Self, std::io::Error> {
        if capacity == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "示例状态容量必须大于零",
            ));
        }
        Ok(Self {
            capacity,
            values: Mutex::new(BTreeMap::new()),
        })
    }
}

/// 统一实现 `tok::Service` 的玩家逻辑服务单元：声明玩家逻辑 RPC 并在 `setup` 中安装处理链。
pub struct Service {
    capacity: usize,
}

impl Service {
    /// 创建具有指定内存状态容量的玩家逻辑服务。
    pub fn new(capacity: usize) -> Self {
        Self { capacity }
    }
}

impl tok::Service for Service {
    fn declare(&self, decl: &mut tok::ServiceDecl) {
        decl.logic_rpc();
    }

    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut tok::ServiceContext,
    ) -> tok::core::BoxFuture<'a, Result<(), tok::lifecycle::task::BoxError>> {
        Box::pin(async move {
            let state = Arc::new(State::new(self.capacity)?);
            let handlers = handlers(state, ctx.directory())?;
            ctx.install_logic_rpc(handlers.into_service())?;
            Ok(())
        })
    }
}

fn subject_id(context: &CallContext) -> Result<u64, Status> {
    context
        .session
        .as_ref()
        .ok_or_else(|| Status::failed_precondition("缺少玩家会话"))?
        .subject_id
        .parse::<u64>()
        .map_err(|_| Status::invalid_argument("示例玩家 ID 必须为整数"))
}

/// 注册示例玩家请求，以上下文中的会话身份选择玩家。
pub fn handlers(
    state: Arc<State>,
    directory: Arc<dyn ServiceDirectory>,
) -> Result<HandlerRegistry, tok::session::logic::rpc::Error> {
    let mut registry = HandlerRegistry::new();
    registry.register_with_timers(
        GetPlayerRequest::MESSAGE_ID,
        GetPlayerResponse::MESSAGE_ID,
        {
            let state = Arc::clone(&state);
            move |execution_request: tok::execution::Request<(
                tok::session::logic::rpc::CallContext,
                GetPlayerRequest,
            )>| {
                let (context, _request) = execution_request.input;
                let state = Arc::clone(&state);
                async move {
                    let subject_id = subject_id(&context)?;
                    let stored = state
                        .values
                        .lock()
                        .await
                        .get(&subject_id)
                        .copied()
                        .unwrap_or_default();
                    Ok(tok::execution::Response::new(HandlerReply {
                        message: GetPlayerResponse {
                            player_id: subject_id,
                            value: stored.value,
                        },
                        timers: Some(TimerUpdate::ReplaceAll(
                            stored
                                .production_due
                                .into_iter()
                                .map(production_spec)
                                .collect(),
                        )),
                    }))
                }
            }
        },
    )?;
    registry.register(
        SetPlayerRequest::MESSAGE_ID,
        SetPlayerResponse::MESSAGE_ID,
        {
            let state = Arc::clone(&state);
            move |execution_request: tok::execution::Request<(
                tok::session::logic::rpc::CallContext,
                SetPlayerRequest,
            )>| {
                let (context, request) = execution_request.input;
                let state = Arc::clone(&state);
                async move {
                    let subject_id = subject_id(&context)?;
                    let mut values = state.values.lock().await;
                    if !values.contains_key(&subject_id) && values.len() >= state.capacity {
                        return Err(Status::resource_exhausted("示例存储容量已满"));
                    }
                    values.entry(subject_id).or_default().value = request.value;
                    Ok(tok::execution::Response::new(SetPlayerResponse {
                        player_id: subject_id,
                        value: request.value,
                    }))
                }
            }
        },
    )?;
    registry.register_with_timers(
        StartProductionRequest::MESSAGE_ID,
        StartProductionResponse::MESSAGE_ID,
        {
            let state = Arc::clone(&state);
            move |execution_request: tok::execution::Request<(
                tok::session::logic::rpc::CallContext,
                StartProductionRequest,
            )>| {
                let (context, _request) = execution_request.input;
                let state = Arc::clone(&state);
                async move {
                    let id = subject_id(&context)?;
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_err(|_| Status::internal("系统时钟无效"))?
                        .as_millis() as i64;
                    let due = now + PRODUCTION_TIME_MS;
                    let mut values = state.values.lock().await;
                    if !values.contains_key(&id) && values.len() >= state.capacity {
                        return Err(Status::resource_exhausted("示例存储容量已满"));
                    }
                    values.entry(id).or_default().production_due = Some(due);
                    Ok(tok::execution::Response::new(HandlerReply {
                        message: StartProductionResponse {},
                        timers: Some(TimerUpdate::Patch {
                            upsert: vec![production_spec(due)],
                            cancel: vec![],
                        }),
                    }))
                }
            }
        },
    )?;
    let production = Arc::new(
        production::dispatcher()
            .map_err(|error| tok::session::logic::rpc::Error::Configuration(error.to_string()))?,
    );
    let events_state = Arc::clone(&state);
    registry.register_timer_service(
        ProductionFinished::MESSAGE_ID,
        tok::session::logic::rpc::tower::service_fn(
            move |request: tok::execution::Request<(CallContext, ProductionFinished)>| {
                let (execution, (context, _), extensions) = request.into_parts();
                let state = Arc::clone(&state);
                let production = Arc::clone(&production);
                async move {
                    let id = subject_id(&context)?;
                    let mut values = state.values.lock().await;
                    if !values.contains_key(&id) && values.len() >= state.capacity {
                        return Err(Status::resource_exhausted("示例存储容量已满"));
                    }
                    let scheduled = context
                        .timer
                        .as_ref()
                        .ok_or_else(|| Status::invalid_argument("缺少内部计时来源"))?
                        .scheduled_at_ms;
                    let stored = values.entry(id).or_default();
                    let event = tok::events::Envelope::new(
                        tok::events::EventId::generate(),
                        production::Completed {
                            scheduled_at_ms: scheduled,
                        },
                    )
                    .map_err(|error| Status::internal(error.to_string()))?;
                    production
                        .dispatch(
                            stored,
                            tok::execution::Request::from_parts(execution, &event, extensions),
                        )
                        .await
                        .map_err(|error| match error {
                            tok::events::DispatchError::Handler(error) => error,
                            other => Status::internal(other.to_string()),
                        })?;
                    Ok(tok::execution::Response::new(None))
                }
            },
        ),
    )?;
    registry.register_event::<crate::events::AddValue, _>(move |request| {
        let context = request.input.state;
        let event = &request.input.event.payload;
        let state = Arc::clone(&events_state);
        Box::pin(async move {
            let id = subject_id(context)?;
            let mut values = state.values.lock().await;
            if !values.contains_key(&id) && values.len() >= state.capacity {
                return Err(Status::resource_exhausted("示例存储容量已满"));
            }
            let stored = values.entry(id).or_default();
            stored.value = stored
                .value
                .checked_add(event.delta)
                .ok_or_else(|| Status::out_of_range("事件产出溢出"))?;
            Ok(tok::execution::Response::new(None))
        })
    })?;
    let client = tok::message::rpc::Client::new(Arc::new(Client::new(Duration::from_secs(2), 16)?));
    registry.register(
        QueryGuildRequest::MESSAGE_ID,
        QueryGuildResponse::MESSAGE_ID,
        move |execution_request: tok::execution::Request<(
            tok::session::logic::rpc::CallContext,
            QueryGuildRequest,
        )>| {
            let (execution, (context, request), extensions) = execution_request.into_parts();
            let directory = Arc::clone(&directory);
            let client = client.clone();
            async move {
                let target = tok::infra::routing::route(
                    directory.as_ref(),
                    "guild",
                    &request.guild_id.to_string(),
                )
                .map_err(|_| Status::unavailable("公会服务不可用"))?;
                let response = client
                    .call(
                        &target,
                        tok::execution::Request::from_parts(
                            execution,
                            (
                                tok::message::rpc::CallContext {
                                    node_id: target.node_id.clone(),
                                    service_name: target.service_name.clone(),
                                    bid: Some(request.guild_id.to_string()),
                                    request_id: context.request_id,
                                },
                                Payload {
                                    message_id: GetGuildRequest::MESSAGE_ID,
                                    body: GetGuildRequest {
                                        guild_id: request.guild_id,
                                    }
                                    .encode_to_vec(),
                                },
                            ),
                            extensions,
                        ),
                    )
                    .await?;
                let (response, extensions) = response.into_parts();
                let payload = response
                    .payload
                    .ok_or_else(|| Status::internal("公会回应缺少消息正文"))?;
                let body = GetGuildResponse::decode(payload.body.as_slice())
                    .map_err(|_| Status::internal("公会回应解码失败"))?;
                Ok(tok::execution::Response::from_parts(
                    QueryGuildResponse {
                        guild_id: body.guild_id,
                    },
                    extensions,
                ))
            }
        },
    )?;
    Ok(registry)
}
use tok::protobuf::session::TimerRegistryExt as _;
