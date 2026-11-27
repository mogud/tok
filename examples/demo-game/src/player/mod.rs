//! 玩家逻辑服务示例：使用 `#[tok::logic_service]` 与 `#[tok::route]` 自动注册消息路由，
//! 并结合内部 timer 与本地事件完成服务端权威生产逻辑。

mod production;

use crate::protocol::{
    GameMessage,
    v1::{
        GetGuildRequest, GetGuildResponse, GetPlayerRequest, GetPlayerResponse, ProductionFinished,
        QueryGuildRequest, QueryGuildResponse, SetPlayerRequest, SetPlayerResponse,
        StartProductionRequest, StartProductionResponse,
    },
};
use prost::Message;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tok::{
    LogicCtx, LogicRouter, ServiceContext, ServiceDecl,
    core::{BoxFuture, ServiceDirectory},
    grpc::Client,
    lifecycle::task::BoxError,
    protobuf::session::{EventRegistryExt as _, TimerRegistryExt as _},
    session::{
        TimerSpec, TimerUpdate,
        logic::rpc::{
            CallContext, HandlerRegistry, protocol::internal::v1::Payload, tonic::Status,
        },
    },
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

fn parse_player_id(raw: &str) -> Result<u64, Status> {
    raw.parse::<u64>()
        .map_err(|_| Status::invalid_argument("示例玩家 ID 必须为整数"))
}

fn call_player_id(context: &CallContext) -> Result<u64, Status> {
    let raw = context
        .session
        .as_ref()
        .ok_or_else(|| Status::failed_precondition("缺少玩家会话"))?
        .subject_id
        .as_str();
    parse_player_id(raw)
}

struct PlayerRuntime {
    state: Arc<State>,
    directory: Arc<dyn ServiceDirectory>,
    guild_client: tok::message::rpc::Client,
}

#[tok::logic_service]
impl PlayerRuntime {
    #[tok::route(timers)]
    async fn get_player(
        &self,
        ctx: LogicCtx,
        _req: GetPlayerRequest,
    ) -> Result<(GetPlayerResponse, Option<TimerUpdate>), Status> {
        let player_id = parse_player_id(ctx.subject_id()?)?;
        let stored = self
            .state
            .values
            .lock()
            .await
            .get(&player_id)
            .copied()
            .unwrap_or_default();
        let timers = TimerUpdate::ReplaceAll(
            stored
                .production_due
                .into_iter()
                .map(production_spec)
                .collect(),
        );
        Ok((
            GetPlayerResponse {
                player_id,
                value: stored.value,
            },
            Some(timers),
        ))
    }

    #[tok::route]
    async fn set_player(
        &self,
        ctx: LogicCtx,
        req: SetPlayerRequest,
    ) -> Result<SetPlayerResponse, Status> {
        let player_id = parse_player_id(ctx.subject_id()?)?;
        let mut values = self.state.values.lock().await;
        if !values.contains_key(&player_id) && values.len() >= self.state.capacity {
            return Err(Status::resource_exhausted("示例存储容量已满"));
        }
        values.entry(player_id).or_default().value = req.value;
        Ok(SetPlayerResponse {
            player_id,
            value: req.value,
        })
    }

    #[tok::route(timers)]
    async fn start_production(
        &self,
        ctx: LogicCtx,
        _req: StartProductionRequest,
    ) -> Result<(StartProductionResponse, Option<TimerUpdate>), Status> {
        let id = parse_player_id(ctx.subject_id()?)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Status::internal("系统时钟无效"))?
            .as_millis() as i64;
        let due = now + PRODUCTION_TIME_MS;
        let mut values = self.state.values.lock().await;
        if !values.contains_key(&id) && values.len() >= self.state.capacity {
            return Err(Status::resource_exhausted("示例存储容量已满"));
        }
        values.entry(id).or_default().production_due = Some(due);
        Ok((
            StartProductionResponse {},
            Some(TimerUpdate::Patch {
                upsert: vec![production_spec(due)],
                cancel: vec![],
            }),
        ))
    }

    #[tok::route]
    async fn query_guild(
        &self,
        ctx: LogicCtx,
        req: QueryGuildRequest,
    ) -> Result<QueryGuildResponse, Status> {
        let target =
            tok::infra::routing::route(self.directory.as_ref(), "guild", &req.guild_id.to_string())
                .map_err(|_| Status::unavailable("公会服务不可用"))?;
        let response = self
            .guild_client
            .call(
                &target,
                tok::execution::Request::from_parts(
                    ctx.execution().clone(),
                    (
                        tok::message::rpc::CallContext {
                            node_id: target.node_id.clone(),
                            service_name: target.service_name.clone(),
                            bid: Some(req.guild_id.to_string()),
                            request_id: ctx.call().request_id,
                        },
                        Payload {
                            message_id: GetGuildRequest::MESSAGE_ID,
                            body: GetGuildRequest {
                                guild_id: req.guild_id,
                            }
                            .encode_to_vec(),
                        },
                    ),
                    ctx.extensions().clone(),
                ),
            )
            .await?;
        let payload = response
            .output
            .payload
            .ok_or_else(|| Status::internal("公会回应缺少消息正文"))?;
        let body = GetGuildResponse::decode(payload.body.as_slice())
            .map_err(|_| Status::internal("公会回应解码失败"))?;
        Ok(QueryGuildResponse {
            guild_id: body.guild_id,
        })
    }
}

fn build_router(
    state: Arc<State>,
    directory: Arc<dyn ServiceDirectory>,
) -> Result<LogicRouter, tok::session::logic::rpc::Error> {
    let guild_client =
        tok::message::rpc::Client::new(Arc::new(Client::new(Duration::from_secs(2), 16)?));
    let mut router = Arc::new(PlayerRuntime {
        state: Arc::clone(&state),
        directory,
        guild_client,
    })
    .logic_router()?;

    let production = Arc::new(
        production::dispatcher()
            .map_err(|error| tok::session::logic::rpc::Error::Configuration(error.to_string()))?,
    );
    let timer_state = Arc::clone(&state);
    router.registry_mut().register_timer_service(
        ProductionFinished::MESSAGE_ID,
        tok::session::logic::rpc::tower::service_fn(
            move |request: tok::execution::Request<(CallContext, ProductionFinished)>| {
                let (execution, (context, _), extensions) = request.into_parts();
                let state = Arc::clone(&timer_state);
                let production = Arc::clone(&production);
                async move {
                    let id = call_player_id(&context)?;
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

    router
        .registry_mut()
        .register_event::<crate::events::AddValue, _>(move |request| {
            let context = request.input.state;
            let event = &request.input.event.payload;
            let state = Arc::clone(&state);
            Box::pin(async move {
                let id = call_player_id(context)?;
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

    Ok(router)
}

/// 统一实现 `tok::Service` 的玩家逻辑服务单元。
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
    fn declare(&self, decl: &mut ServiceDecl) {
        decl.logic_rpc();
    }

    fn setup<'a>(
        self: Arc<Self>,
        ctx: &'a mut ServiceContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let state = Arc::new(State::new(self.capacity)?);
            let router = build_router(state, ctx.directory())?;
            ctx.install_logic_rpc(router.into_service())?;
            Ok(())
        })
    }
}

/// 构造玩家逻辑处理表（供集成测试直接本地调用）。
pub fn handlers(
    state: Arc<State>,
    directory: Arc<dyn ServiceDirectory>,
) -> Result<HandlerRegistry, tok::session::logic::rpc::Error> {
    Ok(build_router(state, directory)?.into_registry())
}
