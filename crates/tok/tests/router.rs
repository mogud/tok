//! `tok::router` 与 `#[tok::public_service]` / `#[tok::logic_service]` 自动路由注册集成测试。

use prost::Message;
use std::{sync::Arc, time::Duration};
use tok::{
    LogicCtx, PublicCtx, RpcRequest,
    core::Identity,
    execution::{Context, Request},
    grpc::tonic::Status,
    message::rpc::{CallContext as PublicCallContext, protocol::internal::v1::Payload},
    session::{
        SessionIdentity, TimerSpec, TimerUpdate,
        logic::rpc::{CallContext as LogicCallContext, Input, Output},
    },
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[derive(Clone, PartialEq, Message)]
struct PingReq {
    #[prost(string, tag = "1")]
    text: String,
}

#[derive(Clone, PartialEq, Message)]
struct PingResp {
    #[prost(string, tag = "1")]
    reply: String,
}

impl RpcRequest for PingReq {
    const REQUEST_ID: u32 = 101;
    type Response = PingResp;
    const RESPONSE_ID: u32 = 102;
}

#[derive(Clone, PartialEq, Message)]
struct TimerReq {
    #[prost(int64, tag = "1")]
    due_at_ms: i64,
}

#[derive(Clone, PartialEq, Message)]
struct TimerResp {
    #[prost(bool, tag = "1")]
    scheduled: bool,
}

impl RpcRequest for TimerReq {
    const REQUEST_ID: u32 = 201;
    type Response = TimerResp;
    const RESPONSE_ID: u32 = 202;
}

struct DemoPublic {
    prefix: String,
}

#[tok::public_service]
impl DemoPublic {
    #[tok::route]
    fn ping(&self, ctx: PublicCtx, req: PingReq) -> Result<PingResp, Status> {
        let bid = ctx.require_bid()?;
        Ok(PingResp {
            reply: format!("{}:{bid}:{}", self.prefix, req.text),
        })
    }
}

struct DemoLogic {
    tag: String,
}

#[tok::logic_service]
impl DemoLogic {
    #[tok::route]
    async fn ping(&self, ctx: LogicCtx, req: PingReq) -> Result<PingResp, Status> {
        tokio::task::yield_now().await;
        let subject = ctx.subject_id()?;
        Ok(PingResp {
            reply: format!("{}:{subject}:{}", self.tag, req.text),
        })
    }

    #[tok::route(timers)]
    fn schedule(
        &self,
        _ctx: LogicCtx,
        req: TimerReq,
    ) -> Result<(TimerResp, Option<TimerUpdate>), Status> {
        let update = TimerUpdate::Patch {
            upsert: vec![TimerSpec {
                timer_id: "t1".into(),
                message_id: 999,
                body: Vec::new(),
                due_at_ms: req.due_at_ms,
                interval_ms: None,
            }],
            cancel: Vec::new(),
        };
        Ok((TimerResp { scheduled: true }, Some(update)))
    }
}

fn test_context(op: &str) -> Context {
    Context::new(
        Identity {
            node_id: "n1".into(),
            service_name: "svc".into(),
        },
        op,
        Duration::from_secs(2),
        CancellationToken::new(),
    )
    .unwrap()
}

#[tokio::test]
async fn public_service_macro_auto_routes_by_request_type() {
    let svc = Arc::new(DemoPublic {
        prefix: "pub".into(),
    })
    .public_router()
    .unwrap()
    .into_service();

    let payload = Payload {
        message_id: PingReq::REQUEST_ID,
        body: PingReq {
            text: "hello".into(),
        }
        .encode_to_vec(),
    };
    let call = PublicCallContext {
        node_id: "n1".into(),
        service_name: "svc".into(),
        request_id: 1,
        bid: Some("g42".into()),
    };
    let resp = svc
        .oneshot(Request::new(test_context("public.ping"), (call, payload)))
        .await
        .unwrap();
    let out = resp.output.payload.unwrap();
    assert_eq!(out.message_id, PingReq::RESPONSE_ID);
    let decoded = PingResp::decode(out.body.as_slice()).unwrap();
    assert_eq!(decoded.reply, "pub:g42:hello");
}

#[tokio::test]
async fn logic_service_macro_auto_routes_normal_and_timer_handlers() {
    let svc = Arc::new(DemoLogic { tag: "log".into() })
        .logic_router()
        .unwrap()
        .into_service();

    let call = LogicCallContext {
        node_id: "n1".into(),
        service_name: "svc".into(),
        bid: Some("u7".into()),
        request_id: 1,
        session: Some(SessionIdentity {
            subject_id: "u7".into(),
            session_id: "s1".into(),
            epoch: 1,
        }),
        timer: None,
    };

    // 普通路由（async fn）
    let req1 = Request::new(
        test_context("logic.ping"),
        Input::Message(
            call.clone(),
            Payload {
                message_id: PingReq::REQUEST_ID,
                body: PingReq {
                    text: "world".into(),
                }
                .encode_to_vec(),
            },
        ),
    );
    let resp1 = svc.clone().oneshot(req1).await.unwrap();
    let Output::Message(call_resp) = resp1.output else {
        panic!("应返回 Message 输出");
    };
    let out = call_resp.payload.unwrap();
    assert_eq!(out.message_id, PingReq::RESPONSE_ID);
    assert_eq!(
        PingResp::decode(out.body.as_slice()).unwrap().reply,
        "log:u7:world"
    );

    // 带 timer 更新的路由（sync fn）
    let req2 = Request::new(
        test_context("logic.schedule"),
        Input::Message(
            call,
            Payload {
                message_id: TimerReq::REQUEST_ID,
                body: TimerReq { due_at_ms: 12345 }.encode_to_vec(),
            },
        ),
    );
    let resp2 = svc.oneshot(req2).await.unwrap();
    let Output::Message(call_resp) = resp2.output else {
        panic!("应返回 Message 输出");
    };
    let out = call_resp.payload.unwrap();
    assert_eq!(out.message_id, TimerReq::RESPONSE_ID);
    assert!(TimerResp::decode(out.body.as_slice()).unwrap().scheduled);
    let timers = call_resp.timers.unwrap();
    assert!(timers.update.is_some());
}
