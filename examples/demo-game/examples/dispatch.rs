//! 直接本地调用与 RPC 服务共用的公会消息自动路由表，不启动网络或后台服务。
#![deny(clippy::unwrap_used, clippy::expect_used)]

use demo_game::{
    guild,
    protocol::{
        GameMessage,
        v1::{GetGuildRequest, GetGuildResponse},
    },
};
use prost::Message as _;
use std::{sync::Arc, time::Duration};
use tok::{
    core::Identity,
    execution::{Context, Request},
    lifecycle::task::BoxError,
    message::rpc::{CallContext, protocol::internal::v1::Payload},
};
use tokio_util::sync::CancellationToken;
use tower::{ServiceBuilder, ServiceExt as _};

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let router = Arc::new(guild::Service).public_router()?.into_service();
    let context = Context::new(
        Identity {
            node_id: "local".into(),
            service_name: "guild".into(),
        },
        "guild.get",
        Duration::from_secs(1),
        CancellationToken::new(),
    )?;
    // 公共策略包住整个自动路由表，无需启动网络即可直接本地测试调用。
    let service = ServiceBuilder::new()
        .map_request(|request: Request<(CallContext, Payload)>| {
            assert_eq!(request.context.service().service_name, "guild");
            request
        })
        .service(router);
    let call = CallContext {
        node_id: "local".into(),
        service_name: "guild".into(),
        request_id: 1,
        bid: Some("42".into()),
    };
    let reply = service
        .oneshot(Request::new(
            context,
            (
                call,
                Payload {
                    message_id: GetGuildRequest::MESSAGE_ID,
                    body: GetGuildRequest { guild_id: 42 }.encode_to_vec(),
                },
            ),
        ))
        .await?;
    let payload = reply
        .output
        .payload
        .ok_or_else(|| std::io::Error::other("缺少公会回应正文"))?;
    assert_eq!(payload.message_id, GetGuildResponse::MESSAGE_ID);
    assert_eq!(
        GetGuildResponse::decode(payload.body.as_slice())?.guild_id,
        42
    );
    println!("本地公会自动路由分发验证通过；处理链与 RPC 公会入口共用");
    Ok(())
}
