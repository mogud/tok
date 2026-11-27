//! 测试专用的借用式处理器适配；生产入口直接安装 Tower Service。
use std::{future::Future, pin::Pin, sync::Arc};
use tok_execution::{Request, Response};
use tok_session::{
    Result,
    logic::{self, EventInput, Input, Output, Reply, RequestInput, TimerInput},
};

pub type Task<'a> = Pin<Box<dyn Future<Output = Result<Response<Reply>>> + Send + 'a>>;
pub type EventTask<'a> =
    Pin<Box<dyn Future<Output = Result<Response<Option<tok_session::TimerUpdate>>>> + Send + 'a>>;

pub trait Executor: Send + Sync + 'static {
    fn execute_request(&self, request: Request<RequestInput>) -> Task<'_>;
    fn execute_event(&self, _: Request<EventInput>) -> EventTask<'_> {
        Box::pin(async { Err(tok_session::ErrorCode::UnknownMessage.into()) })
    }
    fn execute_timer(&self, _: Request<TimerInput>) -> Task<'_> {
        Box::pin(async { Err(tok_session::ErrorCode::UnknownMessage.into()) })
    }
}

pub fn pipeline<E: Executor>(executor: Arc<E>) -> logic::Pipeline {
    logic::Pipeline::from_service(tower::service_fn(move |request: Request<Input>| {
        let executor = Arc::clone(&executor);
        async move {
            let (context, input, extensions) = request.into_parts();
            match input {
                Input::Request(input) => executor
                    .execute_request(Request::from_parts(context, input, extensions))
                    .await
                    .map(|r: Response<Reply>| r.map(Output::Request)),
                Input::Event(input) => executor
                    .execute_event(Request::from_parts(context, input, extensions))
                    .await
                    .map(|r| r.map(Output::Event)),
                Input::Timer(input) => executor
                    .execute_timer(Request::from_parts(context, input, extensions))
                    .await
                    .map(|r| {
                        r.map(|reply| {
                            Output::Timer(logic::TimerReply {
                                timers: reply.timers,
                                error_code: reply.response.and_then(|response| {
                                    std::num::NonZeroU32::new(response.error_code)
                                }),
                            })
                        })
                    }),
            }
        }
    }))
}
