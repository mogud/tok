use crate::Request;
use crate::{Context as ExecutionContext, StopReason};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::time::Timeout;
use tokio_util::sync::WaitForCancellationFutureOwned;
use tracing::{Instrument, instrument::Instrumented};

type Work<S, T> = Instrumented<Timeout<Dispatch<S, T>>>;

/// 共同执行结果；T 是完整成功值，E 是具体处理错误，不隐含 Response 包装。
pub type Result<T, E> = std::result::Result<T, Error<E>>;

/// 共同执行结果的失败部分：执行停止或具体处理错误。
///
/// 与 Request / Response 一起从 crate 根导出；E 保留路由、业务或适配层的具体失败。
/// 不包含上下文构造错误，不依赖 RPC Status，不承诺停止时回滚副作用。
#[derive(Debug, thiserror::Error)]
pub enum Error<E> {
    /// 原调用范围已取消或预算耗尽；已发生的副作用不回滚。
    #[error(transparent)]
    Stopped(#[from] StopReason),
    /// 内层 Service 就绪或处理失败，保留其具体错误类型。
    #[error("处理失败：{0}")]
    Inner(#[source] E),
}

impl<E> Error<E> {
    /// 转换具体处理错误，保持执行停止原因不变。
    pub fn map_inner<F>(self, map: impl FnOnce(E) -> F) -> Error<F> {
        match self {
            Self::Stopped(reason) => Error::Stopped(reason),
            Self::Inner(error) => Error::Inner(map(error)),
        }
    }
}
impl<E> Error<Error<E>> {
    /// 合并执行保护的两层错误；外层与内层停止均保持为同一个 Stopped。
    /// 对已符合执行契约的 Service 再安装 Layer 时，用此方法接续错误结构。
    pub fn flatten(self) -> Error<E> {
        match self {
            Self::Stopped(reason) => Error::Stopped(reason),
            Self::Inner(error) => error,
        }
    }
}

/// 为任意类型化调用增加原期限、取消及追踪约束，不增加业务重试或后台队列。
///
/// 每次调用克隆内层 Service；需要跨克隆共享的并发限额由内层 Layer 自行共享。
/// 内层就绪等待放在调用 future 内，计入上下文期限；外层始终就绪不代表内层就绪。
/// LoadShed 若需基于并发容量拒绝请求，容量限制须位于本层外侧、LoadShed 内侧；
/// 内层限流只能约束实际执行，不能限制等待该限流的调用数量。
/// 本 Layer 适配原始 Service 错误；已返回 `Error<E>` 的链再次加保护时，
/// 使用 ServiceExt::map_err(Error::flatten) 保持统一错误结构。
#[derive(Debug, Clone, Copy, Default)]
pub struct Layer;
impl<S> tower::Layer<S> for Layer {
    type Service = Service<S>;
    fn layer(&self, inner: S) -> Self::Service {
        Service { inner }
    }
}

/// Layer 包装后的调用入口；可处理包含非静态借用的输入。
#[derive(Debug, Clone)]
pub struct Service<S> {
    inner: S,
}
impl<S, T> tower::Service<Request<T>> for Service<S>
where
    S: tower::Service<Request<T>> + Clone,
{
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Call<S, T>;
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: Request<T>) -> Self::Future {
        Call::new(self.inner.clone(), request)
    }
}

/// 一次受预算和取消保护的调用；内部 future 保留输入的真实生命周期。
///
/// 不要求静态生命周期，因此不能把借用调用交给要求静态任务的 Buffer 或 spawn。
/// 丢弃本 future 会丢弃就绪/业务 future，但不承诺回滚已经发生的外部副作用。
pub struct Call<S, T>
where
    S: tower::Service<Request<T>>,
{
    context: ExecutionContext,
    work: Pin<Box<Work<S, T>>>,
    cancellation: Pin<Box<WaitForCancellationFutureOwned>>,
}
impl<S, T> Call<S, T>
where
    S: tower::Service<Request<T>>,
{
    /// 消费单次 Service，统一保护就绪等待、调用及结果接受；不要求 Service 可克隆。
    /// 请求与 Future 可以借用本地数据，不创建任务，不重新分配预算。
    pub fn new(service: S, request: Request<T>) -> Self {
        let context = request.context.clone();
        let cancellation = Box::pin(context.cancellation().cancelled_owned());
        let work = Box::pin(
            tokio::time::timeout_at(
                tokio::time::Instant::from_std(context.deadline()),
                Dispatch::new(service, request),
            )
            .instrument(context.span().clone()),
        );
        Self {
            context,
            work,
            cancellation,
        }
    }
}
impl<S, T> Future for Call<S, T>
where
    S: tower::Service<Request<T>>,
{
    type Output = Result<S::Response, S::Error>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Err(reason) = this.context.check() {
            return Poll::Ready(Err(reason.into()));
        }
        if this.cancellation.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(StopReason::Cancelled.into()));
        }
        match this.work.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                // 非协作式处理者可能一次 poll 超过预算，不能把迟到成功当成按时完成。
                if let Err(reason) = this.context.check() {
                    return Poll::Ready(Err(reason.into()));
                }
                Poll::Ready(match result {
                    Ok(result) => result,
                    Err(_) => Err(StopReason::DeadlineExceeded.into()),
                })
            }
        }
    }
}

// 在就绪与实际调用之间复查范围，避免迟到就绪或就绪期间取消仍触发业务副作用。
struct Dispatch<S: tower::Service<Request<T>>, T> {
    ready: Option<Box<(S, Request<T>)>>,
    running: Option<Pin<Box<S::Future>>>,
}
impl<S: tower::Service<Request<T>>, T> Dispatch<S, T> {
    fn new(service: S, request: Request<T>) -> Self {
        Self {
            ready: Some(Box::new((service, request))),
            running: None,
        }
    }
}
impl<S: tower::Service<Request<T>>, T> Future for Dispatch<S, T> {
    type Output = Result<S::Response, S::Error>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(ready) = this.ready.as_mut() {
            match ready.0.poll_ready(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    this.ready = None;
                    return Poll::Ready(Err(Error::Inner(error)));
                }
                Poll::Ready(Ok(())) => {}
            }
        }
        if let Some(ready) = this.ready.take() {
            let (mut service, request) = *ready;
            if let Err(reason) = request.context.check() {
                return Poll::Ready(Err(Error::Stopped(reason)));
            }
            this.running = Some(Box::pin(service.call(request)));
        }
        match this.running.as_mut() {
            Some(future) => future.as_mut().poll(cx).map_err(Error::Inner),
            // 两者均为空仅可能发生在就绪失败/停止已返回 Ready 后；再次 poll 违反 Future 契约。
            None => unreachable!("执行 Future 完成后不得再次轮询"),
        }
    }
}
