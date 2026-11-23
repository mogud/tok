//! 验证入口限流与执行保护的顺序，以及等待中的调用仍受原 Context 约束。
use std::{sync::Arc, time::Duration};
use tok_core::Identity;
use tok_execution::{Context, Request};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use tower::{Layer, ServiceBuilder, ServiceExt, service_fn};

fn request(budget: Duration, stop: CancellationToken) -> Request<()> {
    Request::new(
        Context::new(
            Identity {
                node_id: "node".into(),
                service_name: "service".into(),
            },
            "test",
            budget,
            stop,
        )
        .unwrap(),
        (),
    )
}

#[tokio::test]
async fn entrance_limit_sheds_while_inner_limit_waits_with_original_context() {
    let started = Arc::new(Notify::new());
    let permits = Arc::new(Semaphore::new(0));
    let handler = service_fn({
        let started = Arc::clone(&started);
        let permits = Arc::clone(&permits);
        move |_: Request<()>| {
            let started = Arc::clone(&started);
            let permits = Arc::clone(&permits);
            async move {
                started.notify_one();
                let permit = permits.acquire().await.unwrap();
                permit.forget();
                Ok::<_, std::convert::Infallible>(())
            }
        }
    });

    // 内层容量已满，但执行层对外立即就绪，外层 LoadShed 看不到该状态。
    let inner_limit = ServiceBuilder::new()
        .concurrency_limit(1)
        .service(handler.clone());
    let chain = ServiceBuilder::new()
        .load_shed()
        .service(tok_execution::Layer.layer(inner_limit));
    let first = tokio::spawn(
        chain
            .clone()
            .oneshot(request(Duration::from_secs(2), CancellationToken::new())),
    );
    started.notified().await;
    let stop = CancellationToken::new();
    let waiting = tokio::spawn(
        chain
            .clone()
            .oneshot(request(Duration::from_secs(2), stop.clone())),
    );
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    stop.cancel();
    assert!(waiting.await.unwrap().is_err());
    let expired = chain
        .oneshot(request(Duration::from_millis(20), CancellationToken::new()))
        .await;
    assert!(expired.is_err());
    permits.add_permits(1);
    first.await.unwrap().unwrap();

    // 容量限制放在执行层外，LoadShed 能观察到它的就绪状态。
    let chain = ServiceBuilder::new()
        .load_shed()
        .concurrency_limit(1)
        .service(tok_execution::Layer.layer(handler));
    let first = tokio::spawn(
        chain
            .clone()
            .oneshot(request(Duration::from_secs(2), CancellationToken::new())),
    );
    started.notified().await;
    let second = chain
        .oneshot(request(Duration::from_secs(2), CancellationToken::new()))
        .await;
    assert!(
        second
            .unwrap_err()
            .is::<tower::load_shed::error::Overloaded>()
    );
    permits.add_permits(1);
    first.await.unwrap().unwrap();
}
