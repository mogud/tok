//! 本地开发环境下比较直接调用和一至三层共同执行保护的相对开销。
use std::{
    hint::black_box,
    time::{Duration, Instant},
};
use tok_core::Identity;
use tok_execution::{Context, Error, Request};
use tokio_util::sync::CancellationToken;
use tower::{Layer, ServiceExt, service_fn};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let context = Context::new(
        Identity {
            node_id: "bench".into(),
            service_name: "bench".into(),
        },
        "bench",
        Duration::from_secs(120),
        CancellationToken::new(),
    )
    .unwrap();
    let handler = service_fn(|request: Request<u64>| async move {
        Ok::<_, std::convert::Infallible>(black_box(request.input))
    });
    let one = tok_execution::Layer.layer(handler);
    let two = tok_execution::Layer
        .layer(one.clone())
        .map_err(Error::flatten);
    let three = tok_execution::Layer
        .layer(two.clone())
        .map_err(Error::flatten);
    let rounds = 50_000;
    for (name, elapsed) in [
        ("direct", measure(rounds, &context, handler).await),
        ("call", measure_call(rounds, &context, handler).await),
        ("one", measure(rounds, &context, one).await),
        ("two", measure(rounds, &context, two).await),
        ("three", measure(rounds, &context, three).await),
    ] {
        println!(
            "{name}: {:.0} ns/call ({rounds} calls)",
            elapsed.as_nanos() as f64 / f64::from(rounds)
        );
    }
}

async fn measure_call<S>(rounds: u32, context: &Context, service: S) -> Duration
where
    S: tower::Service<Request<u64>, Response = u64> + Clone,
    S::Error: std::fmt::Debug,
{
    let start = Instant::now();
    for value in 0..rounds {
        let request = Request::new(context.clone(), u64::from(value));
        black_box(
            tok_execution::Call::new(service.clone(), request)
                .await
                .unwrap(),
        );
    }
    start.elapsed()
}

async fn measure<S>(rounds: u32, context: &Context, service: S) -> Duration
where
    S: tower::Service<Request<u64>, Response = u64> + Clone,
    S::Error: std::fmt::Debug,
{
    let start = Instant::now();
    for value in 0..rounds {
        let request = Request::new(context.clone(), u64::from(value));
        black_box(service.clone().oneshot(request).await.unwrap());
    }
    start.elapsed()
}
