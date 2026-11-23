//! 调用完成和本地丢弃分别计数，且每次调用只记录一次。
use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use std::{
    collections::HashMap,
    future::{Future, pending, ready},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context as TaskContext, Poll, Waker},
    time::Duration,
};
use tok_core::{Identity, ServiceDescriptor};
use tok_execution::{Context, Request};
use tok_grpc::{Client, PreparedCall, Server, client::Call};
use tokio_util::sync::CancellationToken;
use tower::{Layer, Service, service_fn};

#[derive(Default)]
struct Captured {
    counters: Mutex<HashMap<String, Arc<AtomicU64>>>,
    histograms: Mutex<HashMap<String, Arc<Samples>>>,
}
#[derive(Default)]
struct Samples(AtomicU64);
impl HistogramFn for Samples {
    fn record(&self, _: f64) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl Recorder for Captured {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        let result = key
            .labels()
            .find(|label| label.key() == "result")
            .map_or("", |label| label.value());
        let name = format!("{}:{result}", key.name());
        Counter::from_arc(Arc::clone(
            self.counters.lock().unwrap().entry(name).or_default(),
        ))
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::clone(
            self.histograms
                .lock()
                .unwrap()
                .entry(key.name().into())
                .or_default(),
        ))
    }
}
fn context() -> Context {
    Context::new(
        Identity {
            node_id: "node".into(),
            service_name: "service".into(),
        },
        "test",
        Duration::from_secs(5),
        CancellationToken::new(),
    )
    .unwrap()
}
fn poll_once<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut TaskContext::from_waker(Waker::noop()))
}

#[tokio::test]
async fn completed_failed_and_dropped_calls_are_recorded_once() {
    let recorder = Captured::default();
    metrics::with_local_recorder(&recorder, || {
        let server = Server::new(Identity {
            node_id: "node".into(),
            service_name: "service".into(),
        })
        .unwrap();
        for mode in 0..3 {
            let handler = service_fn(move |_: Request<()>| async move {
                if mode == 2 {
                    pending::<()>().await;
                }
                if mode == 1 {
                    return Err(tonic::Status::internal("failed"));
                }
                Ok(())
            });
            let mut service = server.layer().layer(handler);
            let mut call = Box::pin(service.call(Request::new(context(), ())));
            match mode {
                0 => assert!(matches!(poll_once(call.as_mut()), Poll::Ready(Ok(())))),
                1 => assert!(matches!(poll_once(call.as_mut()), Poll::Ready(Err(_)))),
                _ => assert!(poll_once(call.as_mut()).is_pending()),
            }
            drop(call);
        }

        let client = Client::new(Duration::from_secs(5), 1).unwrap();
        let target = ServiceDescriptor {
            node_id: "node".into(),
            service_name: "service".into(),
            protocol: "grpc".into(),
            address: "127.0.0.1:12345".parse().unwrap(),
        };
        for mode in 0..3 {
            let handler = service_fn(move |_: Request<PreparedCall<()>>| {
                if mode == 2 {
                    return Box::pin(pending())
                        as std::pin::Pin<Box<dyn Future<Output = Result<(), tonic::Status>>>>;
                }
                Box::pin(ready(if mode == 1 {
                    Err(tonic::Status::internal("failed"))
                } else {
                    Ok(())
                }))
            });
            let mut service = client.layer().layer(handler);
            let input = Call {
                target: target.clone(),
                request: tonic::Request::new(()),
            };
            let mut call = Box::pin(service.call(Request::new(context(), input)));
            match mode {
                0 => assert!(matches!(poll_once(call.as_mut()), Poll::Ready(Ok(())))),
                1 => assert!(matches!(poll_once(call.as_mut()), Poll::Ready(Err(_)))),
                _ => assert!(poll_once(call.as_mut()).is_pending()),
            }
            drop(call);
        }
    });
    let counters = recorder.counters.lock().unwrap();
    for side in ["client", "server"] {
        for result in ["ok", "error", "dropped"] {
            assert_eq!(
                counters[&format!("tok_grpc_{side}_calls_total:{result}")].load(Ordering::SeqCst),
                1
            );
        }
        assert_eq!(
            recorder.histograms.lock().unwrap()[&format!("tok_grpc_{side}_duration_seconds")]
                .0
                .load(Ordering::SeqCst),
            3
        );
    }
}
