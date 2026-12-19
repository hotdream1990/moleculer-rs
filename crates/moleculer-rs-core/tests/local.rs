//! One broker, no transporter: actions, events, hooks, mixins, validation and lifecycle.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

use moleculer_rs_core::{Action, Context, Error, Event, Service, ServiceBroker, Value, json};

mod common;
use common::eventually;

type Log = Arc<Mutex<Vec<Value>>>;

fn recorder(log: &Log, name: &str) -> Event {
    let log = log.clone();
    Event::new(name, move |ctx: Context| {
        let log = log.clone();
        async move {
            log.lock().unwrap().push(ctx.params.clone());
            Ok(())
        }
    })
}

fn math() -> Service {
    Service::new("math")
        .action(Action::new("add", |ctx: Context| async move {
            Ok(ctx.params["a"].as_i64().unwrap_or(0) + ctx.params["b"].as_i64().unwrap_or(0))
        }))
        .action(Action::new("fail", |_ctx| async {
            Err::<Value, _>(Error::client("no", "NO"))
        }))
}

#[tokio::test]
async fn calls_and_events() {
    let log = Log::default();
    let broker = ServiceBroker::builder()
        .service(math().event(recorder(&log, "math.*")))
        .build();
    broker.start().await.unwrap();
    let sum = broker.call("math.add", json!({ "a": 2, "b": 3 })).await;
    assert_eq!(sum.unwrap(), json!(5));
    let err = broker.call("math.fail", json!({})).await.unwrap_err();
    assert_eq!((err.code, err.kind.as_str()), (400, "NO"));
    let missing = broker.call("math.nope", json!({})).await.unwrap_err();
    assert_eq!(missing.name, "ServiceNotFoundError");
    broker.emit("math.added", json!(1)).await.unwrap();
    broker.broadcast("math.done", json!(2)).await.unwrap();
    assert_eq!(*log.lock().unwrap(), vec![json!(1), json!(2)]);
    let all = broker.mcall([
        ("math.add", json!({ "a": 1, "b": 1 })),
        ("math.add", json!({ "a": 2, "b": 2 })),
    ]);
    assert_eq!(all.await.unwrap(), vec![json!(2), json!(4)]);
    let settled = broker
        .mcall_settled([("math.add", json!({})), ("math.fail", json!({}))])
        .await;
    assert!(settled[0].is_ok() && settled[1].is_err());
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn hooks_run_in_moleculer_order() {
    let order = Log::default();
    let step = |order: &Log, name: &'static str| {
        let order = order.clone();
        move |ctx: Context| {
            order.lock().unwrap().push(json!(name));
            async move { Ok(ctx) }
        }
    };
    let after = |order: &Log, name: &'static str| {
        let order = order.clone();
        move |_ctx: Context, res: Value| {
            order.lock().unwrap().push(json!(name));
            async move { Ok(json!(res.as_i64().unwrap_or(0) + 1)) }
        }
    };
    let svc = math()
        .before("add|sub", step(&order, "before add"))
        .before("*", step(&order, "before all"))
        .after("*", after(&order, "after all"))
        .after("add", after(&order, "after add"))
        .error(
            "fail",
            |_ctx, err: Error| async move { Ok(json!(err.message)) },
        );
    let broker = ServiceBroker::builder().service(svc).build();
    broker.start().await.unwrap();
    assert_eq!(
        broker
            .call("math.add", json!({ "a": 1, "b": 1 }))
            .await
            .unwrap(),
        json!(4)
    );
    let expected = ["before all", "before add", "after add", "after all"].map(|s| json!(s));
    assert_eq!(*order.lock().unwrap(), expected);
    assert_eq!(
        broker.call("math.fail", json!({})).await.unwrap(),
        json!("no")
    );
}

#[tokio::test]
async fn mixins_merge_like_moleculer() {
    let log = Log::default();
    let mixin = Service::new("base")
        .settings(
            json!({ "a": 1, "nested": { "x": 1, "y": 1 }, "key": "k", "$secureSettings": ["key"] }),
        )
        .action(Action::new("add", |_ctx| async { Ok(0) }))
        .action(Action::new("hello", |_ctx| async { Ok("hi") }))
        .event(recorder(&log, "tick"));
    let svc = math()
        .settings(json!({ "a": 2, "nested": { "y": 2 } }))
        .event(recorder(&log, "tick"))
        .mixin(mixin);
    let broker = ServiceBroker::builder().service(svc).build();
    broker.start().await.unwrap();
    assert_eq!(
        broker
            .call("math.add", json!({ "a": 1, "b": 1 }))
            .await
            .unwrap(),
        json!(2)
    );
    assert_eq!(
        broker.call("math.hello", json!({})).await.unwrap(),
        json!("hi")
    );
    broker.emit("tick", json!(1)).await.unwrap();
    assert_eq!(log.lock().unwrap().len(), 2, "both event handlers run");
    let list = broker
        .call("$node.services", json!({ "skipInternal": true }))
        .await
        .unwrap();
    assert_eq!(
        list[0]["settings"],
        json!({ "a": 2, "nested": { "x": 1, "y": 2 } })
    );
}

#[tokio::test]
async fn params_are_validated() {
    let schema = json!({ "name": "string|min:2", "age": { "type": "number", "convert": true, "optional": true } });
    let svc = Service::new("users")
        .action(Action::new("create", |ctx: Context| async move { Ok(ctx.params) }).params(schema));
    let broker = ServiceBroker::builder().service(svc).build();
    broker.start().await.unwrap();
    let ok = broker
        .call("users.create", json!({ "name": "Ann", "age": "7" }))
        .await;
    // `7`, as JS sends it: a whole number from a converted string stays an integer.
    assert_eq!(ok.unwrap(), json!({ "name": "Ann", "age": 7 }));
    let err = broker
        .call("users.create", json!({ "age": "x" }))
        .await
        .unwrap_err();
    assert_eq!((err.code, err.kind.as_str()), (422, "VALIDATION_ERROR"));
    let data = err.data.clone().unwrap();
    let mut kinds: Vec<_> = data
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["type"].to_string())
        .collect();
    kinds.sort();
    assert_eq!(kinds, ["\"number\"", "\"required\""]);
}

#[tokio::test]
async fn dependencies_and_internal_events() {
    let log = Log::default();
    let watcher = Service::new("watcher")
        .dependencies(["math"])
        .event(recorder(&log, "$broker.started"))
        .event(recorder(&log, "$services.changed"));
    let broker = ServiceBroker::builder()
        .service(watcher)
        .service(math().on_started(|_b| async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(())
        }))
        .build();
    broker.start().await.unwrap();
    assert_eq!(
        *log.lock().unwrap(),
        vec![json!({ "localService": true }), Value::Null]
    );
    let health = broker.call("$node.health", json!({})).await.unwrap();
    assert!(health["cpu"]["cores"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn debounce_throttle_and_graceful_stop() {
    let (debounced, throttled) = (Log::default(), Log::default());
    let running = Arc::new(AtomicBool::new(false));
    let flag = running.clone();
    let svc = Service::new("ticks")
        .event(recorder(&debounced, "d").debounce(Duration::from_millis(30)))
        .event(recorder(&throttled, "t").throttle(Duration::from_secs(10)))
        .action(Action::new("slow", move |_ctx| {
            let flag = flag.clone();
            async move {
                flag.store(true, SeqCst);
                tokio::time::sleep(Duration::from_millis(150)).await;
                Ok("done")
            }
        }));
    let broker = ServiceBroker::builder()
        .tracking(Duration::from_secs(2))
        .service(svc)
        .build();
    broker.start().await.unwrap();
    for i in 0..5 {
        broker.emit("d", json!(i)).await.unwrap();
        broker.emit("t", json!(i)).await.unwrap();
    }
    eventually("the debounced event", || async {
        !debounced.lock().unwrap().is_empty()
    })
    .await;
    // Once only, after the last of the five.
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(*debounced.lock().unwrap(), vec![json!(4)]);
    assert_eq!(*throttled.lock().unwrap(), vec![json!(0)]);
    let b = broker.clone();
    let slow = tokio::spawn(async move { b.call("ticks.slow", json!({})).await });
    eventually("the request is running", || async { running.load(SeqCst) }).await;
    broker.stop().await.unwrap();
    assert!(slow.is_finished(), "stop waits for running requests");
    assert_eq!(slow.await.unwrap().unwrap(), json!("done"));
}
