# Hooks and middlewares

## Hooks of a service

With `#[service]` the signatures are fixed:

```rust,ignore
#[service(name = "users")]
impl Users {
    #[started]
    async fn started(&self, _broker: ServiceBroker) -> Result<()> { Ok(()) }

    #[stopped]
    async fn stopped(&self, _broker: ServiceBroker) -> Result<()> { Ok(()) }

    #[before("*")] // a pattern of action names: "get|list", "*"
    async fn check(&self, ctx: Context) -> Result<Context> { Ok(ctx) }

    #[after("get")]
    async fn wrap(&self, _ctx: Context, res: Value) -> Result<Value> { Ok(json!({ "data": res })) }

    #[error("*")] // return Ok(value) to answer anyway
    async fn failed(&self, _ctx: Context, err: Error) -> Result<Value> { Err(err) }

    #[action(before = "owner_only", fallback = "none")]
    async fn get(&self, ctx: Context) -> Result<Value> { Ok(ctx.params.clone()) }

    async fn owner_only(&self, ctx: Context) -> Result<Context> { Ok(ctx) }

    async fn none(&self, _ctx: Context, _err: Error) -> Result<Value> { Ok(Value::Null) }
}
```

`before`, `after` and `error` also work on one action, as `#[action(after = "method")]`. A cache hit runs
neither the hooks nor the handler, so do not check permissions in a hook of a cached action.

Without the macro the same are methods of `Service`: `on_started`, `on_stopped`, `before`, `after`, `error`.

```rust,ignore
let users = Service::new("users")
    .before("*", |ctx| async move { Ok(ctx) })
    .on_started(|_broker| async move { Ok(()) });
```

## Middlewares

A middleware wraps every handler of the broker. Implement only the methods you need; each gets the next
step and returns a new one. Handlers are wrapped once, when services are created.

```rust,ignore
use std::{sync::Arc, time::Instant};
use moleculer_rs::{ActionDef, ActionHandler, CallHandler, CallRequest, Middleware};

struct Timing;

impl Middleware for Timing {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let name = action.name.clone();
        Arc::new(move |ctx| {
            let (next, name) = (next.clone(), name.clone());
            Box::pin(async move {
                let start = Instant::now();
                let res = next(ctx).await;
                println!("{name} took {:?}", start.elapsed());
                res
            })
        })
    }

    // Outgoing calls: change the request before it leaves.
    fn call(&self, next: CallHandler) -> CallHandler {
        Arc::new(move |mut req: CallRequest| {
            req.opts.caller.get_or_insert_with(|| "timing".into());
            next(req)
        })
    }
}

let broker = ServiceBroker::builder().middleware(Timing).build();
```

The trait also has `remote_action`, `local_event`, `emit`, `broadcast`, `broadcast_local` and hooks for the
start and stop of the broker and of each service. Later middlewares wrap earlier ones.
