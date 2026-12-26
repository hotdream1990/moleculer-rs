//! `bench`: calls an action again and again and measures it.

use std::time::{Duration, Instant};

use moleculer_rs::{CallOptions, ServiceBroker, Value};

use crate::calls::wait_for_action;

const DEFAULT_WAIT: Duration = Duration::from_secs(5);
/// How long `bench` runs without `--num` or `--time`, as moleculer-repl.
pub const DEFAULT_SECONDS: f64 = 5.0;

/// What to call and for how long.
pub struct Plan {
    pub action: String,
    pub params: Value,
    pub meta: Option<serde_json::Map<String, Value>>,
    pub node: Option<String>,
    pub num: Option<u64>,
    pub time: Option<f64>,
}

pub async fn run(broker: &ServiceBroker, plan: Plan) -> Result<(), String> {
    wait_for_action(broker, &plan.action, DEFAULT_WAIT).await;
    let mut opts = CallOptions::default();
    opts.meta = plan.meta;
    opts.node_id = plan.node;
    let seconds = plan.time.or(plan.num.is_none().then_some(DEFAULT_SECONDS));
    let limit = seconds
        .map(|s| Duration::try_from_secs_f64(s).map_err(|_| format!("invalid --time {s}")))
        .transpose()?;
    let max = plan.num.unwrap_or(u64::MAX);
    let (mut done, mut errors) = (0u64, 0u64);
    let (mut total, mut min, mut worst) = (Duration::ZERO, Duration::MAX, Duration::ZERO);
    let start = Instant::now();
    while done < max && limit.is_none_or(|l| start.elapsed() < l) {
        let t = Instant::now();
        let call = broker.call_with(&plan.action, plan.params.clone(), opts.clone());
        errors += u64::from(call.await.is_err());
        let took = t.elapsed();
        (total, min, worst) = (total + took, min.min(took), worst.max(took));
        done += 1;
    }
    let secs = start.elapsed().as_secs_f64();
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    println!("Calls:   {done}");
    println!("Errors:  {errors}");
    println!("Rate:    {:.0} req/s", done as f64 / secs.max(f64::EPSILON));
    println!("Average: {:.3} ms", ms(total) / done.max(1) as f64);
    println!("Min:     {:.3} ms", if done == 0 { 0.0 } else { ms(min) });
    println!("Max:     {:.3} ms", ms(worst));
    match done > 0 && errors == done {
        true => Err(String::new()),
        false => Ok(()),
    }
}
