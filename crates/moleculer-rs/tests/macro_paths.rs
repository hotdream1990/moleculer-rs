//! The code of `#[service]` names items of this crate by path (`::moleculer_rs::Context`), so
//! the macros crate works only through this one and is released together with it. This test
//! keeps the two in step: a service that uses each kind of attribute must compile, and every
//! path that the macros crate writes must be on the list of what this crate exports.
#![cfg(feature = "macros")]

use moleculer_rs::{Context, Error, Result, Service, Value, json, service};

// Fails to compile when this crate stops exporting one of them.
#[allow(unused_imports)]
use moleculer_rs::{
    Action, CacheOptions, Event, HandlerTracing, Reply, ReplyValue, Visibility, serde_json,
};

/// The names after `::moleculer_rs::` in the source of the macros crate.
const EXPORTED: &[&str] = &[
    "Action",
    "CacheOptions",
    "Context",
    "Error",
    "Event",
    "HandlerTracing",
    "Reply",
    "ReplyValue",
    "Service",
    "Value",
    "Visibility",
    "serde_json",
];

struct All;

#[service(name = "all", version = 1)]
impl All {
    #[action(
        params = r#"{ "id": "number" }"#,
        visibility = "public",
        cache(keys = ["id"], ttl = 5),
        timeout = 1000,
        tracing = false,
        fallback = "down",
        before = "pre",
        after = "post",
        error = "failed"
    )]
    async fn act(&self, _ctx: Context) -> Result<Value> {
        Ok(json!(1))
    }

    async fn down(&self, _ctx: Context, _err: Error) -> Result<Value> {
        Ok(json!(0))
    }

    async fn pre(&self, ctx: Context) -> Result<Context> {
        Ok(ctx)
    }

    async fn post(&self, _ctx: Context, res: Value) -> Result<Value> {
        Ok(res)
    }

    async fn failed(&self, _ctx: Context, err: Error) -> Result<Value> {
        Err(err)
    }

    #[event("all.changed", params = r#"{ "id": "number" }"#, tracing = false)]
    async fn changed(&self, _ctx: Context) -> Result<()> {
        Ok(())
    }

    #[before("*")]
    async fn before_all(&self, ctx: Context) -> Result<Context> {
        Ok(ctx)
    }

    #[after("*")]
    async fn after_all(&self, _ctx: Context, res: Value) -> Result<Value> {
        Ok(res)
    }

    #[error("*")]
    async fn error_all(&self, _ctx: Context, err: Error) -> Result<Value> {
        Err(err)
    }
}

#[test]
fn a_service_with_every_kind_of_attribute_builds() {
    let service = Service::from(All);
    assert_eq!(service.full_name(), "v1.all");
}

#[test]
fn every_path_the_macros_write_is_exported() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../moleculer-rs-macros/src");
    // A package of this crate has no sibling source to read.
    let Ok(files) = std::fs::read_dir(dir) else {
        return;
    };
    let mut seen = 0;
    for file in files {
        let text = std::fs::read_to_string(file.unwrap().path()).unwrap();
        for piece in text.split("::moleculer_rs::").skip(1) {
            let name: String = piece
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            assert!(
                EXPORTED.contains(&name.as_str()),
                "the macros crate writes `::moleculer_rs::{name}`: export it from the facade and add it to EXPORTED"
            );
            seen += 1;
        }
    }
    assert!(
        seen > 10,
        "found only {seen} paths, did the macros change shape?"
    );
}
