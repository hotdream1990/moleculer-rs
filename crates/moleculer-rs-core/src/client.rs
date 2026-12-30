//! What the clients made by `#[service(client = ..)]` are built on.

use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};

use crate::{CallOptions, Context, Error, Result, ServiceBroker, param::reply};

/// Where a typed client calls from, and its options. `#[service(client = MathClient)]` wraps one;
/// it comes from a `&Context`, whose nested calls it makes, or a `&ServiceBroker`.
#[derive(Clone)]
pub struct ActionClient<'a> {
    from: Origin<'a>,
    opts: CallOptions,
}

#[derive(Clone, Copy)]
enum Origin<'a> {
    Context(&'a Context),
    Broker(&'a ServiceBroker),
}

impl<'a> From<&'a Context> for ActionClient<'a> {
    fn from(ctx: &'a Context) -> Self {
        Self {
            from: Origin::Context(ctx),
            opts: CallOptions::default(),
        }
    }
}

impl<'a> From<&'a ServiceBroker> for ActionClient<'a> {
    fn from(broker: &'a ServiceBroker) -> Self {
        Self {
            from: Origin::Broker(broker),
            opts: CallOptions::default(),
        }
    }
}

impl ActionClient<'_> {
    /// The options of every call that this client makes.
    pub fn with_options(mut self, opts: CallOptions) -> Self {
        self.opts = opts;
        self
    }

    #[doc(hidden)]
    pub async fn call<T: DeserializeOwned>(
        &self,
        action: &'static str,
        params: ClientParams,
    ) -> Result<T> {
        let (params, opts) = (params.0?, self.opts.clone());
        let res = match self.from {
            Origin::Context(ctx) => ctx.call_with(action, params, opts).await,
            Origin::Broker(broker) => broker.call_with(action, params, opts).await,
        };
        reply(action, res?)
    }
}

/// The params of a call as the generated methods build them.
#[doc(hidden)]
pub struct ClientParams(Result<Value>);

impl ClientParams {
    /// Params by name.
    pub fn named() -> Self {
        Self(Ok(Value::Object(Map::new())))
    }

    /// One value that is all the params.
    pub fn whole(params: impl Serialize) -> Self {
        Self(serde_json::to_value(params).map_err(Error::from))
    }

    pub fn value(params: impl Into<Value>) -> Self {
        Self(Ok(params.into()))
    }

    /// Adds a param. `None` is left out, as JSON does with `undefined`, so that the validator
    /// and the cache key of the action see a missing param.
    pub fn set(mut self, name: &'static str, value: impl Serialize) -> Self {
        if let Ok(Value::Object(params)) = &mut self.0 {
            match serde_json::to_value(value) {
                Ok(Value::Null) => {}
                Ok(value) => {
                    params.insert(name.to_owned(), value);
                }
                Err(err) => self.0 = Err(err.into()),
            }
        }
        self
    }
}
