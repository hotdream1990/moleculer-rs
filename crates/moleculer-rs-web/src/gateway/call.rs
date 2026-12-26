// Ported from moleculer-web src/index.js `aliasHandler` and `callAction`: the checks and hooks
// before the call, the call itself and the response.

use std::sync::Arc;

use hyper::HeaderMap;
use moleculer_rs_core::{Context, Error, Map, Stream, Value, Visibility};

use super::{Gateway, Target};
use crate::{
    alias::AliasKind,
    errors::{call_error, plain_error},
    hooks::{self, Ended},
    list_aliases::describes_system,
    multipart::{self, Upload},
    pattern::{Mask, any_match},
    rate_limit::hit_all,
    request::log_lazy,
    response::{Reply, Resp, Schema, response},
    router::Route,
    settings::{MiddlewareCall, Request},
    upload,
};

impl Gateway {
    /// Checks the action, runs the hooks and calls it; the answer.
    pub(super) async fn call(
        &self,
        ctx: &Context,
        route: &Route,
        mut req: Request,
        params: Map<String, Value>,
        target: Target<'_>,
        out: &mut HeaderMap,
    ) -> Result<Resp, Error> {
        let Target {
            action,
            alias,
            head,
            body,
            deadline,
            wants,
        } = target;
        let defined = alias.is_some();
        let handler = alias.and_then(|a| a.handler.as_ref());
        // Function aliases have no action to check.
        let blocked = |masks: &Option<Vec<Mask>>, want: bool| {
            !action.is_empty() && masks.as_ref().is_some_and(|m| any_match(m, action) == want)
        };
        let hidden = !defined && describes_system(action);
        if hidden || blocked(&route.whitelist, false) || blocked(&route.blacklist, true) {
            return Err(Error::service_not_found(action, None));
        }
        hit_all(
            route.limiters.iter().filter(|l| !l.after_auth()),
            ctx,
            &req,
            out,
        )
        .await?;
        // An action that is unknown or not published is not found, before any hook runs; a
        // custom property may shape the response.
        let mut schema = Schema::default();
        if handler.is_none() && !action.is_empty() {
            let found = ctx.broker.with_action(action, |d| {
                (
                    d.visibility,
                    Schema::of(&d.props),
                    wants.then(|| d.props.clone()),
                )
            });
            let Some((visibility, own, props)) = found else {
                let node = route
                    .call_options
                    .as_ref()
                    .and_then(|o| o.node_id.as_deref());
                return Err(call_error(
                    Error::service_not_found(action, node),
                    action,
                    defined,
                ));
            };
            if visibility != Visibility::Published {
                return Err(Error::service_not_found(action, None));
            }
            schema = own;
            req.action_props = props.unwrap_or_default();
        }
        let mut req = Arc::new(req);
        let mut params = Value::Object(params);
        if let Some(before) = &route.before {
            params = before(ctx.clone(), req.clone(), params).await?;
        }
        if let Some(authenticate) = &route.authenticate {
            let user = authenticate(ctx.clone(), req.clone()).await?;
            ctx.meta.insert("user", user.unwrap_or(Value::Null));
        }
        if let Some(authorize) = &route.authorize {
            authorize(ctx.clone(), req.clone()).await?;
        }
        // The limits keyed on the user or the tenant, which `authenticate` has just set.
        hit_all(
            route.limiters.iter().filter(|l| l.after_auth()),
            ctx,
            &req,
            out,
        )
        .await?;
        // The hooks of an alias with an array of middlewares.
        if let Some(alias) = alias.filter(|a| !a.hooks.is_empty()) {
            let mut seen = (*req).clone();
            seen.params = params.clone();
            let call = MiddlewareCall {
                ctx: ctx.clone(),
                body: seen.body.clone(),
                req: seen,
                response_headers: out.clone(),
            };
            match hooks::run(&alias.hooks, call, out).await? {
                Ended::Answered(resp) => return Ok(resp),
                Ended::Next(next) => {
                    let next = *next;
                    *out = next.response_headers;
                    params = next.req.params.clone();
                    req = Arc::new(next.req);
                }
            }
        }
        if route.logging {
            if handler.is_some() || !action.is_empty() {
                log_lazy(self.settings.log_request, || match alias {
                    Some(alias) if handler.is_some() => {
                        format!("   Call custom function in '{}' alias", alias.describe())
                    }
                    _ => format!("   Call '{action}' action"),
                });
            }
            if !action.is_empty() {
                log_lazy(self.settings.log_request_params, || {
                    format!("   Params: {params}")
                });
            }
        }
        let opts = route.call_options.clone().unwrap_or_default();
        let kind = alias.map_or(AliasKind::Call, |a| a.kind);
        let result: Result<(Value, Option<Stream>), Error> = match (handler, kind, params) {
            (Some(run), _, params) => run(ctx.clone(), req.clone(), params)
                .await
                .map(|v| (v, None)),
            (None, AliasKind::Multipart, Value::Object(map)) => {
                let up = Upload {
                    ctx,
                    action,
                    defined,
                    params: &map,
                    opts: &opts,
                    config: alias
                        .and_then(|a| a.busboy.as_ref())
                        .unwrap_or(&route.busboy),
                };
                multipart::handle(up, &req.headers, body, deadline)
                    .await
                    .map(|v| (v, None))
            }
            (None, AliasKind::Multipart, _) => {
                Err(plain_error("Multipart params must be an object"))
            }
            (None, AliasKind::Stream, params) => {
                upload::call_stream(ctx, action, params, opts, body, deadline).await
            }
            (None, AliasKind::Call, params) => ctx.call_with_stream(action, params, opts).await,
        };
        let (mut data, stream) = result.map_err(|err| call_error(err, action, defined))?;
        if let (Some(after), None, None) = (&route.after, handler, &stream) {
            data = after(ctx.clone(), req.clone(), data).await?;
        }
        if route.logging {
            log_lazy(self.settings.log_response_data, || {
                format!("  Data: {data}")
            });
        }
        let reply = Reply {
            head,
            etag: &route.etag,
            req: &req.headers,
            schema,
            stream,
        };
        Ok(response(
            ctx.meta.to_map(),
            std::mem::take(out),
            &data,
            reply,
        ))
    }
}
