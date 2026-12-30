//! Procedural macros for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Use them through the `moleculer-rs` crate. The code of `#[service]` names items of that crate
//! by path (`::moleculer_rs::Context`, `::moleculer_rs::Service`, ...), so this crate does not
//! compile into anything useful alone, and the two are released together. A test in
//! `moleculer-rs` checks that every path written here is exported there.

mod client;
mod parse;

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{quote, quote_spanned};
use syn::{ImplItem, ItemImpl, Lit, ext::IdentExt, parse_macro_input, spanned::Spanned};

use parse::{
    Args, CacheSpec, Kind, Shape, handler_shape, is_handler, schema_of, service_args, take_kind,
};

/// Turns an `impl` block into a Moleculer service (`impl From<T> for Service`).
///
/// Methods marked `#[action]`, `#[event("name")]`, `#[started]`, `#[stopped]`, or the hooks
/// `#[before("*")]`, `#[after("add|sub")]` and `#[error("*")]` become
/// handlers. An action returns a `Result` of its reply and an event handler `Result<()>`.
///
/// Action and event handlers take `&self`, then the `Context` when they need it, then the params:
///
/// - `(&self, a: i64, b: Option<String>)`: each argument is the param of its name, checked before
///   the method runs (`Option` for one that may be missing). Text is read as the number or
///   boolean that an argument needs, so path and query params work. The names and types are
///   published as the `params` of the action, unless the attribute has its own.
/// - `(&self, p: AddParams)`: a single argument of a type of yours is read from all the params.
///   Use it for names in camel case (`#[serde(rename_all = "camelCase")]`) and for many params.
///
/// The other methods have these signatures, all `async fn`:
///
/// - `#[started]` and `#[stopped]`: `(&self, broker: ServiceBroker) -> Result<()>`
/// - `#[before("pattern")]`: `(&self, ctx: Context) -> Result<Context>`
/// - `#[after("pattern")]`: `(&self, ctx: Context, res: Value) -> Result<Value>`
/// - `#[error("pattern")]`: `(&self, ctx: Context, err: Error) -> Result<Value>`
///
/// There is no `#[created]`; a mixin can carry `Service::on_created`.
/// Two methods cannot be the same action.
/// `#[action(fallback = "method")]` answers with `async fn method(&self, ctx, err)` when a call fails.
/// `#[action(before = "m", after = "m", error = "m")]` are the hooks of that action, as the
/// `hooks` of an action schema in Moleculer: `async fn before(&self, ctx) -> Result<Context>`,
/// `async fn after(&self, ctx, res: Value) -> Result<Value>` and
/// `async fn error(&self, ctx, err: Error) -> Result<Value>`.
/// `#[action(cache = true)]` caches results by all params, `#[action(cache(keys = ["id", "#user"], ttl = 30))]`
/// by those params (and `#meta` paths) with a TTL in seconds. Both need a broker cacher.
/// `cache(enabled = Math::may_cache)` uses the cache only for the calls a
/// `fn(&Context) -> bool` answers `true` to, as the function form of `enabled` in Moleculer;
/// `keygen = expr` builds the key (a `Keygen`) and `lock = expr` sets the lock (`LockOptions`).
/// A cache hit runs neither the hooks nor the method: do not check permissions there.
/// `#[action(visibility = "protected")]` sets who may call it: `published` (default), `public`,
/// `protected` (this node only) or `private` (not registered).
/// `retry_policy`, `bulkhead`, `circuit_breaker`, `strategy` and `tracing` take an expression, as
/// the `Action` methods of the same names; `tracing = false` records no span. `#[event]` takes
/// `params`, `bulkhead`, `strategy` and `tracing` the same way. `params` is a string of JSON,
/// checked at compile time, or an expression such as `json!({ "id": "number" })`.
/// `#[action(openapi = json!({ "summary": "Get a user" }))]` publishes the value to other nodes
/// as the `openapi` property of the action.
///
/// `#[service]` takes `name`, `version`, `dependencies = ["a"]`, `settings = <expr>` and
/// `metadata = <expr>` (JSON objects; any other value is ignored) and `mixins = [<expr>, ..]`
/// (services, or values that turn into one). `visibility = "protected"` is the visibility of the
/// actions of this block that do not set their own (not of the mixins' actions). The expressions run when the value turns into a
/// `Service`. What this service declares wins over its mixins, and earlier mixins win over
/// later ones.
///
/// `client = MathClient` also makes the type `MathClient` with a method for each action of this
/// block (not of the mixins), so that the compiler checks the name, the params and the reply of a
/// call: `Math::client(&ctx).add(1, 2).await?`. It takes a `&Context` or a `&ServiceBroker`, and
/// `with_options` sets the `CallOptions`. A type of yours among the params then also needs
/// `Serialize`, and one in a reply `Deserialize`. An action that takes only the `Context` has a
/// method that takes its params as JSON.
///
/// ```ignore
/// #[service(name = "math", version = 1)]
/// impl Math {
///     #[action(timeout = 2000, fallback = "add_failed")]
///     async fn add(&self, a: i64, b: i64) -> Result<i64> {
///         Ok(a + b)
///     }
///
///     async fn add_failed(&self, _ctx: Context, _err: Error) -> Result<i64> {
///         Ok(0)
///     }
/// }
/// ```
#[proc_macro_attribute]
pub fn service(attr: TokenStream, item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as ItemImpl);
    expand(attr.into(), item.clone())
        .unwrap_or_else(|err| failed(item, &err))
        .into()
}

/// The block without the attributes of the macro, the error, and a stand-in `From`, so that the
/// compiler reports the mistake alone and not the ones that follow from it.
fn failed(mut item: ItemImpl, err: &syn::Error) -> Tokens {
    for entry in &mut item.items {
        if let ImplItem::Fn(method) = entry {
            method.attrs.retain(|a| !is_handler(a.path()));
        }
    }
    let error = err.to_compile_error();
    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    quote! {
        #item

        #error

        impl #impl_generics ::core::convert::From<#self_ty> for ::moleculer_rs::Service #where_clause {
            fn from(_: #self_ty) -> Self {
                ::core::unimplemented!()
            }
        }
    }
}

fn expand(attr: Tokens, mut item: ItemImpl) -> syn::Result<Tokens> {
    let args = service_args(attr)?;
    let name = args
        .name
        .ok_or_else(|| syn::Error::new_spanned(&item.self_ty, "missing `name = \"...\"`"))?;
    let mut client = (args.client)
        .map(|ident| {
            let (version, settings) = (args.version.as_ref(), args.settings.as_ref());
            client::Client::new(ident, &name, version, settings, &item)
        })
        .transpose()?;
    let version = match args.version {
        Some(Lit::Int(v)) => {
            let v: u32 = v.base10_parse()?;
            quote!(.version(#v))
        }
        Some(Lit::Str(v)) => quote!(.version(#v)),
        Some(other) => {
            return Err(syn::Error::new_spanned(
                other,
                "expected a number or a string",
            ));
        }
        None => quote!(),
    };
    let deps = &args.dependencies;
    let deps = (!deps.is_empty()).then(|| quote!(.dependencies([#(#deps),*])));

    let settings = args.settings.map(|s| quote!(.settings(#s)));
    let metadata = args.metadata.map(|m| quote!(.metadata(#m)));
    let mixins = &args.mixins;

    let (mut parts, mut actions) = (Vec::new(), Vec::new());
    for entry in &mut item.items {
        let ImplItem::Fn(method) = entry else {
            continue;
        };
        let Some(kind) = take_kind(&mut method.attrs)? else {
            continue;
        };
        let ident = &method.sig.ident;
        // The compiler leaves `#[cfg]` on methods for this macro to see: without repeating it,
        // the handler of a method that is compiled out would still call it.
        let cfg: Vec<_> = (method.attrs.iter())
            .filter(|a| a.path().is_ident("cfg"))
            .cloned()
            .collect();
        let part = match kind {
            Kind::Started => hook(quote!(on_started), ident),
            Kind::Stopped => hook(quote!(on_stopped), ident),
            Kind::Hook { which, pattern } => action_hook(&which, Some(&pattern), ident),
            Kind::Action {
                name,
                timeout,
                fallback,
                cache,
                params,
                visibility,
                hooks,
                options,
            } => {
                let shape = handler_shape(method)?;
                let call = invoke(ident, &shape);
                let name = name.map_or_else(|| ident.unraw().to_string(), |n| n.value());
                // Methods under `#[cfg]` may be alternatives of which one is compiled.
                if cfg.is_empty() {
                    if actions.contains(&name) {
                        let message = format!("another method is the action `{name}` already");
                        return Err(syn::Error::new_spanned(ident, message));
                    }
                    actions.push(name.clone());
                }
                // A private action is not registered.
                let private = (visibility.as_ref().or(args.visibility.as_ref()))
                    .is_some_and(|v| v == "Private");
                if let Some(client) = client.as_mut().filter(|_| !private) {
                    client.add(&name, method, &shape)?;
                }
                // A handler that returns no `Result`, or a reply that cannot be sent, is
                // reported at its return type.
                let span = output_span(&method.sig);
                let unwrap = quote_spanned!(span=> res?);
                let reply = quote_spanned!(span=>
                    { use ::moleculer_rs::ReplyValue as _; ::moleculer_rs::Reply(res).into_value() }
                );
                let timeout =
                    timeout.map(|ms| quote!(.timeout(::std::time::Duration::from_millis(#ms))));
                let cache = cache.map(|spec| cache_call(*spec));
                let params = match (params, &shape.args) {
                    (Some(schema), _) => Some(quote!(.params(#schema))),
                    (None, Args::Named(args)) => {
                        let schema = schema_of(args);
                        Some(quote!(.prop(
                            "params",
                            ::moleculer_rs::serde_json::from_str::<::moleculer_rs::Value>(#schema)
                                .expect("made at compile time")
                        )))
                    }
                    (None, _) => None,
                };
                let fallback = fallback
                    .map(|f| f.parse::<syn::Ident>().map(|f| fallback_call(&f)))
                    .transpose()?;
                let visibility = visibility
                    .or_else(|| args.visibility.clone())
                    .map(|v| quote!(.visibility(::moleculer_rs::Visibility::#v)));
                let hooks = hooks
                    .iter()
                    .map(|(which, method)| {
                        let method: syn::Ident = method.parse()?;
                        Ok(action_hook(which, None, &method))
                    })
                    .collect::<syn::Result<Vec<_>>>()?;
                quote!(.action(::moleculer_rs::Action::new(#name, {
                    let this = this.clone();
                    move |ctx: ::moleculer_rs::Context| {
                        let this = this.clone();
                        async move {
                            let res = #call;
                            let res = #unwrap;
                            #reply
                        }
                    }
                }) #timeout #fallback #(#hooks)* #cache #params #visibility #(#options)*))
            }
            Kind::Event {
                name,
                group,
                debounce,
                throttle,
                options,
            } => {
                let call = invoke(ident, &handler_shape(method)?);
                // Without this, a handler that returns no `Result` is reported in the code that
                // reads its params, which the user did not write.
                let span = output_span(&method.sig);
                let done = quote_spanned!(span=> let () = res?;);
                let group = group.map(|g| quote!(.group(#g)));
                let debounce =
                    debounce.map(|ms| quote!(.debounce(::std::time::Duration::from_millis(#ms))));
                let throttle =
                    throttle.map(|ms| quote!(.throttle(::std::time::Duration::from_millis(#ms))));
                quote!(.event(::moleculer_rs::Event::new(#name, {
                    let this = this.clone();
                    move |ctx: ::moleculer_rs::Context| {
                        let this = this.clone();
                        async move {
                            let res = #call;
                            #done
                            ::core::result::Result::Ok(())
                        }
                    }
                }) #group #debounce #throttle #(#options)*))
            }
        };
        parts.push(quote!(#(#cfg)* let built = built #part;));
    }

    let client = client.map(client::Client::finish);
    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    Ok(quote! {
        #item

        #client

        impl #impl_generics ::core::convert::From<#self_ty> for ::moleculer_rs::Service #where_clause {
            #[allow(unused_variables)]
            fn from(__service: #self_ty) -> Self {
                let this = ::std::sync::Arc::new(__service);
                let built = ::moleculer_rs::Service::new(#name) #version #deps
                    #settings #metadata #(.mixin(::core::convert::Into::into(#mixins)))*;
                #(#parts)*
                built
            }
        }
    })
}

/// Where to report a mistake about what a handler returns.
fn output_span(sig: &syn::Signature) -> Span {
    let span = match &sig.output {
        syn::ReturnType::Type(_, ty) => ty.span(),
        syn::ReturnType::Default => sig.ident.span(),
    };
    span.resolved_at(Span::call_site())
}

fn hook(method: Tokens, ident: &syn::Ident) -> Tokens {
    quote!(.#method({
        let this = this.clone();
        move |broker| {
            let this = this.clone();
            async move { this.#ident(broker).await }
        }
    }))
}

/// `.before(pattern, ..)`, `.after(..)` or `.error(..)` calling the method; without a pattern
/// it is the hook of one action.
fn action_hook(which: &syn::Ident, pattern: Option<&syn::LitStr>, ident: &syn::Ident) -> Tokens {
    let pattern = pattern.map(|p| quote!(#p,));
    let args = match which.to_string().as_str() {
        "before" => quote!(ctx: ::moleculer_rs::Context),
        "after" => quote!(ctx: ::moleculer_rs::Context, res: ::moleculer_rs::Value),
        _ => quote!(ctx: ::moleculer_rs::Context, err: ::moleculer_rs::Error),
    };
    let call = match which.to_string().as_str() {
        "before" => quote!(this.#ident(ctx).await),
        "after" => quote!(this.#ident(ctx, res).await),
        _ => quote!(this.#ident(ctx, err).await),
    };
    quote!(.#which(#pattern {
        let this = this.clone();
        move |#args| {
            let this = this.clone();
            async move { #call }
        }
    }))
}

/// `.cache(CacheOptions ...)` from the attribute.
fn cache_call(spec: CacheSpec) -> Tokens {
    let keys = spec.keys.map(|keys| quote!(.keys([#(#keys),*])));
    let ttl = spec
        .ttl
        .map(|s| quote!(.ttl(::std::time::Duration::from_secs(#s))));
    let lock = spec.lock;
    let enabled = spec.enabled;
    let keygen = spec.keygen.map(|k| quote!(.keygen(#k)));
    quote!(.cache(::moleculer_rs::CacheOptions::new() #keys #ttl #lock #enabled #keygen))
}

/// `.fallback(...)` calling `async fn(&self, ctx, err)`.
fn fallback_call(ident: &syn::Ident) -> Tokens {
    quote!(.fallback({
        let this = this.clone();
        move |ctx: ::moleculer_rs::Context, err: ::moleculer_rs::Error| {
            let this = this.clone();
            async move {
                let res = this.#ident(ctx, err).await?;
                { use ::moleculer_rs::ReplyValue as _; ::moleculer_rs::Reply(res).into_value() }
            }
        }
    }))
}

/// The handler call; the params are read from the context first. Each read is at the type of
/// its argument, where a type that cannot be read (a `Context` after the params) is reported.
fn invoke(ident: &syn::Ident, shape: &Shape) -> Tokens {
    let ctx = shape.ctx.then(|| quote!(ctx,));
    match &shape.args {
        Args::None => quote!(this.#ident(#ctx).await),
        Args::Whole(ty) => {
            let span = ty.span().resolved_at(Span::call_site());
            let read = quote_spanned!(span=> let params: #ty = ctx.params_as()?;);
            quote!({
                #read
                this.#ident(#ctx params).await
            })
        }
        Args::Named(args) => {
            let vars: Vec<_> = (0..args.len())
                .map(|i| quote::format_ident!("param_{i}"))
                .collect();
            let reads = args.iter().zip(&vars).map(|((name, ty), var)| {
                let span = ty.span().resolved_at(Span::call_site());
                // `call("math.square", 5)`: the only param may also be sent bare.
                match args.len() {
                    1 => quote_spanned!(span=> let #var: #ty = match ctx.params.is_object() || ctx.params.is_null() {
                        true => ctx.param(#name)?,
                        false => ctx.params_as()?,
                    };),
                    _ => quote_spanned!(span=> let #var: #ty = ctx.param(#name)?;),
                }
            });
            quote!({
                #(#reads)*
                this.#ident(#ctx #(#vars),*).await
            })
        }
    }
}
