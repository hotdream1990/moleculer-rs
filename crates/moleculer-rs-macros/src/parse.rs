use proc_macro2::TokenStream as Tokens;
use quote::quote;
use serde_json::json;
use syn::{
    Attribute, Expr, FnArg, ImplItemFn, Lit, LitBool, LitInt, LitStr, Pat, PatType, Token, Type,
    bracketed,
    ext::IdentExt,
    parse::{ParseStream, Parser},
    punctuated::Punctuated,
};

pub struct ServiceArgs {
    pub name: Option<LitStr>,
    pub version: Option<Lit>,
    pub dependencies: Vec<LitStr>,
    pub settings: Option<Expr>,
    pub metadata: Option<Expr>,
    pub mixins: Vec<Expr>,
    /// The visibility of the actions that do not set one.
    pub visibility: Option<syn::Ident>,
}

pub fn service_args(attr: proc_macro2::TokenStream) -> syn::Result<ServiceArgs> {
    let mut args = ServiceArgs {
        name: None,
        version: None,
        dependencies: Vec::new(),
        settings: None,
        metadata: None,
        mixins: Vec::new(),
        visibility: None,
    };
    let mut seen = Vec::new();
    let parser = syn::meta::parser(|meta| {
        once(&mut seen, &meta.path)?;
        if meta.path.is_ident("name") {
            args.name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("version") {
            args.version = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("dependencies") {
            args.dependencies = str_list(&meta)?;
        } else if meta.path.is_ident("settings") {
            args.settings = Some(json_value(meta.value()?)?);
        } else if meta.path.is_ident("metadata") {
            args.metadata = Some(json_value(meta.value()?)?);
        } else if meta.path.is_ident("mixins") {
            let content;
            let input = meta.value()?;
            bracketed!(content in input);
            let list = Punctuated::<Expr, Token![,]>::parse_terminated(&content)?;
            args.mixins = list.into_iter().collect();
        } else if meta.path.is_ident("visibility") {
            args.visibility = Some(visibility_value(&meta)?);
        } else {
            return Err(meta.error(
                "expected `name`, `version`, `dependencies`, `settings`, `metadata`, `mixins` \
                 or `visibility`",
            ));
        }
        Ok(())
    });
    parser.parse2(attr)?;
    Ok(args)
}

/// Refuses a key that the attribute already has: the last one would win in silence.
fn once(seen: &mut Vec<String>, path: &syn::Path) -> syn::Result<()> {
    let Some(key) = path.get_ident().map(ToString::to_string) else {
        return Ok(());
    };
    if seen.contains(&key) {
        return Err(syn::Error::new_spanned(path, format!("duplicate `{key}`")));
    }
    seen.push(key);
    Ok(())
}

/// `params`: a string of JSON, checked here, or an expression that gives a `Value`.
fn params_value(input: ParseStream) -> syn::Result<Tokens> {
    let value: Expr = input.parse()?;
    let Expr::Lit(syn::ExprLit {
        lit: Lit::Str(text),
        ..
    }) = &value
    else {
        return Ok(quote!(#value));
    };
    match serde_json::from_str::<serde_json::Value>(&text.value()) {
        // An array is a schema too: any of its rules may match the whole params.
        Ok(serde_json::Value::Object(_) | serde_json::Value::Array(_)) => Ok(quote!(
            ::moleculer_rs::serde_json::from_str(#text).expect("checked at compile time")
        )),
        Ok(_) => Err(syn::Error::new(
            text.span(),
            "`params` must be a JSON object or array",
        )),
        Err(err) => Err(syn::Error::new(
            text.span(),
            format!("`params` is not JSON: {err}"),
        )),
    }
}

/// `visibility = "..."` as the variant of `Visibility`.
fn visibility_value(meta: &syn::meta::ParseNestedMeta) -> syn::Result<syn::Ident> {
    let value: LitStr = meta.value()?.parse()?;
    let variant = match value.value().as_str() {
        "published" => "Published",
        "public" => "Public",
        "protected" => "Protected",
        "private" => "Private",
        _ => return Err(meta.error("expected published, public, protected or private")),
    };
    Ok(syn::Ident::new(variant, value.span()))
}

/// An expression that gives a JSON value. A string would be taken as a JSON string, not parsed
/// as `params` is, so it is refused.
fn json_value(input: ParseStream) -> syn::Result<Expr> {
    let value: Expr = input.parse()?;
    if let Expr::Lit(syn::ExprLit {
        lit: Lit::Str(s), ..
    }) = &value
    {
        return Err(syn::Error::new(
            s.span(),
            "expected a value such as `json!({ .. })`",
        ));
    }
    Ok(value)
}

/// `key = ["a", "b"]`.
fn str_list(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Vec<LitStr>> {
    let content;
    let input = meta.value()?;
    bracketed!(content in input);
    let list = Punctuated::<LitStr, Token![,]>::parse_terminated(&content)?;
    Ok(list.into_iter().collect())
}

/// `cache = true` or `cache(keys = [...], ttl = secs, lock = .., enabled = .., keygen = ..)`.
#[derive(Default)]
pub struct CacheSpec {
    pub keys: Option<Vec<LitStr>>,
    pub ttl: Option<LitInt>,
    /// `.lock()` or `.lock_with(..)`.
    pub lock: Option<Tokens>,
    /// `.enabled(..)` or `.enabled_if(..)`.
    pub enabled: Option<Tokens>,
    pub keygen: Option<Expr>,
}

pub enum Kind {
    Action {
        name: Option<LitStr>,
        timeout: Option<LitInt>,
        fallback: Option<LitStr>,
        cache: Option<Box<CacheSpec>>,
        params: Option<Tokens>,
        visibility: Option<syn::Ident>,
        /// `before`, `after` and `error` hooks of the action: which one, and the method.
        hooks: Vec<(syn::Ident, LitStr)>,
        /// Builder calls for `retry_policy`, `bulkhead`, `circuit_breaker`, `strategy`,
        /// `tracing`, `rest` and `openapi`.
        options: Vec<Tokens>,
    },
    Event {
        name: LitStr,
        group: Option<LitStr>,
        debounce: Option<LitInt>,
        throttle: Option<LitInt>,
        /// Builder calls for `params`, `bulkhead`, `strategy` and `tracing`.
        options: Vec<Tokens>,
    },
    /// `#[before("pattern")]`, `#[after(..)]` or `#[error(..)]`.
    Hook {
        which: syn::Ident,
        pattern: LitStr,
    },
    Started,
    Stopped,
}

/// Whether the path is an attribute that marks a method of the block.
pub fn is_handler(path: &syn::Path) -> bool {
    is_option(
        path,
        &[
            "action", "event", "started", "stopped", "before", "after", "error",
        ],
    )
}

/// Removes the first `#[action]`, `#[event]`, `#[started]` or `#[stopped]` and parses it.
pub fn take_kind(attrs: &mut Vec<Attribute>) -> syn::Result<Option<Kind>> {
    let Some(pos) = attrs.iter().position(|a| is_handler(a.path())) else {
        return Ok(None);
    };
    let attr = attrs.remove(pos);
    let path = attr.path();
    for (name, kind) in [("started", Kind::Started), ("stopped", Kind::Stopped)] {
        if path.is_ident(name) {
            attr.meta.require_path_only()?;
            return Ok(Some(kind));
        }
    }
    if path.is_ident("event") {
        return attr.parse_args_with(event_args).map(Some);
    }
    if let Some(which) = path.get_ident().filter(|i| *i != "action").cloned() {
        let pattern = attr.parse_args()?;
        return Ok(Some(Kind::Hook { which, pattern }));
    }
    let (mut name, mut timeout, mut fallback, mut cache) = (None, None, None, None);
    let (mut params, mut visibility, mut options) = (None, None, Vec::new());
    let (mut hooks, mut seen) = (Vec::new(), Vec::new());
    if !matches!(attr.meta, syn::Meta::Path(_)) {
        attr.parse_nested_meta(|meta| {
            // An action may have several hooks of a kind.
            if !is_option(&meta.path, HOOKS) {
                once(&mut seen, &meta.path)?;
            }
            if meta.path.is_ident("name") {
                name = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("timeout") {
                timeout = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("fallback") {
                fallback = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("cache") {
                cache = cache_spec(&meta)?.map(Box::new);
            } else if meta.path.is_ident("params") {
                params = Some(params_value(meta.value()?)?);
            } else if let Some(which) = HOOKS.iter().find(|h| meta.path.is_ident(h)) {
                let method: LitStr = meta.value()?.parse()?;
                hooks.push((syn::Ident::new(which, method.span()), method));
            } else if is_option(&meta.path, ACTION_OPTIONS) {
                options.extend(option_call(&meta.path, meta.value()?)?);
            } else if meta.path.is_ident("visibility") {
                visibility = Some(visibility_value(&meta)?);
            } else {
                return Err(meta.error(
                    "expected `name`, `timeout` (ms), `fallback`, `before`, `after`, `error`, `cache`, \
                     `params` (JSON text or a value), `visibility`, `retry_policy`, `bulkhead`, `circuit_breaker`, \
                     `strategy`, `tracing`, `rest` or `openapi`",
                ));
            }
            Ok(())
        })?;
    }
    Ok(Some(Kind::Action {
        name,
        timeout,
        fallback,
        cache,
        params,
        visibility,
        hooks,
        options,
    }))
}

const HOOKS: &[&str] = &["before", "after", "error"];
const ACTION_OPTIONS: &[&str] = &[
    "retry_policy",
    "bulkhead",
    "circuit_breaker",
    "strategy",
    "tracing",
    "rest",
    "openapi",
];
const EVENT_OPTIONS: &[&str] = &["bulkhead", "strategy", "tracing"];

fn is_option(path: &syn::Path, allowed: &[&str]) -> bool {
    path.get_ident()
        .is_some_and(|k| allowed.iter().any(|a| k == a))
}

/// `.retry_policy(expr)` and the like for `key = expr`; `openapi` is a custom property of the
/// action. `tracing = false` turns spans off, `tracing = true` keeps the broker's.
fn option_call(path: &syn::Path, input: ParseStream) -> syn::Result<Option<Tokens>> {
    let key = path.get_ident();
    if key.is_some_and(|k| k == "openapi") {
        let value = json_value(input)?;
        return Ok(Some(quote!(.prop("openapi", #value))));
    }
    let value: Expr = input.parse()?;
    if let Expr::Lit(syn::ExprLit {
        lit: Lit::Bool(on), ..
    }) = &value
        && key.is_some_and(|k| k == "tracing")
    {
        return Ok((!on.value).then(|| quote!(.tracing(::moleculer_rs::HandlerTracing::Off))));
    }
    Ok(Some(quote!(.#key(#value))))
}

/// `None` for `cache = false`.
fn cache_spec(meta: &syn::meta::ParseNestedMeta) -> syn::Result<Option<CacheSpec>> {
    if meta.input.peek(Token![=]) {
        let on: LitBool = meta.value()?.parse()?;
        return Ok(on.value.then(CacheSpec::default));
    }
    let (mut spec, mut seen) = (CacheSpec::default(), Vec::new());
    meta.parse_nested_meta(|inner| {
        once(&mut seen, &inner.path)?;
        if inner.path.is_ident("keys") {
            let content;
            let input = inner.value()?;
            bracketed!(content in input);
            let keys = Punctuated::<LitStr, Token![,]>::parse_terminated(&content)?;
            spec.keys = Some(keys.into_iter().collect());
        } else if inner.path.is_ident("ttl") {
            spec.ttl = Some(inner.value()?.parse()?);
        } else if inner.path.is_ident("lock") {
            let value: Expr = inner.value()?.parse()?;
            spec.lock = match bool_literal(&value) {
                Some(on) => on.then(|| quote!(.lock())),
                None => Some(quote!(.lock_with(#value))),
            };
        } else if inner.path.is_ident("enabled") {
            let value: Expr = inner.value()?.parse()?;
            spec.enabled = Some(match bool_literal(&value) {
                Some(on) => quote!(.enabled(#on)),
                None => quote!(.enabled_if(#value)),
            });
        } else if inner.path.is_ident("keygen") {
            spec.keygen = Some(inner.value()?.parse()?);
        } else {
            return Err(
                inner.error("expected `keys`, `ttl` (seconds), `lock`, `enabled` or `keygen`")
            );
        }
        Ok(())
    })?;
    Ok(Some(spec))
}

fn bool_literal(value: &Expr) -> Option<bool> {
    match value {
        Expr::Lit(syn::ExprLit {
            lit: Lit::Bool(on), ..
        }) => Some(on.value),
        _ => None,
    }
}

fn event_args(input: ParseStream) -> syn::Result<Kind> {
    let name: LitStr = input.parse()?;
    let (mut group, mut debounce, mut throttle) = (None, None, None);
    let (mut options, mut seen) = (Vec::new(), Vec::new());
    while !input.is_empty() {
        input.parse::<Token![,]>()?;
        if input.is_empty() {
            break;
        }
        let key: syn::Ident = input.parse()?;
        input.parse::<Token![=]>()?;
        let path = syn::Path::from(key.clone());
        once(&mut seen, &path)?;
        if key == "params" {
            let schema = params_value(input)?;
            options.push(quote!(.params(#schema)));
        } else if is_option(&path, EVENT_OPTIONS) {
            options.extend(option_call(&path, input)?);
        } else if key == "group" {
            group = Some(input.parse()?);
        } else if key == "debounce" {
            debounce = Some(input.parse()?);
        } else if key == "throttle" {
            throttle = Some(input.parse()?);
        } else {
            let message = "expected `group`, `debounce` (ms), `throttle` (ms), `params` (JSON text or a value), \
                           `bulkhead`, `strategy` or `tracing`";
            return Err(syn::Error::new(key.span(), message));
        }
    }
    Ok(Kind::Event {
        name,
        group,
        debounce,
        throttle,
        options,
    })
}

/// The arguments of a handler after `&self`.
pub struct Shape {
    /// The first one is the `Context`.
    pub ctx: bool,
    pub args: Args,
}

pub enum Args {
    None,
    /// One argument of a type that is read from all the params.
    Whole(Box<Type>),
    /// Each argument is the param of its name.
    Named(Vec<(String, Type)>),
}

/// Checks `async fn(&self[, ctx][, params])` and tells what the arguments after `ctx` read.
pub fn handler_shape(method: &ImplItemFn) -> syn::Result<Shape> {
    let sig = &method.sig;
    if sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            sig.fn_token,
            "handlers must be `async fn`",
        ));
    }
    let mut inputs = sig.inputs.iter();
    if !matches!(inputs.next(), Some(FnArg::Receiver(r)) if matches!(r.kind, syn::ReceiverKind::Reference(_, _, None)))
    {
        return Err(syn::Error::new_spanned(
            &sig.inputs,
            "first argument must be `&self`",
        ));
    }
    let mut args: Vec<_> = inputs
        .filter_map(|arg| match arg {
            FnArg::Typed(arg) => Some(arg),
            FnArg::Receiver(_) => None,
        })
        .collect();
    let ctx = args.first().is_some_and(|arg| is_context(arg));
    if ctx {
        args.remove(0);
    }
    // By name and type: a param may be called `ctx`, and a type of a user `Context`.
    let late = |a: &&&PatType| {
        is_context(a)
            && name_of(&a.pat).is_some_and(|n| n == "ctx" || n == "_ctx")
            && matches!(&*a.ty, Type::Path(p)
                if p.path.segments.last().is_some_and(|s| s.ident == "Context" || s.ident == "Ctx"))
    };
    if let Some(arg) = args.iter().find(late) {
        let message = "`ctx: Context` comes right after `&self`, before the params";
        return Err(syn::Error::new_spanned(arg, message));
    }
    if let Some(arg) = args.iter().find(|a| matches!(*a.ty, Type::Reference(_))) {
        let message = "a param is an owned value: take `String` for `&str`, `Vec<T>` for `&[T]`";
        return Err(syn::Error::new_spanned(&arg.ty, message));
    }
    let args = match args.as_slice() {
        [] => Args::None,
        [arg] if plain_rule(&arg.ty).is_none() => Args::Whole(arg.ty.clone()),
        [arg] if name_of(&arg.pat).is_none() => Args::Whole(arg.ty.clone()),
        args => Args::Named(
            args.iter()
                .map(|arg| match name_of(&arg.pat) {
                    Some(name) => Ok((name, (*arg.ty).clone())),
                    None => Err(syn::Error::new_spanned(
                        &arg.pat,
                        "with several params each argument needs the name of its param",
                    )),
                })
                .collect::<syn::Result<_>>()?,
        ),
    };
    Ok(Shape { ctx, args })
}

fn name_of(pat: &Pat) -> Option<String> {
    match pat {
        Pat::Ident(pat) => Some(pat.ident.unraw().to_string()),
        _ => None,
    }
}

/// Whether the argument is the `Context`: by its type, or by its name when the type is imported
/// under another one.
fn is_context(arg: &PatType) -> bool {
    let named = match &*arg.pat {
        Pat::Wild(_) => plain_rule(&arg.ty).is_none(),
        pat => name_of(pat).is_some_and(|n| n == "ctx" || n == "_ctx"),
    };
    let typed = matches!(&*arg.ty, Type::Path(path)
        if path.path.segments.last().is_some_and(|s| s.ident == "Context" || s.ident == "Ctx"));
    named || typed
}

/// The rule, in Moleculer's validator format, of a type that never reads an object: a number, a
/// boolean, text, or an `Option` or a `Vec`. An argument of such a type is one param, not all.
fn plain_rule(ty: &Type) -> Option<serde_json::Value> {
    let Type::Path(path) = ty else {
        return None;
    };
    let last = path.path.segments.last()?;
    let inner = || match &last.arguments {
        syn::PathArguments::AngleBracketed(args) => match args.args.first() {
            Some(syn::GenericArgument::Type(ty)) => Some(ty),
            _ => None,
        },
        _ => None,
    };
    let number = |integer: bool| match integer {
        true => json!({ "type": "number", "integer": true, "convert": true }),
        false => json!({ "type": "number", "convert": true }),
    };
    Some(match last.ident.to_string().as_str() {
        "i8" | "i16" | "i32" | "i64" | "i128" | "isize" => number(true),
        "u8" | "u16" | "u32" | "u64" | "u128" | "usize" => {
            let mut rule = number(true);
            rule["min"] = 0.into();
            rule
        }
        "f32" | "f64" => number(false),
        "bool" => json!({ "type": "boolean", "convert": true }),
        "String" | "char" => json!({ "type": "string" }),
        "Vec" => json!({ "type": "array", "items": rule(inner()?) }),
        // `Option<Params>` reads all the params, as `Params` does.
        "Option" => {
            let mut rule = plain_rule(inner()?)?;
            rule["optional"] = true.into();
            rule
        }
        _ => return None,
    })
}

fn rule(ty: &Type) -> serde_json::Value {
    plain_rule(ty).unwrap_or_else(|| json!({ "type": "any" }))
}

/// The schema that the named arguments make, published so that other nodes, OpenAPI and the
/// project page can show the params. The arguments check themselves: it is not run.
pub fn schema_of(args: &[(String, Type)]) -> String {
    let rules: serde_json::Map<_, _> = (args.iter())
        .map(|(name, ty)| {
            let mut rule = rule(ty);
            // `Option` and `Value` take a missing param.
            if is_optional(ty) {
                rule["optional"] = true.into();
            }
            (name.clone(), rule)
        })
        .collect();
    serde_json::Value::Object(rules).to_string()
}

fn is_optional(ty: &Type) -> bool {
    matches!(ty, Type::Path(path)
        if path.path.segments.last().is_some_and(|s| s.ident == "Option" || s.ident == "Value"))
}
