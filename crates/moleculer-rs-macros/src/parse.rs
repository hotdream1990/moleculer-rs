use syn::{
    Attribute, FnArg, ImplItemFn, Lit, LitInt, LitStr, Token, Type,
    parse::{ParseStream, Parser},
};

pub struct ServiceArgs {
    pub name: Option<LitStr>,
    pub version: Option<Lit>,
}

pub fn service_args(attr: proc_macro2::TokenStream) -> syn::Result<ServiceArgs> {
    let mut args = ServiceArgs {
        name: None,
        version: None,
    };
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            args.name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("version") {
            args.version = Some(meta.value()?.parse()?);
        } else {
            return Err(meta.error("expected `name` or `version`"));
        }
        Ok(())
    });
    parser.parse2(attr)?;
    Ok(args)
}

pub enum Kind {
    Action {
        name: Option<LitStr>,
        timeout: Option<LitInt>,
        fallback: Option<LitStr>,
    },
    Event {
        name: LitStr,
        group: Option<LitStr>,
    },
    Started,
    Stopped,
}

/// Removes the first `#[action]`, `#[event]`, `#[started]` or `#[stopped]` and parses it.
pub fn take_kind(attrs: &mut Vec<Attribute>) -> syn::Result<Option<Kind>> {
    let Some(pos) = attrs.iter().position(|a| {
        ["action", "event", "started", "stopped"]
            .iter()
            .any(|n| a.path().is_ident(n))
    }) else {
        return Ok(None);
    };
    let attr = attrs.remove(pos);
    let path = attr.path();
    if path.is_ident("started") {
        return Ok(Some(Kind::Started));
    }
    if path.is_ident("stopped") {
        return Ok(Some(Kind::Stopped));
    }
    if path.is_ident("event") {
        return attr.parse_args_with(event_args).map(Some);
    }
    let (mut name, mut timeout, mut fallback) = (None, None, None);
    if !matches!(attr.meta, syn::Meta::Path(_)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                name = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("timeout") {
                timeout = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("fallback") {
                fallback = Some(meta.value()?.parse()?);
            } else {
                return Err(meta.error("expected `name`, `timeout` (ms) or `fallback`"));
            }
            Ok(())
        })?;
    }
    Ok(Some(Kind::Action {
        name,
        timeout,
        fallback,
    }))
}

fn event_args(input: ParseStream) -> syn::Result<Kind> {
    let name: LitStr = input.parse()?;
    let mut group = None;
    while !input.is_empty() {
        input.parse::<Token![,]>()?;
        let key: syn::Ident = input.parse()?;
        input.parse::<Token![=]>()?;
        if key != "group" {
            return Err(syn::Error::new(key.span(), "expected `group`"));
        }
        group = Some(input.parse()?);
    }
    Ok(Kind::Event { name, group })
}

/// Checks `async fn(&self, first[, typed])` and returns the type of the optional typed arg.
pub fn handler_shape(method: &ImplItemFn) -> syn::Result<Option<Type>> {
    let sig = &method.sig;
    if sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            sig.fn_token,
            "handlers must be `async fn`",
        ));
    }
    let mut inputs = sig.inputs.iter();
    if !matches!(inputs.next(), Some(FnArg::Receiver(r)) if r.reference.is_some() && r.mutability.is_none())
    {
        return Err(syn::Error::new_spanned(
            &sig.inputs,
            "first argument must be `&self`",
        ));
    }
    let typed: Vec<_> = inputs.collect();
    match typed.as_slice() {
        [_] => Ok(None),
        [_, FnArg::Typed(arg)] => Ok(Some((*arg.ty).clone())),
        _ => Err(syn::Error::new_spanned(
            &sig.inputs,
            "expected `(&self, ctx)` or `(&self, ctx, params)`",
        )),
    }
}
