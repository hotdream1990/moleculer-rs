//! The typed client of a service: `#[service(client = MathClient)]`.

use proc_macro2::{Group, Span, TokenStream as Tokens, TokenTree};
use quote::{ToTokens, quote, quote_spanned};
use syn::{
    Attribute, Expr, GenericArgument, Ident, ImplItemFn, ItemImpl, Lit, LitStr, PathArguments,
    ReturnType, Type, ext::IdentExt, spanned::Spanned,
};

use crate::parse::{Args, Shape};

/// Settings that change the names of the actions when the service is added.
const NAME_SETTINGS: [&str; 2] = ["$noVersionPrefix", "$noServiceNamePrefix"];

pub struct Client {
    ident: Ident,
    /// `v1.math.`
    prefix: String,
    self_ty: Tokens,
    methods: Vec<Tokens>,
}

impl Client {
    pub fn new(
        ident: Ident,
        name: &LitStr,
        version: Option<&Lit>,
        settings: Option<&Expr>,
        item: &ItemImpl,
    ) -> syn::Result<Self> {
        if !item.generics.params.is_empty() {
            let message = "a service with type parameters cannot have a `client`";
            return Err(syn::Error::new_spanned(&item.generics, message));
        }
        let text = settings.map(|s| s.to_token_stream().to_string());
        if let Some(key) =
            (NAME_SETTINGS.iter()).find(|key| text.as_ref().is_some_and(|t| t.contains(**key)))
        {
            let message = format!("a `client` cannot be used with the `{key}` setting");
            return Err(syn::Error::new_spanned(settings, message));
        }
        let version = match version {
            Some(Lit::Int(v)) => format!("v{}.", v.base10_parse::<u32>()?),
            Some(Lit::Str(v)) => format!("{}.", v.value()),
            _ => String::new(),
        };
        Ok(Self {
            ident,
            prefix: format!("{version}{}.", name.value()),
            self_ty: item.self_ty.to_token_stream(),
            methods: Vec::new(),
        })
    }

    /// Adds the method that calls the action `name` of `method`.
    pub fn add(&mut self, name: &str, method: &ImplItemFn, shape: &Shape) -> syn::Result<()> {
        let ident = &method.sig.ident;
        if ident.unraw() == "with_options" {
            let message = "the `client` has a method of this name: rename this one and keep the \
                           action with `#[action(name = \"with_options\")]`";
            return Err(syn::Error::new_spanned(ident, message));
        }
        let action = format!("{}{name}", self.prefix);
        let reply = self.reply_type(&method.sig.output, ident)?;
        let (inputs, params) = match &shape.args {
            Args::None if shape.ctx => (
                quote!(params: impl ::core::convert::Into<::moleculer_rs::Value>),
                quote!(::moleculer_rs::ClientParams::value(params)),
            ),
            Args::None => (quote!(), quote!(::moleculer_rs::ClientParams::named())),
            Args::Whole(ty) => {
                let span = call_site(ty);
                let ty = self.without_self(ty.to_token_stream());
                (
                    quote!(params: #ty),
                    quote_spanned!(span=> ::moleculer_rs::ClientParams::whole(params)),
                )
            }
            Args::Named(args) => {
                let (mut inputs, mut sets) = (Vec::new(), Vec::new());
                for (name, ty) in args {
                    let mut arg = syn::parse_str::<Ident>(name)
                        .unwrap_or_else(|_| Ident::new_raw(name, Span::call_site()));
                    arg.set_span(call_site(ty));
                    sets.push(quote_spanned!(call_site(ty)=> .set(#name, #arg)));
                    let ty = self.without_self(ty.to_token_stream());
                    inputs.push(quote!(#arg: #ty));
                }
                let params = quote!(::moleculer_rs::ClientParams::named() #(#sets)*);
                (quote!(#(#inputs),*), params)
            }
        };
        let attrs = method.attrs.iter().filter(|a| is_copied(a));
        let about = format!("Calls `{action}`.");
        let call = quote_spanned!(call_site(&method.sig.output)=> call::<#reply>);
        self.methods.push(quote! {
            #(#attrs)*
            #[doc = ""]
            #[doc = #about]
            pub async fn #ident(&self, #inputs) -> ::moleculer_rs::Result<#reply> {
                self.0.#call(#action, #params).await
            }
        });
        Ok(())
    }

    /// The `T` of `Result<T>`; `&str` is read back as a `String`.
    fn reply_type(&self, output: &ReturnType, ident: &Ident) -> syn::Result<Tokens> {
        let reply = match output {
            ReturnType::Type(_, ty) => match &**ty {
                Type::Path(path) => path.path.segments.last().and_then(|s| match &s.arguments {
                    PathArguments::AngleBracketed(args) => args.args.iter().find_map(|a| match a {
                        GenericArgument::Type(ty) => Some(ty),
                        _ => None,
                    }),
                    _ => None,
                }),
                _ => None,
            },
            ReturnType::Default => None,
        };
        let message = "a `client` needs the type of the reply here, as in `Result<User>`";
        match reply {
            Some(Type::ImplTrait(ty)) => Err(syn::Error::new_spanned(ty, message)),
            Some(Type::Reference(r)) if matches!(&*r.elem, Type::Path(p) if p.path.is_ident("str")) => {
                Ok(quote_spanned!(call_site(r)=> ::std::string::String))
            }
            Some(ty) => Ok(self.without_self(ty.to_token_stream())),
            None if matches!(output, ReturnType::Default) => {
                Err(syn::Error::new_spanned(ident, message))
            }
            None => Err(syn::Error::new_spanned(output, message)),
        }
    }

    /// `Self` is the service, not the client.
    fn without_self(&self, tokens: Tokens) -> Tokens {
        (tokens.into_iter())
            .flat_map(|tree| match tree {
                TokenTree::Ident(ident) if ident == "Self" => self.self_ty.clone(),
                TokenTree::Group(group) => {
                    let inner = self.without_self(group.stream());
                    let mut new = Group::new(group.delimiter(), inner);
                    new.set_span(group.span());
                    TokenTree::Group(new).into()
                }
                other => other.into(),
            })
            .collect()
    }

    pub fn finish(self) -> Tokens {
        let Self {
            ident,
            self_ty,
            methods,
            prefix,
        } = self;
        let service = prefix.trim_end_matches('.');
        let about = format!("Calls the actions of the service `{service}`, on any node.");
        quote! {
            #[doc = #about]
            #[allow(dead_code, unreachable_pub)]
            #[derive(::core::clone::Clone)]
            pub struct #ident<'a>(::moleculer_rs::ActionClient<'a>);

            #[allow(
                dead_code, private_interfaces, unreachable_pub, clippy::too_many_arguments
            )]
            impl #ident<'_> {
                /// The options of every call that this client makes.
                pub fn with_options(self, opts: ::moleculer_rs::CallOptions) -> Self {
                    Self(self.0.with_options(opts))
                }

                #(#methods)*
            }

            #[allow(dead_code, private_interfaces, unreachable_pub)]
            impl #self_ty {
                /// The typed client of this service, calling from a `&Context` or a `&ServiceBroker`.
                pub fn client<'a>(
                    from: impl ::core::convert::Into<::moleculer_rs::ActionClient<'a>>,
                ) -> #ident<'a> {
                    #ident(from.into())
                }
            }
        }
    }
}

fn is_copied(attr: &Attribute) -> bool {
    ["cfg", "doc", "deprecated"]
        .iter()
        .any(|name| attr.path().is_ident(name))
}

/// The place of `tokens` with the names of the generated code.
fn call_site(tokens: &impl Spanned) -> Span {
    tokens.span().resolved_at(Span::call_site())
}
