//! `tok` 编译期自动路由注册过程宏。
//!
//! 本 crate 不使用 `unsafe` 与链接器段黑魔法，直接在编译期扫描 `impl` 块内带有
//! `#[route]` / `#[tok::route]` 标记的方法，生成零样板的 `public_router` / `logic_router` 装配函数。

use proc_macro::TokenStream;
use quote::quote;
use syn::{Attribute, ImplItem, ItemImpl, parse_macro_input};

#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteKind {
    Normal,
    WithTimers,
}

fn take_route_attr(attrs: &mut Vec<Attribute>) -> syn::Result<Option<RouteKind>> {
    let mut found = None;
    let mut kept = Vec::with_capacity(attrs.len());
    for attr in attrs.drain(..) {
        let is_route = attr.path().is_ident("route")
            || (attr.path().segments.len() == 2
                && attr.path().segments[0].ident == "tok"
                && attr.path().segments[1].ident == "route");
        if is_route {
            if found.is_some() {
                return Err(syn::Error::new_spanned(
                    attr,
                    "同一方法不能重复标记 #[route]",
                ));
            }
            let kind = match &attr.meta {
                syn::Meta::Path(_) => RouteKind::Normal,
                syn::Meta::List(list) => {
                    let ident: syn::Ident = list.parse_args()?;
                    if ident == "timers" {
                        RouteKind::WithTimers
                    } else {
                        return Err(syn::Error::new_spanned(
                            ident,
                            "仅支持 #[route] 或 #[route(timers)]",
                        ));
                    }
                }
                syn::Meta::NameValue(_) => {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "仅支持 #[route] 或 #[route(timers)]",
                    ));
                }
            };
            found = Some(kind);
        } else {
            kept.push(attr);
        }
    }
    *attrs = kept;
    Ok(found)
}

fn expand_service(mut input: ItemImpl, is_logic: bool) -> syn::Result<proc_macro2::TokenStream> {
    if input.trait_.is_some() {
        return Err(syn::Error::new_spanned(
            &input,
            "#[public_service] / #[logic_service] 只能用于固有 impl 块",
        ));
    }
    let self_ty = &input.self_ty;
    let (impl_generics, _, where_clause) = input.generics.split_for_impl();

    let mut registrations = Vec::new();
    for item in &mut input.items {
        let ImplItem::Fn(method) = item else {
            continue;
        };
        let Some(kind) = take_route_attr(&mut method.attrs)? else {
            continue;
        };
        if !is_logic && kind == RouteKind::WithTimers {
            return Err(syn::Error::new_spanned(
                &method.sig,
                "普通公共服务不支持 #[route(timers)]，仅 #[logic_service] 支持 timer 更新",
            ));
        }
        let method_ident = &method.sig.ident;
        let invoke = if method.sig.asyncness.is_some() {
            quote! { service.#method_ident(ctx, req).await }
        } else {
            quote! { service.#method_ident(ctx, req) }
        };
        let call = match kind {
            RouteKind::Normal => quote! {
                router = router.route({
                    let service = ::std::sync::Arc::clone(&self);
                    move |ctx, req| {
                        let service = ::std::sync::Arc::clone(&service);
                        async move { #invoke }
                    }
                })?;
            },
            RouteKind::WithTimers => quote! {
                router = router.route_with_timers({
                    let service = ::std::sync::Arc::clone(&self);
                    move |ctx, req| {
                        let service = ::std::sync::Arc::clone(&service);
                        async move { #invoke }
                    }
                })?;
            },
        };
        registrations.push(call);
    }

    let generated = if is_logic {
        quote! {
            impl #impl_generics #self_ty #where_clause {
                /// 由 `#[tok::logic_service]` 自动生成的玩家逻辑路由装配方法。
                pub fn logic_router(
                    self: ::std::sync::Arc<Self>,
                ) -> ::std::result::Result<::tok::router::LogicRouter, ::tok::session::logic::rpc::Error> {
                    let mut router = ::tok::router::LogicRouter::new();
                    #(#registrations)*
                    ::std::result::Result::Ok(router)
                }
            }
        }
    } else {
        quote! {
            impl #impl_generics #self_ty #where_clause {
                /// 由 `#[tok::public_service]` 自动生成的公共业务路由装配方法。
                pub fn public_router(
                    self: ::std::sync::Arc<Self>,
                ) -> ::std::result::Result<::tok::router::PublicRouter, ::tok::message::Error> {
                    let mut router = ::tok::router::PublicRouter::new();
                    #(#registrations)*
                    ::std::result::Result::Ok(router)
                }
            }
        }
    };

    Ok(quote! {
        #input
        #generated
    })
}

/// 标记普通公共服务的固有 `impl` 块，自动扫描 `#[route]` 方法并生成 `public_router(self: Arc<Self>)`。
#[proc_macro_attribute]
pub fn public_service(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemImpl);
    match expand_service(input, false) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// 标记玩家逻辑服务的固有 `impl` 块，自动扫描 `#[route]` / `#[route(timers)]` 方法并生成 `logic_router(self: Arc<Self>)`。
#[proc_macro_attribute]
pub fn logic_service(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemImpl);
    match expand_service(input, true) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// 路由方法标记属性；需与 `#[tok::public_service]` 或 `#[tok::logic_service]` 配合使用。
#[proc_macro_attribute]
pub fn route(_attr: TokenStream, item: TokenStream) -> TokenStream {
    item
}
