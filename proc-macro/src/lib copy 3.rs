extern crate proc_macro;

use proc_macro::TokenStream;
use quote::quote;
use syn::{
    parse::{Parse, ParseStream},
    parse_macro_input, DeriveInput, Expr, ExprLit, FnArg, GenericArgument, Ident, ItemFn, Lit,
    LitStr, PathArguments, Token, Type,
};
mod utils;
// trait OpenAITool {
//     /// Name of the tool (function)
//     fn name() -> &'static str;
//     /// Description of the tool
//     fn description() -> &'static str;
//     /// Parameters schema in OpenAI format
//     fn parameters() -> Value;
// }

#[proc_macro_derive(OpenAISchema, attributes(param))]
pub fn derive_openai_schema(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let ident = &input.ident;
    let mut required_fields = Vec::new();
    let mut entries = Vec::new();

    if let syn::Data::Struct(ds) = &input.data {
        for field in ds.fields.iter() {
            // let fname = utils::snake_to_camel(&field.ident.as_ref().unwrap().to_string());
            let fname = field.ident.as_ref().unwrap().to_string();
            let mut desc = None;
            let mut min_items = None;
            let mut min_length = None;
            let mut default_value = None;
            let mut minimum = None;

            let rust_ty = quote!(#field.ty).to_string();
            let mut is_option = false;

            // 暂不考虑范型和哈希的情况
            // if rust_ty.starts_with("Option <") || rust_ty.starts_with("std :: option :: Option <") {
            //     is_option = true;
            // }
            if rust_ty.contains("Option <") {
                is_option = true;
            }
            let mut is_vec = false;
            if rust_ty.contains("Vec <") || rust_ty.contains("std :: alloc :: Vec <") {
                is_vec = true;
            }
            let item_ty = if rust_ty.contains("String") {
                "string"
            } else if rust_ty.contains("i32") || rust_ty.contains("i64") || rust_ty.contains("u32")
            {
                "integer"
            } else if rust_ty.contains("f32") || rust_ty.contains("f64") {
                "number"
            } else if rust_ty.contains("bool") {
                "boolean"
            } else {
                "object" // fallback
            };
            let json_ty = if is_vec { "array" } else { item_ty };

            for attr in &field.attrs {
                if attr.path().is_ident("param") {
                    println!("attr.meta {:#?}", attr.meta);
                    if let Ok(syn::Meta::NameValue(m)) = attr.parse_args() {
                        println!("m {:?}", m);
                        if m.path.is_ident("description") {
                            if let Expr::Lit(ExprLit {
                                lit: Lit::Str(l), ..
                            }) = &m.value
                            {
                                desc.replace(l.value());
                            }
                        }
                        if m.path.is_ident("min_items") {
                            if let Expr::Lit(ExprLit {
                                lit: Lit::Int(l), ..
                            }) = &m.value
                            {
                                min_items = l.base10_parse::<u32>().ok();
                            }
                        }
                        if m.path.is_ident("min_length") {
                            if let Expr::Lit(ExprLit {
                                lit: Lit::Int(l), ..
                            }) = &m.value
                            {
                                min_length = l.base10_parse::<u32>().ok();
                            }
                        }
                        if m.path.is_ident("minimum") {
                            if let Expr::Lit(ExprLit {
                                lit: Lit::Int(l), ..
                            }) = &m.value
                            {
                                minimum = l.base10_parse::<i64>().ok();
                            }
                        }
                        if m.path.is_ident("default_value") {
                            if let Expr::Lit(ExprLit {
                                lit: Lit::Str(l), ..
                            }) = &m.value
                            {
                                default_value.replace(l.value());
                            }
                        }
                    }
                }
                // if attr.path().is_ident("min_items") {
                //     if let Ok(syn::Meta::NameValue(m)) = attr.parse_args() {
                //         if let Expr::Lit(ExprLit {
                //             lit: Lit::Int(l), ..
                //         }) = m.value
                //         {
                //             min_items = l.base10_parse::<u32>().ok();
                //         }
                //     }
                // }
                // if attr.path().is_ident("min_length") {
                //     if let Ok(syn::Meta::NameValue(m)) = attr.parse_args() {
                //         if let Expr::Lit(ExprLit {
                //             lit: Lit::Int(l), ..
                //         }) = m.value
                //         {
                //             min_length = l.base10_parse::<u32>().ok();
                //         }
                //     }
                // }
                // if attr.path().is_ident("default_value") {
                //     if let Ok(syn::Meta::NameValue(m)) = attr.parse_args() {
                //         if let Expr::Lit(ExprLit {
                //             lit: Lit::Str(l), ..
                //         }) = m.value
                //         {
                //             default_value.replace(l.value());
                //         }
                //     }
                // }
            }

            // map Rust types → JSON Schema

            if !is_option {
                required_fields.push(fname.clone());
            }

            if json_ty == "object" {
                let field_type = &field.ty;
                let desc_insert = if let Some(d) = desc {
                    quote! {
                        if let serde_json::Value::Object(obj) = &mut param_schema {
                            obj.insert("description".to_string(), serde_json::Value::String(#d.to_string()));
                        }
                    }
                } else {
                    quote! {}
                };
                let entry = quote! {
                    let mut param_schema = <#field_type as OpenAISchema>::schema();
                    #desc_insert
                    props.insert(#fname.to_string(), param_schema);
                };
                // if is_option {
                //     quote! {
                //         let mut param_schema = <#field_type as OpenAISchema>::schema();
                //         #desc_insert
                //         props.insert(#fname.to_string(), param_schema);
                //     }
                // } else {
                //     quote! {
                //         let mut param_schema = <#field_type as OpenAISchema>::schema();
                //         #desc_insert
                //         props.insert(#fname.to_string(), param_schema);
                //     }
                // };
                entries.push(entry);
            } else {
                let desc_insert = if let Some(d) = desc {
                    quote! {
                        prop.insert("description".to_string(), serde_json::Value::String(#d.to_string()));
                    }
                } else {
                    quote! {}
                };
                let min_items_insert = if let Some(d) = min_items {
                    quote! {
                        prop.insert("minItems".to_string(), serde_json::Value::Number(#d));
                    }
                } else {
                    quote! {}
                };
                let minimum_insert = if let Some(d) = minimum {
                    quote! {
                        prop.insert("minimum".to_string(), serde_json::Value::Number(#d));
                    }
                } else {
                    quote! {}
                };
                let default_insert = if let Some(d) = default_value {
                    quote! {
                        prop.insert("default".to_string(), serde_json::from_str(&#d));
                    }
                } else {
                    quote! {}
                };
                let items_insert = if json_ty == "array" {
                    let insert_min_len = if let Some(ml) = min_length {
                        quote! {
                            prop1.insert("minLength".to_string(), serde_json::Value::Number(*#ml));
                        }
                    } else {
                        quote! {}
                    };
                    quote! {
                        let mut prop1 = serde_json::Map::new();
                        prop1.insert("type".to_string(), serde_json::Value::String(#item_ty.to_owned()));
                        #insert_min_len
                        prop.insert("items".to_owned(), serde_json::Value::Object(prop1));
                    }
                } else {
                    quote! {}
                };
                entries.push(quote! {
                    let mut prop = serde_json::Map::new();
                    prop.insert("type".to_string(), serde_json::Value::String(#json_ty.to_string()));
                    #desc_insert
                    #min_items_insert
                    #default_insert
                    #items_insert
                    #default_insert
                    #minimum_insert
                    props.insert(#fname.to_string(), serde_json::Value::Object(prop));
                });
            }
        }
    }

    // let required_array = required_fields.iter().map(|f| quote! { #f });
    let required_array = required_fields
        .iter()
        .map(|f| quote! { serde_json::Value::String(#f.to_string()) });
    let required_fields = if required_fields.len() > 0 {
        quote! {
            obj.insert("required".to_string(), serde_json::Value::Array(vec![#(#required_array),*]));
        }
    } else {
        quote! {}
    };
    let expanded = quote! {
        impl OpenAISchema for #ident {
            fn schema() -> serde_json::Value {
                let mut props = serde_json::Map::new();
                #(#entries)*

                let mut obj = serde_json::Map::new();
                obj.insert("type".to_string(), serde_json::Value::String("object".to_string()));
                obj.insert("properties".to_string(), serde_json::Value::Object(props));
                #required_fields
                // let required_array = required_fields.iter().map(|f| quote! { serde_json::Value::String(f.to_string()) });
                serde_json::Value::Object(obj)
            }
        }
    };

    TokenStream::from(expanded)
}

// #[proc_macro_derive(OpenAITool, attributes(tool_name, tool_description))]
// pub fn derive_openai_tool(input: TokenStream) -> TokenStream {
//     let input = parse_macro_input!(input as DeriveInput);
//     let ident = &input.ident;

//     // default name/description = struct name
//     let mut tool_name = ident.to_string();
//     let mut tool_desc = "No description".to_string();

//     // parse attributes #[tool_name = "..."] #[tool_description = "..."]
//     for attr in input.attrs.iter() {
//         if let Ok(Meta::NameValue(MetaNameValue { path, value, .. })) = attr.parse_args() {
//             if path.is_ident("tool_name") {
//                 if let Expr::Lit(ExprLit {
//                     lit: Lit::Str(litstr),
//                     ..
//                 }) = value
//                 {
//                     tool_name = litstr.value();
//                 }
//             } else if path.is_ident("tool_description") {
//                 if let Expr::Lit(ExprLit {
//                     lit: Lit::Str(litstr),
//                     ..
//                 }) = value
//                 {
//                     tool_desc = litstr.value();
//                 }
//             }
//         }
//     }

//     let expanded = quote! {
//         impl OpenAITool for #ident {
//             fn name() -> &'static str {
//                 #tool_name
//             }
//             fn description() -> &'static str {
//                 #tool_desc
//             }
//             fn parameters() -> serde_json::Value {
//                 use schemars::JsonSchema;
//                 use schemars::schema_for;

//                 let schema = schema_for!(#ident);
//                 let mut value = serde_json::to_value(&schema.schema).unwrap();

//                 // Strip OpenAI-incompatible fields
//                 if let serde_json::Value::Object(mut map) = value {
//                     let mut filtered = serde_json::Map::new();
//                     if let Some(props) = map.remove("properties") {
//                         filtered.insert("properties".to_string(), props);
//                     }
//                     if let Some(req) = map.remove("required") {
//                         filtered.insert("required".to_string(), req);
//                     }
//                     if let Some(ty) = map.remove("type") {
//                         filtered.insert("type".to_string(), ty);
//                     }
//                     serde_json::Value::Object(filtered)
//                 } else {
//                     value
//                 }
//             }
//         }
//     };

//     TokenStream::from(expanded)
// }

/// 解析宏属性的结构体
struct OpenAIToolArgs {
    // name: String,
    description: String,
}

impl Parse for OpenAIToolArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        // let mut name = None;
        let mut description = None;

        while !input.is_empty() {
            let ident: syn::Ident = input.parse()?;
            input.parse::<Token![=]>()?;
            let lit: LitStr = input.parse()?;

            // if ident == "name" {
            //     name = Some(lit.value());
            // } else
            if ident == "description" {
                description = Some(lit.value());
            }

            if input.peek(Token![,]) {
                input.parse::<Token![,]>()?;
            }
        }

        Ok(OpenAIToolArgs {
            // name: name.ok_or_else(|| input.error("Missing 'name' attribute"))?,
            description: description
                .ok_or_else(|| input.error("Missing 'description' attribute"))?,
        })
    }
}

#[proc_macro_attribute]
pub fn openai_tool(attr: TokenStream, item: TokenStream) -> TokenStream {
    // 解析属性参数
    let args = parse_macro_input!(attr as OpenAIToolArgs);
    // let name_str = &args.name;
    let desc_str = &args.description;

    // 解析函数定义
    let input_fn = parse_macro_input!(item as ItemFn);
    let fn_ident = &input_fn.sig.ident;
    let name_str = fn_ident.to_string();
    let fn_vis = &input_fn.vis;
    let fn_attrs = &input_fn.attrs;
    let fn_block = &input_fn.block;
    let fn_sig = &input_fn.sig;

    // 提取参数信息
    let arg_type = match input_fn.sig.inputs.first() {
        Some(FnArg::Typed(pat_type)) => &pat_type.ty,
        _ => panic!("Function must have at least one argument"),
    };

    // 创建 schema 函数名
    let schema_ident = Ident::new(&format!("{}_toolchain_schema", fn_ident), fn_ident.span());

    // 生成 schema 函数
    let schema_fn = quote! {
        #fn_vis fn #schema_ident() -> serde_json::Value {
            use serde_json::json;

            // 获取参数类型名称
            let arg_type_name = stringify!(#arg_type);
            let param_schema = <#arg_type as OpenAISchema>::schema();

            // 构建符合 OpenAI 规范的函数 schema
            let schema = json!({"type": "function","function": {"name": #name_str,"description": #desc_str,"parameters": param_schema}});
            schema
            // serde_json::to_string(&schema).expect("Failed to serialize schema")
        }
    };

    let name_ident = Ident::new(&format!("{}_toolchain_name", fn_ident), fn_ident.span());

    let name_fn = quote! {
        #fn_vis fn #name_ident() -> String {
            #name_str.to_owned()
        }
    };

    let desc_ident = Ident::new(&format!("{}_toolchain_desc", fn_ident), fn_ident.span());

    let desc_fn = quote! {
        #fn_vis fn #desc_ident() -> String {
            #desc_str.to_owned()
        }
    };

    // 组合原始函数和 schema 函数
    TokenStream::from(quote! {
        #(#fn_attrs)*
        #fn_sig {
            #fn_block
        }

        #name_fn
        #desc_fn
        #schema_fn
    })
}
