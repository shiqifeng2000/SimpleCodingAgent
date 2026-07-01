//! `midware` 中间件模块，用于进行鉴权或单点登陆，跨域，第三方storage集成等
use actix_cors::Cors;
use actix_web::http;

/// 默认中间件，用于跨与请求和timeout设置
pub fn default() -> Cors {
    Cors::permissive()
        // .allowed_origin("All")
        // .send_wildcard()
        // .allowed_origin("http://10.10.86.54:8081/")
        .allowed_methods(vec!["GET", "POST", "OPTIONS"])
        .allowed_headers(vec![
            http::header::ACCEPT,
            http::header::AUTHORIZATION,
            http::header::CONTENT_TYPE,
        ])
        .max_age(3600)
}
