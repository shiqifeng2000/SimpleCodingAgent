//! `routes` 为路由模块，负责工程中的http以及ws请求的路由匹配，路由保护，静态文件指向等规则
//!
use crate::http;
use crate::ws;
use actix_web::web;

/// 总路由
pub fn routes(cfg: &mut web::ServiceConfig) {
    let factory = web::scope("")
        // .service(web::resource("/ws").to(ws::handle_ws))
        // .service(handler::start_task)
        // .service(handler::stop_task)
        // .route("/echo", web::get().to(echo)))
        .service(web::resource("/ws").route(web::get().to(ws::handle_ws)))
        .service(http::get_sessions)
        .service(http::get_history)
        .service(http::static_file());
    // .service(handler::inter_progress)
    // .service(handler::matrix_progress)
    // .service(handler::get_status)
    // .service(handler::convert)
    // .service(handler::storage_file())

    cfg.service(factory);
}

// pub fn static_routes(cfg: &mut web::ServiceConfig) {
//     cfg.service(
//         web::scope("")
//             .guard(guard::Get())
//             .service(handler::files::main)
//             .service(handler::files::static_file()),
//     );
// }
