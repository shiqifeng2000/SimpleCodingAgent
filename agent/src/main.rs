//! `agent` 智能体http服务启动入口，负责初始化变量，并启动http服务
use actix_web::{App, HttpServer, middleware, web};
use agent::routes::routes;
use agent::{
    midware,
    utils::{self, SERVER_PORT},
    ws::JSessions,
};
use common::utils::CONFIGURATIONS;
use dotenv::dotenv;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();
    dotenv::dotenv().ok();
    common::utils::init_logger(&*common::utils::LOG_PATH).expect("logger init failed");
    let pkg_version = env!("CARGO_PKG_VERSION");
    let git_sha = env!("VERGEN_GIT_SHA");
    let build_date = env!("VERGEN_BUILD_DATE");
    let version = format!("{pkg_version}.{git_sha}.build-{build_date}");
    println!("Ultra-Powerful Coding Agent, Version {version}");
    utils::print_banner(true);

    let sessions_data = web::Data::new(JSessions::new(version));
    // let reqwest_client = reqwest::Client::builder()
    //     .timeout(Duration::from_secs(3600))
    //     .danger_accept_invalid_certs(true)
    //     .build()
    //     .expect("reqwest init failed");
    let addr = format!(
        "0.0.0.0:{}",
        CONFIGURATIONS
            .agent
            .port
            .as_ref()
            .map(|v| v.clone())
            .unwrap_or(SERVER_PORT.to_string())
    );

    HttpServer::new(move || {
        App::new()
            // .app_data(web::Data::new(reqwest_client.clone()))
            .wrap(middleware::Logger::default())
            .wrap(midware::default())
            .app_data(sessions_data.clone())
            .configure(routes)
    })
    .bind(addr)?
    .run()
    .await
}
