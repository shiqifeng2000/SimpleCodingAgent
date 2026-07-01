//! `http` 为http接口管理，负责相应端侧发起的http请求
use crate::ws::{JSessions, WsSession};
use actix_files::Files;
use actix_web::{HttpResponse, Result, delete, get, web};
use anyhow::anyhow;
use common::tokio_read_lock;
use common::utils::STATIC_PATH;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

// #[get("/tasks")]
// pub async fn get_tasks(manager: web::Data<RwLock<XTaskManager>>) -> Result<HttpResponse, VCError> {
//     let m = &manager.try_read()?;
//     Ok(HttpResponse::Ok().json(json!({"success": true, "tasks":m.deref()})))
// }

/// api: /sessions
///
/// Method: GET
///
/// desc: 获取会话信息
#[get("/sessions")]
pub async fn get_sessions(
    jsessions: web::Data<JSessions>,
) -> Result<HttpResponse, actix_web::Error> {
    if let Ok(s) = tokio_read_lock!(jsessions.sessions, 1000) {
        return Ok(HttpResponse::Ok().json(
            json!({"success": true, "version": jsessions.version,"sessions":s.iter().map(|(k,v)|(k.to_string(),v)).collect::<HashMap<String,&WsSession>>()}),
        ));
    }
    Ok(HttpResponse::Ok()
        .json(json!({"success": false, "message": "failed to fetch session lock"})))
}
/// 强制杀死进程
#[delete("/killme")]
pub async fn killme() -> Result<HttpResponse, actix_web::Error> {
    std::process::exit(0);
}
/// api: /history
///
/// Method: GET
///
/// param: [`JSessionParam`]
///
/// desc: 用于查询某个会话sid/tid下的历史记录，字符串，必须保证sid/tid时uuid_v4格式
#[get("/history")]
pub async fn get_history(
    param: web::Query<JSessionParam>,
    jsessions: web::Data<JSessions>,
) -> Result<HttpResponse, actix_web::Error> {
    let JSessionParam {
        sid,
        tid,
        workspace,
    } = param.into_inner();
    let sid = sid.as_ref().map(|v| Uuid::from_str(v).ok()).unwrap_or(None);
    let tid = tid.as_ref().map(|v| Uuid::from_str(v).ok()).unwrap_or(None);
    let history = jsessions.get_history(workspace, sid, tid).await;
    Ok(HttpResponse::Ok().json(json!({"success": true, "history": history})))
}
/// ws会话历史查询条件
#[derive(Deserialize)]
pub struct JSessionParam {
    /// 会话id
    pub sid: Option<String>,
    /// 任务id
    pub tid: Option<String>,
    /// 工作路径，在没有任何连接或者没有提供sid/tid时，按工作区进行搜索
    pub workspace: Option<String>,
    // /// 工作模式，0 简单模式(缺省)，1 严格模式，2 兼容模式
    // mode: Option<i32>,
}
// #[get("/")]
// pub async fn idx_file(req: HttpRequest) -> Result<HttpResponse> {
//     let idx_pth = Path::new(&*STATIC_PATH).join("index.html");
//     let mut res: HttpResponse = NamedFile::open(idx_pth)?.into_response(&req);
//     (&mut res).head_mut().headers_mut().insert(
//         http::header::HeaderName::from_static("cache-control"),
//         http::header::HeaderValue::from_static("private, no-cache, no-store, must-revalidate"),
//     );
//     Ok(res)
// }

/// desc: 静态文件目录，默认放在static文件夹下
pub fn static_file() -> Files {
    let Ok(static_path) = PathBuf::from_str(&*STATIC_PATH);
    if !static_path.exists() {
        let _ = std::fs::create_dir_all(&static_path);
    }

    Files::new("/", &*STATIC_PATH).use_last_modified(true)
}

// pub fn storage_file() -> Files {
//     Files::new("/storage", &*STORAGE_PATH).use_last_modified(true)
// }

// pub fn doc_file() -> Files {
//     Files::new("/document", "./target/doc").use_last_modified(true)
// }
