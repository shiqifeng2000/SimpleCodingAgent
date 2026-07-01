//! `http` 为http接口管理，负责相应端侧发起的http请求
use crate::ws::{JSessions, WsSession};
use actix_files::Files;
use actix_web::{HttpResponse, Result, get, web};
use anyhow::anyhow;
use common::tokio_read_lock;
use common::utils::STATIC_PATH;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

// #[get("/tasks")]
// pub async fn get_tasks(manager: web::Data<RwLock<XTaskManager>>) -> Result<HttpResponse, VCError> {
//     let m = &manager.try_read()?;
//     Ok(HttpResponse::Ok().json(json!({"success": true, "tasks":m.deref()})))
// }
#[get("/sessions")]
pub async fn get_sessions(
    jsessions: web::Data<JSessions>,
) -> Result<HttpResponse, actix_web::Error> {
    if let Ok(s) = tokio_read_lock!(jsessions.sessions, 1000) {
        return Ok(HttpResponse::Ok().json(
            json!({"success": true, "sessions":s.iter().map(|(k,v)|(k.to_string(),v)).collect::<HashMap<String,&WsSession>>()}),
        ));
    }
    Ok(HttpResponse::Ok()
        .json(json!({"success": false, "message": "failed to fetch session lock"})))
}
/// get_history 用于查询某个sid/tid下的历史记录，字符串，如果输入*，则会表示所有记录，如果不是*则必须保证sid/tid时uuid_v4格式
#[get("/session")]
pub async fn get_history(
    param: web::Query<JSessionParam>,
    jsessions: web::Data<JSessions>,
) -> Result<HttpResponse, actix_web::Error> {
    let sid_query = if let Some(s) = &param.sid {
        Uuid::from_str(s.trim()).ok()
    } else {
        None
    };
    let tid_query = if let Some(t) = &param.tid {
        Uuid::from_str(t.trim()).ok()
    } else {
        None
    };
    let history = jsessions.get_history(sid_query, tid_query).await;
    Ok(HttpResponse::Ok().json(json!({"success": true, "history": history})))
}
#[derive(Deserialize)]
struct JSessionParam {
    sid: Option<String>,
    tid: Option<String>,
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

pub fn static_file() -> Files {
    Files::new("/", &*STATIC_PATH).use_last_modified(true)
}

// pub fn storage_file() -> Files {
//     Files::new("/storage", &*STORAGE_PATH).use_last_modified(true)
// }

// pub fn doc_file() -> Files {
//     Files::new("/document", "./target/doc").use_last_modified(true)
// }
