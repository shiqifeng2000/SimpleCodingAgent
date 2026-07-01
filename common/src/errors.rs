//! `errors` 为错误处理模块，该工程设计为所有错误集中处理，处理过程为本模块内容
use actix::MailboxError;
use actix_web::{
    HttpResponse, ResponseError, error::BlockingError, http::header::InvalidHeaderValue,
};

use log4rs::config::runtime::ConfigErrors;
use serde_json::json;
use std::{fmt::Debug, sync::Arc};

#[derive(Debug, Default, Clone)]
pub struct JError {
    pub msg: String,
    pub code: i32,
}

impl JError {
    pub fn new(msg: &str) -> Self {
        let mut e = Self::default();
        e.msg = msg.to_owned();
        e.code = -1;
        e
    }

    pub fn new_with_code(msg: &str, code: i32) -> Self {
        let mut e = Self::default();
        e.msg = msg.to_owned();
        e.code = code;
        e
    }
}

impl std::fmt::Display for JError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.msg)
    }
}

unsafe impl Send for JError {}

impl From<std::io::Error> for JError {
    fn from(error: std::io::Error) -> Self {
        JError::new(&error.to_string())
    }
}
impl From<std::env::VarError> for JError {
    fn from(error: std::env::VarError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<std::string::FromUtf8Error> for JError {
    fn from(error: std::string::FromUtf8Error) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<std::num::ParseIntError> for JError {
    fn from(error: std::num::ParseIntError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<std::array::TryFromSliceError> for JError {
    fn from(error: std::array::TryFromSliceError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<serde_json::Error> for JError {
    fn from(error: serde_json::Error) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<ConfigErrors> for JError {
    fn from(error: ConfigErrors) -> Self {
        JError::new(&error.to_string())
    }
}
impl From<tokio::sync::mpsc::error::SendError<JError>> for JError {
    fn from(error: tokio::sync::mpsc::error::SendError<JError>) -> Self {
        JError::new(&error.to_string())
    }
}
impl From<tokio::sync::broadcast::error::SendError<Arc<std::os::raw::c_void>>> for JError {
    fn from(error: tokio::sync::broadcast::error::SendError<Arc<std::os::raw::c_void>>) -> Self {
        JError::new(&error.to_string())
    }
}
impl From<tokio::sync::broadcast::error::SendError<JError>> for JError {
    fn from(error: tokio::sync::broadcast::error::SendError<JError>) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<tokio::task::JoinError> for JError {
    fn from(error: tokio::task::JoinError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<tokio::sync::TryLockError> for JError {
    fn from(error: tokio::sync::TryLockError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<actix_web::Error> for JError {
    fn from(error: actix_web::Error) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<InvalidHeaderValue> for JError {
    fn from(error: InvalidHeaderValue) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<chrono::ParseError> for JError {
    fn from(error: chrono::ParseError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<MailboxError> for JError {
    fn from(error: MailboxError) -> Self {
        JError::new(&error.to_string())
    }
}

impl From<BlockingError> for JError {
    fn from(error: BlockingError) -> Self {
        JError::new(&error.to_string())
    }
}
impl From<anyhow::Error> for JError {
    fn from(error: anyhow::Error) -> Self {
        JError::new(&error.to_string())
    }
}
// impl From<ErrorStack> for JError {
//     fn from(error: ErrorStack) -> Self {
//         JError::new(&error.to_string())
//     }
// }
impl ResponseError for JError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::Ok().json(json!({"success": false, "message": self.msg, "code": self.code,}))
    }
}
impl std::error::Error for JError {}

#[macro_export]
macro_rules! eerr {
    ($($arg:tt)*) => {{
        let msg = format!($($arg)*);
        JError::new(&msg)
    }}
}

#[macro_export]
macro_rules! ecode {
    ($x:expr, $($arg:tt)*) => {{
        let msg = format!($($arg)*);
        JError::new_with_code(&msg, $x)
    }}
}

#[macro_export]
macro_rules! elogger {
    ( $x:expr ) => {{
        $x.map_err(|e| {
            let module = module_path!();
            let file = file!();
            let line = line!();
            log::error!("module: {module} -> file: {file} -> line: {line}");
            log::error!("error: {:?}", e);
            e
        })
        // XError::logger($x)
    }};
}
