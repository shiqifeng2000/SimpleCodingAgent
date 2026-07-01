// use std::io::Write;
use anyhow::{Result, anyhow};
use chardetng::EncodingDetector;
use lazy_static::lazy_static;
use log::LevelFilter;
use log4rs::{
    Config,
    append::{
        console::ConsoleAppender,
        rolling_file::{
            RollingFileAppender,
            policy::compound::{
                CompoundPolicy, roll::fixed_window::FixedWindowRoller, trigger::size::SizeTrigger,
            },
        },
    },
    config::{Appender, Logger, Root},
    encode::pattern::PatternEncoder,
};
use rayon::iter::{ParallelBridge, ParallelIterator};
use serde::{Deserialize, Serialize};
use std::io::Read;
use std::{
    ffi::{CStr, CString, c_char},
    fs,
    io::Write,
    path::Path,
};
use walkdir::WalkDir;

pub const MEMORY_SEP: &str = "\n==================shiqifeng@boe.com.cn==================\n";
lazy_static! {
    pub static ref CONFIGFILE: String =
        std::env::var("CONFIGFILE").unwrap_or("./config.yaml".to_owned());
    pub static ref LOG_PATH: String = std::env::var("LOG_PATH").unwrap_or("./log".to_string());
    pub static ref CONFIGURATIONS: JiaBroConfig = {
        let mut configurations = JiaBroConfig::default();
        if let Ok(mut fs) = std::fs::File::open(&*CONFIGFILE) {
            let mut data = vec![];
            if fs.read_to_end(&mut data).is_ok() {
                if let Ok(v) = serde_yaml::from_slice::<JiaBroConfig>(&data) {
                    configurations = v;
                }
            }
        }
        configurations
    };
    pub static ref MAX_TOKEN: usize = CONFIGURATIONS
        .llm
        .max_token
        .as_ref()
        .map(|v| *v)
        .unwrap_or(32768);
    pub static ref MAX_MESSAGES: usize = CONFIGURATIONS
        .llm
        .max_messages
        .as_ref()
        .map(|v| *v)
        .unwrap_or(1000);
    pub static ref MCP_CONFIG: String = CONFIGURATIONS
        .path
        .mcp_config
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("./mcp_setting.json".to_string());
    pub static ref TOOLCALL_TIMEOUT: u64 = CONFIGURATIONS.agent.toolcall_timeout.unwrap_or(60000);
    pub static ref CONFIRM_TIMEOUT: u64 = CONFIGURATIONS.agent.confirm_timeout.unwrap_or(30000);
    pub static ref ROAMING: String = CONFIGURATIONS
        .path
        .roaming
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or(".jiabro".to_string());
    pub static ref GITSTORE: String = CONFIGURATIONS
        .path
        .gitstore
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or(".gitstore".to_string());
    pub static ref MEMSTORE: String = CONFIGURATIONS
        .path
        .memstore
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or(".memstore".to_string());
    pub static ref UPLOADDIR: String = CONFIGURATIONS
        .path
        .uploader
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or(".tmp".to_owned());
    pub static ref AGENTNAME: String = CONFIGURATIONS.agent.name.clone();
    pub static ref PREFERENCE: String = CONFIGURATIONS
        .path
        .preference
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("config.yaml".to_string());
    pub static ref STATIC_PATH: String = CONFIGURATIONS
        .path
        .static_path
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("./static".to_string());
    pub static ref OPENAI_BASE_URL: String = CONFIGURATIONS
        .llm
        .openai_base_url
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("https://dashscope.aliyuncs.com/compatible-mode/v1".to_owned());
    pub static ref OPENAI_API_KEY: String = CONFIGURATIONS
        .llm
        .openai_api_key
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("sk-77355805e0e845439f6b340b485fc1e4".to_owned());
    pub static ref OPENAI_MODEL: String = CONFIGURATIONS
        .llm
        .openai_model
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("qwen3-coder-plus".to_owned());
    pub static ref PLAN_MODEL: String = CONFIGURATIONS
        .llm
        .plan_model
        .as_ref()
        .map(|v| v.clone())
        .unwrap_or("/GLM4".to_owned());
    pub static ref LLM_CONTINURATION: Vec<String> = CONFIGURATIONS
        .llm
        .continuration
        .as_ref()
        .map(|v| v.clone())
        .map(|v| v.split(",").map(|s| s.to_string()).collect())
        .unwrap_or(vec![]);
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroConfig {
    pub agent: JiaBroApp,
    pub path: JiaBroPath,
    pub llm: JiaBroLLM,
    pub prompts: JiaBroPrompt,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroApp {
    pub name: String,
    pub toolcall_timeout: Option<u64>,
    pub confirm_timeout: Option<u64>,
    pub port: Option<String>,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroPath {
    pub roaming: Option<String>,
    pub gitstore: Option<String>,
    pub memstore: Option<String>,
    pub uploader: Option<String>,
    pub static_path: Option<String>,
    pub preference: Option<String>,
    pub mcp_config: Option<String>,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroLLM {
    pub openai_base_url: Option<String>,
    pub openai_api_key: Option<String>,
    pub openai_model: Option<String>,
    pub plan_model: Option<String>,
    pub max_token: Option<usize>,
    pub max_messages: Option<usize>,
    pub continuration: Option<String>,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroPrompt {
    pub text: JiaBroPromptText,
    pub template: JiaBroPromptTemplate,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroPromptText {
    pub system_prompt: Option<String>,
    pub assist_confirm_prompt: Option<String>,
    pub summary_chat_prompt: Option<String>,
    pub whotospeak_prompt: Option<String>,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct JiaBroPromptTemplate {
    pub user_env_prompt: Option<String>,
    pub webfetch_prompt: Option<String>,
    pub summary_tool_prompt: Option<String>,
    pub summary_shell_prompt: Option<String>,
    pub correct_unescape_prompt: Option<String>,
    pub correct_param_prompt: Option<String>,
    pub error_salvation_prompt: Option<String>,
}
// lazy_static! {
//     pub static ref MAX_TOKEN: usize = std::env::var("MAX_TOKEN")
//         .map(|v| v.parse::<usize>().unwrap_or(32768))
//         .unwrap_or(32768);
//     pub static ref LOGGER: String = std::env::var("LOGGER").unwrap_or("./log4rs.yaml".to_string());
//     pub static ref MCP_CONFIG: String =
//         std::env::var("MCP_CONFIG").unwrap_or("./mcp_setting.json".to_string());
//     pub static ref TOOKCALL_TIMEOUT: u64 = std::env::var("TOOKCALL_TIMEOUT")
//         .map(|v| v.parse::<u64>().unwrap_or(60000))
//         .unwrap_or(60000);
//     pub static ref CONFIRM_TIMEOUT: u64 = std::env::var("CONFIRM_TIMEOUT")
//         .map(|v| v.parse::<u64>().unwrap_or(30000))
//         .unwrap_or(30000);
//     pub static ref LOG_PATH: String = std::env::var("LOG_PATH").unwrap_or("./log".to_string());
//     pub static ref ROAMING: String = std::env::var("ROAMING").unwrap_or(".jiabro".to_string());
//     pub static ref GITSTORE: String = std::env::var("GITSTORE").unwrap_or(".gitstore".to_string());
//     pub static ref MEMSTORE: String = std::env::var("MEMSTORE").unwrap_or(".memstore".to_string());
//     pub static ref UPLOADDIR: String =
//         std::env::var("UPLOADDIR").unwrap_or(".tmp".to_owned());
//     pub static ref AGENTNAME: String = std::env::var("AGENTNAME").unwrap_or("jiabro".to_string());
//     pub static ref PREFERENCE: String =
//         std::env::var("PREFERENCE").unwrap_or("config.yaml".to_string());
//     pub static ref STATIC_PATH: String =
//         std::env::var("STATIC_PATH").unwrap_or("./static".to_string());
//     // pub static ref MEMORY: String = std::env::var("MEMORY").unwrap_or("memory.jsonl".to_string());
//     pub static ref OPENAI_BASE_URL: String = std::env::var("OPENAI_BASE_URL")
//         .unwrap_or("https://dashscope.aliyuncs.com/compatible-mode/v1".to_owned());
//     pub static ref OPENAI_API_KEY: String =
//         std::env::var("OPENAI_API_KEY").unwrap_or("sk-77355805e0e845439f6b340b485fc1e4".to_owned());
//     pub static ref OPENAI_MODEL: String =
//         std::env::var("OPENAI_MODEL").unwrap_or("qwen3-coder-plus".to_owned());
//     pub static ref PLAN_MODEL: String =
//         std::env::var("PLAN_MODEL").unwrap_or("/GLM4".to_owned());
//     pub static ref LLM_CONTINUATION: Vec<String> =
//         std::env::var("LLM_CONTINUATION").map(|v|v.split(",").map(|s|s.to_string()).collect()).unwrap_or(vec![]);
// }
pub fn snake_to_camel(s: &str) -> String {
    let mut camel = String::new();
    let mut capitalize_next = false;
    let mut first_char = true;

    for c in s.chars() {
        if c == '_' {
            capitalize_next = true;
        } else if capitalize_next {
            camel.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else if first_char {
            camel.push(c.to_ascii_lowercase());
            first_char = false;
        } else {
            camel.push(c);
        }
    }

    camel
}

pub fn shrink_to_fit(data: &[u8]) -> Option<(usize, String)> {
    let n = data.len();
    for i in 0..n {
        let rvt_n = n - i;
        if let Ok(d) = std::str::from_utf8(&data[..rvt_n]) {
            return Some((rvt_n, d.to_owned()));
        }
    }
    None
}

pub fn shrink_to_fit_with_detection(data: &[u8]) -> Option<(usize, String)> {
    let n = data.len();

    for i in 0..n {
        let rvt_n = n - i;
        let slice = &data[..rvt_n];

        // 自动检测编码
        let mut detector = EncodingDetector::new();
        detector.feed(slice, true);
        let encoding = detector.guess(None, true);

        // 解码
        let (cow, _, had_errors) = encoding.decode(slice);
        if had_errors {
            return None;
        }
        let result = cow.to_string();

        // 检查是否包含有效内容
        if !result.trim().is_empty() && result.chars().any(|c| !c.is_control()) {
            return Some((rvt_n, result));
        }
    }

    None
}

pub fn guess_decode_content(data: &[u8]) -> Option<String> {
    let mut detector = EncodingDetector::new();
    detector.feed(data, true);
    let encoding = detector.guess(None, true);
    let (cow, _, had_errors) = encoding.decode(data);
    if had_errors {
        return None;
    }
    Some(cow.to_string())
}

pub fn file_md5(path: &str) -> Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut ctx = md5::Context::new();
    std::io::copy(&mut file, &mut ctx)?;
    let hash = ctx.finalize();
    Ok(format!("{:x}", hash))
}

pub fn str_md5(data: &str) -> Result<String> {
    let mut ctx = md5::Context::new();
    ctx.write_all(data.as_bytes())?;
    let hash = ctx.finalize();
    Ok(format!("{:x}", hash))
    // Ok(String::from_utf8(md5::compute(data.as_bytes()).to_vec())?)
}

pub fn parallel_copy<P: AsRef<Path>>(src: &P, dst: &P, skips: &Vec<String>) -> Result<()> {
    let src = src.as_ref();
    let dst = dst.as_ref();
    if !dst.exists() {
        std::fs::create_dir_all(dst)?;
    }
    WalkDir::new(src)
        .into_iter()
        .filter_map(|e| e.ok())
        .par_bridge() // Convert to parallel iterator
        .try_for_each(|entry| {
            let path = entry.path();
            let rel_path = path.strip_prefix(src)?;
            // if rel_path_rst.is_err() {
            //     return Err(rel_path_rst.err().unwrap());
            // }
            // let rel_path = rel_path_rst.unwrap();
            if skips.contains(&rel_path.to_string_lossy().to_string()) {
                return Ok::<(), anyhow::Error>(());
            }
            // let dest_path = PathBuf::from_str(dst).join(rel_path);
            let dest_path = dst.join(rel_path);
            if path.is_dir() {
                if !dest_path.exists() {
                    let _ = fs::create_dir_all(dest_path);
                }
            } else if path.is_symlink() {
                let target = fs::read_link(&path)?;
                let mut should_recreate = true;
                if dest_path.exists() && dest_path.is_symlink() {
                    let dst_target = fs::read_link(&dest_path)?;
                    should_recreate = target != dst_target;
                }
                if should_recreate {
                    if dest_path.exists() {
                        if target.is_dir() {
                            std::fs::remove_dir_all(&dest_path)?;
                        } else {
                            std::fs::remove_file(&dest_path)?;
                        }
                    }
                    #[cfg(unix)]
                    std::os::unix::fs::symlink(&target, dest_path)?;
                    #[cfg(windows)]
                    {
                        if target.is_dir() {
                            std::os::windows::fs::symlink_dir(&target, dest_path)?;
                        } else {
                            std::os::windows::fs::symlink_file(&target, dest_path)?;
                        }
                    }
                }
            } else {
                let _ = fs::copy(path, dest_path).map(|_| ());
            }
            Ok(())
        })
        .map_err(anyhow::Error::from)
}

pub fn c_str_to_string_uncheck(c_str: *const c_char) -> String {
    unsafe { CStr::from_ptr(c_str) }
        .to_str()
        .unwrap()
        .to_string()
}

pub fn c_str_to_string(c_str: *const c_char) -> Result<String> {
    Ok(unsafe { CStr::from_ptr(c_str) }
        .to_str()
        .map(|v| v.to_owned())?)
}

pub fn str_to_c_str(str: &str) -> CString {
    CString::new(str).expect("could not alloc CString")
}

pub fn string_to_c_str(str: String) -> CString {
    CString::new(&str[..]).expect("could not alloc CString")
}
pub fn build_rolling_appender(name: &str, path: &Path) -> Result<RollingFileAppender> {
    let trigger = Box::new(SizeTrigger::new(100 * 1024 * 1024));
    let roller_count = 30;
    let roller_base = 0;
    let roller = Box::new(
        FixedWindowRoller::builder()
            .base(roller_base)
            .build(
                &format!("log/compressed-{name}-log-{{}}-.log"),
                roller_count,
            )
            .unwrap(),
    );
    let compound_policy = Box::new(CompoundPolicy::new(trigger, roller));
    Ok(RollingFileAppender::builder()
        .encoder(Box::new(PatternEncoder::new(&format!(
            "[{}] {{d}} - {{l}} - {{t}} - {{m}}{{n}}",
            name.to_uppercase()
        ))))
        .build(path.join(format!("{name}.log")), compound_policy)?)
}
pub fn init_logger(logger: &str) -> Result<()> {
    let log_folder = Path::new(logger);
    if log_folder.is_file() {
        return Err(anyhow!("logger {logger} should be dir"));
    }
    if !log_folder.exists() {
        let _ = std::fs::create_dir_all(log_folder)?;
    }
    let stdout = ConsoleAppender::builder()
        .encoder(Box::new(PatternEncoder::new(
            "[CONSOLE] {d} - {l} - {t} - {m}{n}",
        )))
        .build();
    let app_appender = build_rolling_appender("app", log_folder)?;
    let debug_appender = build_rolling_appender("debug", log_folder)?;
    let http_appender = build_rolling_appender("http", log_folder)?;

    // .logger(Logger::builder().build("app::backend::db", LevelFilter::Info))
    let config = Config::builder()
        .appender(Appender::builder().build("stdout", Box::new(stdout)))
        .appender(Appender::builder().build("app", Box::new(app_appender)))
        .appender(Appender::builder().build("debug", Box::new(debug_appender)))
        .appender(Appender::builder().build("http", Box::new(http_appender)))
        .logger(
            Logger::builder()
                .appender("app")
                .additive(false)
                .build("app", LevelFilter::Info),
        )
        .logger(
            Logger::builder()
                .appender("debug")
                .additive(false)
                .build("debug", LevelFilter::Debug),
        )
        .logger(
            Logger::builder()
                .appender("http")
                .additive(false)
                .build("http", LevelFilter::Debug),
        )
        .build(Root::builder().appender("app").build(LevelFilter::Debug))?;
    log4rs::init_config(config)?;
    Ok(())
}

#[macro_export]
macro_rules! tokio_read_buf_stdio {
    ( $x:expr, $z:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_read_stdio locked"))}
            m = $x.read_buf($z)=> {Ok(m)}
        }
    }};
}
#[macro_export]
macro_rules! tokio_rcv_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_rcv_lock timeout"))}
            m = $x.recv()=> {Ok(m)}
        }
    }};
}
#[macro_export]
macro_rules! tokio_mutex_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_mutex_lock locked"))}
            m = $x.lock()=> {Ok(m)}
        }
    }};
}
#[macro_export]
macro_rules! tokio_read_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_read_lock locked"))}
            m = $x.read()=> {Ok(m)}
        }
    }};
}

#[macro_export]
macro_rules! tokio_write_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_write_lock locked"))}
            m = $x.write()=> {Ok(m)}
        }
    }};
}

#[macro_export]
macro_rules! tokio_stream_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_mutex_lock locked"))}
            m = $x.next()=> {Ok(m)}
        }
    }};
}

#[macro_export]
macro_rules! tokio_any_lock {
    ( $x:expr, $y:expr ) => {{
        let timeout = tokio::time::sleep(Duration::from_millis($y));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {Err(anyhow!("tokio_any_lock locked"))}
            m = $x => {Ok(m)}
        }
    }};
}

// #[macro_export]
// macro_rules! tokio_any_branch_lock {
//     // ($timeout_ms:expr, $($arg:expr),+) => {{
//     ($timeout_ms:expr, $($fut:expr),+ $(,)?) => {{
//         let timeout = tokio::time::sleep(Duration::from_millis($timeout_ms));
//         tokio::pin!(timeout);
//         tokio::select! {
//             _ = timeout.as_mut() => {Err(anyhow!("tokio_any_lock locked"))}
//             $(
//                 res = $fut => {
//                     Ok(res)
//                 },
//             )+
//         }
//     }};
// }

#[macro_export]
macro_rules! io_read {
    ( $x:expr) => {{
        let mut data = vec![];
        match std::fs::File::open($x) {
            Ok(mut fs) => {
                let _ = fs.read_to_end(&mut data);
                Ok(data)
            }
            Err(e) => Err(e),
        }
    }};
}

#[macro_export]
macro_rules! toolcall_output {
    ( $x:expr, $y:expr ) => {{
        let value = match $x {
            Ok(v) => json!({"output":v}),
            Err(e) => json!({"error": format!("{} param schema err {}",$y, e.to_string())})
        };
        value.to_string()
    }};
}

#[macro_export]
macro_rules! to_text {
    ( $x:expr ) => {{
        match serde_json::to_string(&$x) {
            Ok(x) => x,
            Err(e) => format!("{}", e.to_string()),
        }
    }};
}
