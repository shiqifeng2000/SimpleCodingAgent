//! `utils` 为工具模块，放置常用的变量和方法
//!
use anyhow::{Result, anyhow};
use common::{
    elogger,
    utils::{GITSTORE, LOG_PATH, ROAMING},
};
use globset::{GlobSet, GlobSetBuilder};
use lazy_static::lazy_static;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    time::Duration,
};
const ENTRY_PREFIX: &str = "├───";
const LAST_ENTRY_PREFIX: &str = "└───";
const NON_LAST_ITEM_PREFIX: &str = "│   ";
const LAST_ITEM_PREFIX: &str = "    ";

/// app商标
pub const BANNER: &str = "
     ██╗██╗ █████╗ ██████╗ ██████╗  ██████╗ 
     ██║██║██╔══██╗██╔══██╗██╔══██╗██╔═══██╗
     ██║██║███████║██████╔╝██████╔╝██║   ██║
██   ██║██║██╔══██║██╔══██╗██╔══██╗██║   ██║
╚█████╔╝██║██║  ██║██████╔╝██║  ██║╚██████╔╝
 ╚════╝ ╚═╝╚═╝  ╚═╝╚═════╝ ╚═╝  ╚═╝ ╚═════╝ ";
/// app主色
pub const THEME: (u8, u8, u8) = (0x2d, 0xbf, 0xb8);
/// app辅色
pub const THEME_OPTION: (u8, u8, u8) = (0x83, 0xa3, 0x00);
/// app符号类颜色
pub const THEME_SYMBOL: (u8, u8, u8) = (0xab, 0x8a, 0xc1);
/// app文本类颜色，deprecated
pub const THEME_MID: (u8, u8, u8) = (0xfd, 0xbf, 0x35);
/// app错误类颜色
pub const THEME_ERR: (u8, u8, u8) = (0xff, 0x00, 0x00);
/// app背景颜色
pub const THEME_BG: (u8, u8, u8) = (0xaa, 0xaa, 0xaa);

/// 用户绘文字图标
pub const ICON_USER: &str = "🙋";
/// llm绘文字图标
pub const ICON_ASSITANT: &str = "🤖";
/// 工具确认绘文字图标
pub const ICON_TOOLCALL_APPROVAL: &str = "💬";
/// 工具绘文字图标
pub const ICON_TOOLCALL: &str = "🛠️";
/// 工具结果绘文字图标
pub const ICON_TOOLCALL_RESULT: &str = "📦";
/// 工具总结绘文字图标
pub const ICON_SUMMARY: &str = "📝";
/// 工具测试绘文字图标
pub const ICON_TEST: &str = "🧪";
/// 工具错误绘文字图标
pub const ICON_ERROR: &str = "❌";
/// 工具完毕绘文字图标
pub const ICON_CHECK: &str = "✅";
/// 工具通信绘文字图标
pub const ICON_WEBSOCKET: &str = "📡";

lazy_static! {
    // pub static ref MAX_TOKEN: usize = std::env::var("MAX_TOKEN")
    //     .map(|v| v.parse::<usize>().unwrap_or(32768))
    //     .unwrap_or(32768);
    // pub static ref LOGGER: String = std::env::var("LOGGER").unwrap_or("./log4rs.yaml".to_string());
    // pub static ref MCP_CONFIG: String = std::env::var("MCP_CONFIG").unwrap_or("./mcp_setting.json".to_string());
    // pub static ref TOOLCALL_TIMEOUT: u64 = std::env::var("TOOLCALL_TIMEOUT")
    //     .map(|v| v.parse::<u64>().unwrap_or(60000))
    //     .unwrap_or(60000);
    // pub static ref CONFIRM_TIMEOUT: u64 = std::env::var("CONFIRM_TIMEOUT")
    //     .map(|v| v.parse::<u64>().unwrap_or(30000))
    //     .unwrap_or(30000);
    // pub static ref LOG_PATH: String = std::env::var("LOG_PATH").unwrap_or("./log".to_string());
    // pub static ref ROAMING: String = std::env::var("ROAMING").unwrap_or(".jiabro".to_string());
    // pub static ref GITSTORE: String = std::env::var("GITSTORE").unwrap_or(".gitstore".to_string());
    // pub static ref PREFERENCE: String = std::env::var("PREFERENCE").unwrap_or("config.yaml".to_string());
    // pub static ref STATIC_PATH: String = std::env::var("STATIC_PATH").unwrap_or("./static".to_string());
    // pub static ref MEMORY: String = std::env::var("MEMORY").unwrap_or("memory.jsonl".to_string());
    // pub static ref OPENAI_BASE_URL: String = std::env::var("OPENAI_BASE_URL")
    //     .unwrap_or("https://dashscope.aliyuncs.com/compatible-mode/v1".to_owned());
    // pub static ref OPENAI_API_KEY: String =
    //     std::env::var("OPENAI_API_KEY").unwrap_or("sk-77355805e0e845439f6b340b485fc1e4".to_owned());
    // pub static ref OPENAI_MODEL: String =
    //     std::env::var("OPENAI_MODEL").unwrap_or("qwen3-coder-plus".to_owned());
    // pub static ref BOE_LLM_TOKEN: String =
    //     std::env::var("BOE_LLM_TOKEN").unwrap_or("e3f5425405fa4f53b52bd08f9dee636b".to_owned());
    // pub static ref OPENAI_CLIENT: async_openai::Client<OpenAIConfig> = {
    //     let mut client = async_openai::Client::with_config(
    //         OpenAIConfig::new()
    //             .with_api_key(&*OPENAI_API_KEY)
    //             .with_api_base(&*OPENAI_BASE_URL),
    //     );
    //     let http_client_builder = reqwest::Client::builder()
    //         .timeout(Duration::from_secs(10))
    //         .danger_accept_invalid_certs(true);
    //     // 自定义header
    //     let auth_value =
    //         reqwest::header::HeaderValue::from_str(&*BOE_LLM_TOKEN).expect("BOE token must be set");
    //     let mut headers = reqwest::header::HeaderMap::new();
    //     headers.insert("token", auth_value);
    //     let http_client = http_client_builder
    //         .default_headers(headers)
    //         .build()
    //         .unwrap();
    //     client = client.with_http_client(http_client);
    //     client
    // };
    /// 各个编程语言的标志性文件/文件夹，可用于扫描磁盘文件时快速判断可能需要的编程语言，并可对应配置/依赖/输出记录到gitignore或忽略扫描范围中
    pub static ref LANG_SPECS: HashMap<String, LangSpec> = {
        let mut result = HashMap::new();
        let nodejs_spec = LangSpec::new(
            vec!["package.json", "node_modules"],
            vec!["node_modules", "dist", "build", ".git"],
        );
        let java_spec = LangSpec::new(
            vec!["pom.xml", "build.gradle"],
            vec!["target", "build", ".gradle", ".git"],
        );
        let android_spec = LangSpec::new(
            vec!["**/AndroidManifest.xml", "build.gradle"],
            vec!["build", ".gradle", ".git"],
        );
        let rust_spec = LangSpec::new(
            vec!["Cargo.toml", "**/*.rs"],
            vec!["target", "debug", "release", ".git"],
        );
        let go_spec = LangSpec::new(
            vec!["go.mod", "go.sum", "**/*.go"],
            vec!["bin", "pkg", "vendor", ".git"],
        );
        let harmony_spec = LangSpec::new(
            vec!["config.json", "ohos_app"],
            vec!["ohos_app", "build", "node_modules", ".git"],
        );
        let cpp_spec = LangSpec::new(
            vec!["*.sln", "*.vcxproj", "**/*.cpp"],
            vec!["Debug", "Release", "x64", "ipch", ".git"],
        );
        let csharp_spec = LangSpec::new(
            vec!["*.sln", "*.csproj"],
            vec!["bin", "obj", "packages", ".git"]
        );
        result.insert("nodejs".to_owned(), nodejs_spec);
        result.insert("java".to_owned(), java_spec);
        result.insert("android".to_owned(), android_spec);
        result.insert("rust".to_owned(), rust_spec);
        result.insert("go".to_owned(), go_spec);
        result.insert("harmony".to_owned(), harmony_spec);
        result.insert("visualstudio_cpp".to_owned(), cpp_spec);
        result.insert("visualstudio_csharp".to_owned(), csharp_spec);
        result
    };
    /// 各个编程语言下的忽略目录
    pub static ref LANG_SKIPS: GlobSet = {
        let mut lang_skips = LANG_SPECS
            .iter()
            .map(|(_, v)| v.get_skips().clone())
            .flatten()
            .collect::<Vec<String>>();
        lang_skips.push(".*".to_owned());
        lang_skips.sort();
        lang_skips.dedup();
        let mut skips_builder = GlobSetBuilder::new();
        for skip in lang_skips.iter() {
            skips_builder.add(globset::Glob::new(skip.as_str()).unwrap());
        }
        skips_builder.build().unwrap()
    };
    /// ws/http服务端口，默认8080，可环境变量配置
    pub static ref SERVER_PORT: String = std::env::var("SERVER_PORT").unwrap_or("8080".to_string());
}

/// 某个语言的特征文件/文件夹和扫描忽略路径
#[derive(Debug, Clone, Default)]
pub struct LangSpec {
    ids: Vec<String>,
    pub ids_set: GlobSet,
    skips: Vec<String>,
    pub skips_set: GlobSet,
}
impl LangSpec {
    /// 新建 [`LangSpec`]
    pub fn new(is: Vec<&str>, ss: Vec<&str>) -> Self {
        let ids: Vec<String> = is.iter().map(|v| v.to_string()).collect();
        let skips = ss.iter().map(|v| v.to_string()).collect();

        let mut ids_builder = GlobSetBuilder::new();
        for id in ids.iter() {
            ids_builder.add(globset::Glob::new(id.as_str()).unwrap());
        }
        let ids_set = ids_builder.build().unwrap();

        let mut skips_builder = GlobSetBuilder::new();
        for skip in ids.iter() {
            skips_builder.add(globset::Glob::new(skip.as_str()).unwrap());
        }
        let skips_set = skips_builder.build().unwrap();

        Self {
            ids,
            skips,
            ids_set,
            skips_set,
        }
    }

    /// 和某个工程的开发语言匹配
    pub fn align_with(&self, dir: &str) -> Result<bool> {
        let base = PathBuf::from_str(dir)?;
        let mut checker: HashSet<usize> = self.ids.iter().enumerate().map(|(i, _)| i).collect();
        let mut walker = walkdir::WalkDir::new(&base).into_iter();
        while let Some(entry) = walker.next() {
            let entry = entry?;
            let entry_path = entry.path();
            let relative_path = entry_path.strip_prefix(&base)?;
            // println!("relative_path {relative_path:?}");
            if LANG_SKIPS.is_match(relative_path) {
                if entry_path.is_dir() {
                    walker.skip_current_dir();
                }
            }
            let matches = self.ids_set.matches(relative_path);
            if matches.len() > 0 {
                for m in matches {
                    if checker.contains(&m) {
                        checker.remove(&m);
                    }
                }
            }
        }
        Ok(checker.is_empty())
    }

    /// 获取字符串类型 忽略文件/文件夹
    pub fn get_skips(&self) -> &Vec<String> {
        self.skips.as_ref()
    }

    /// 获取 [`PathBuf`] 类型 忽略文件/文件夹
    pub fn get_skips_rel_pathbuf(&self) -> Vec<PathBuf> {
        self.skips
            .iter()
            .map(|v| PathBuf::from_str(v))
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .collect()
    }
}

/// ASCII模式扫描并输出文件夹/文件名和其子项
pub fn list_print_dir(base: &str, skips: &Vec<String>) -> Result<String> {
    let path = PathBuf::from(base);
    let mut output = vec![];
    let skip_pathbufs = skips
        .iter()
        .map(|v| PathBuf::from_str(v.as_str()))
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect();
    let _ = list_dir(
        &path,
        &path,
        0,
        &mut output,
        false,
        None,
        &skip_pathbufs,
        false,
    );
    Ok(output.join("\n"))
}

/// ASCII模式扫描并输出文件夹和其子项
pub fn list_dir(
    base: &PathBuf,
    path: &PathBuf,
    level: u32,
    output: &mut Vec<String>,
    is_last: bool,
    parent_prefix: Option<String>,
    skips: &Vec<PathBuf>,
    is_skip: bool,
) -> Result<bool> {
    let is_dir = path.is_dir();
    let dir_slash = if is_dir { "/" } else { "" };
    // let omit = if is_skip { "..." } else { "" };
    let dir_name = path
        .file_name()
        .map(|v| v.to_str().unwrap_or(""))
        .unwrap_or("");
    if level == 0 {
        output.push(format!("{}{dir_slash}", path.to_str().unwrap_or(""),));
    } else {
        let prefix = if is_last {
            LAST_ENTRY_PREFIX
        } else {
            ENTRY_PREFIX
        };
        let dir_prefix = parent_prefix
            .as_ref()
            .map(|v| v.clone())
            .unwrap_or("".to_owned());

        output.push(format!("{dir_prefix}{prefix}{dir_name}{dir_slash}",));
        // if output.len() >= max {
        //     output.push(format!("{dir_prefix}{}...", LAST_ENTRY_PREFIX));
        //     return Ok(false);
        // } else {
        //     output.push(format!("{dir_prefix}{prefix}{dir_name}{dir_slash}",));
        // }
    }
    if is_dir {
        // 判断是否应该以省略号结束递归
        let mut is_skip1 = is_skip;
        let rel_path = path.strip_prefix(base)?.to_path_buf();
        // .开头的文件夹不扫描
        if dir_name.starts_with(".") || skips.contains(&rel_path) {
            // return Ok(true);
            is_skip1 = true;
        }
        if is_skip1 {
            let dir_prefix = if level == 0 {
                "".to_owned()
            } else if level == 1 {
                LAST_ITEM_PREFIX.to_owned()
            } else {
                match &parent_prefix {
                    Some(v) => format!("{v}{LAST_ITEM_PREFIX}"),
                    None => LAST_ITEM_PREFIX.to_owned(),
                }
            };
            let _ = list_dir(
                base,
                &PathBuf::from("..."),
                level + 1,
                output,
                true,
                Some(dir_prefix),
                skips,
                true,
            )?;
            return Ok(true);
        }

        let mut entries = vec![];
        let mut d = path.read_dir()?;
        while let Some(e) = d.next() {
            let entry = e?;
            let entry_path = entry.path();
            let rel_path = entry_path.strip_prefix(base)?.to_path_buf();
            let is_dir = entry_path.is_dir();
            if skips.contains(&rel_path) {
                // 如果是文件被设为忽略则直接跳过，如果是文件夹，则打印省略号
                if is_dir && level < 3 {
                    entries.push((entry, true));
                }
            } else {
                entries.push((entry, false));
            }
            // if !skips.contains(&rel_path) {
            //     entries.push(entry);
            // }
        }

        for (i, (entry, should_skip)) in entries.iter().enumerate() {
            let is_last1 = (i + 1) == entries.len();
            let dir_prefix = if level == 0 {
                "".to_owned()
            } else if level == 1 {
                if !is_last {
                    NON_LAST_ITEM_PREFIX.to_owned()
                } else {
                    LAST_ITEM_PREFIX.to_owned()
                }
            } else {
                match &parent_prefix {
                    Some(v) => format!("{v}{LAST_ITEM_PREFIX}"),
                    None => {
                        if !is_last {
                            NON_LAST_ITEM_PREFIX.to_owned()
                        } else {
                            LAST_ITEM_PREFIX.to_owned()
                        }
                    }
                }
            };
            let proceed = list_dir(
                base,
                &entry.path(),
                level + 1,
                output,
                is_last1,
                Some(dir_prefix),
                skips,
                *should_skip,
            );
            if !proceed.unwrap_or(true) {
                break;
            }
        }
    }

    Ok(true)
    // ├───.env
    // ├───bk.zip
    // ├───.gemini/
    // │   └───extensions/
    // │       ├───.env
    // │       ├───shiqifeng/
    // │       ├───shiqifeng1/
    // │       └───.env
    // ├───.qwen/
    // │   ├───.env
    // │   └───settings.json
    // └───.serena/
    //     ├───project.yml
    //     └───memories/
}

/// 扫描文件夹判断其是哪种编程语言
pub fn scan_dir(proj: &str) -> Result<String> {
    for (k, v) in &*LANG_SPECS {
        if v.align_with(proj).unwrap_or(false) {
            return Ok(k.clone());
        }
    }
    Err(anyhow!("Not found"))
}

/// 生成 [`LangSpec`] 用 [`GlobSet`]
pub fn gen_globset(items: &[String]) -> Result<GlobSet> {
    let mut skips_builder = GlobSetBuilder::new();
    for item in items {
        skips_builder.add(globset::Glob::new(item)?);
    }
    Ok(skips_builder.build()?)
}

/// 按某个RGB颜色在标准输出流中打印文字
pub fn print_color(input: &str, rgb: (u8, u8, u8)) {
    // use ansi_term::Colour::{Blue, Green};
    // let height = BANNER.len() / 45;
    let (r, g, b) = rgb;
    for c in input.chars() {
        // let offset = i / 45;
        // let r = THEME.0 as i32
        //     + offset as i32 * (THEME.0 as i32 - THEME_OPTION.0 as i32) / height as i32;
        // let g = THEME.1 as i32
        //     + offset as i32 * (THEME.1 as i32 - THEME_OPTION.1 as i32) / height as i32;
        // let b = THEME.2 as i32
        //     + offset as i32 * (THEME.2 as i32 - THEME_OPTION.2 as i32) / height as i32;
        print!("\x1b[38;2;{};{};{}m{}\x1b[0m", r, g, b, c);
    }
}

/// 打印Banner
pub fn print_banner(only_banner: bool) {
    let height = BANNER.len() / 45;
    for (i, c) in BANNER.chars().enumerate() {
        let offset = i / 45;
        let r = THEME.0 as i32
            + offset as i32 * (THEME.0 as i32 - THEME_OPTION.0 as i32) / height as i32;
        let g = THEME.1 as i32
            + offset as i32 * (THEME.1 as i32 - THEME_OPTION.1 as i32) / height as i32;
        let b = THEME.2 as i32
            + offset as i32 * (THEME.2 as i32 - THEME_OPTION.2 as i32) / height as i32;
        print!("\x1b[38;2;{};{};{}m{}\x1b[0m", r, g, b, c);
    }
    println!();
    if !only_banner {
        println!(
            "This is JiaBro Coder, a comprehensive programming assistant! Please enter your coding request below"
        );
    }
}

/// 阻塞，等待标准输入流输入（用户输入），回车结束
pub fn must_read_stdin() -> Result<String> {
    let mut line = String::new();

    std::io::stdin().read_line(&mut line)?;
    line = line.trim().to_owned();
    println!();

    Ok(line)
}

/// 获取 linux/unix 系统中某进程的子进程
pub fn get_unix_children(pid: u32) -> std::io::Result<Vec<u32>> {
    let path = format!("/proc/{}/task/{}/children", pid, pid);
    let content = std::fs::read_to_string(path)?;
    Ok(content
        .split_whitespace()
        .filter_map(|s| s.parse::<u32>().ok())
        .collect())
}

/// 扫描并清除log目录中超过7天的日志
pub fn cleaner() {
    if let Ok(results) = std::fs::read_dir(&*LOG_PATH) {
        for entry in results {
            if let Ok(de) = entry {
                let _ = elogger!(std::fs::remove_file(de.path()));
            }
        }
    }
    tokio::spawn(async move {
        log::info!("clearing up log/storage folder");
        log::debug!(target:"debug","clearing up log/storage folder");
        loop {
            if let Ok(results) = std::fs::read_dir(&*LOG_PATH) {
                for entry in results {
                    if let Ok(de) = entry {
                        if let Ok(meta) = de.metadata() {
                            let mut can_delete = false;
                            if let Ok(modified) = meta.modified() {
                                if let Ok(elisped) = modified.elapsed() {
                                    // 默认保留一周
                                    if elisped.as_secs() > 7 * 24 * 3600 {
                                        can_delete = true;
                                    }
                                }
                            }
                            if can_delete {
                                if meta.file_type().is_file() {
                                    let _ = std::fs::remove_file(de.path());
                                } else if meta.file_type().is_dir() {
                                    let _ = std::fs::remove_dir_all(de.path());
                                }
                            }
                        }
                    }
                }
            }
            // 默认1天检查一次
            tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
        }
    });
}

/// 用户提供的文件/文件内容，如果有commit则为工作区外部文件，是上传流程，上传到了虚拟工作区
#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct UserFiles {
    pub files: Vec<UserFilePart>,
    pub commit: Option<String>,
    pub messages: Option<String>,
}
impl UserFiles {
    pub fn new(files: Vec<UserFilePart>, commit: Option<String>, messages: Option<String>) -> Self {
        Self {
            files,
            commit,
            messages,
        }
    }
}

/// 用户拖拽的文件/文件内容 [`UserFiles`] 的内部参数，包含原地址，映射地址和内容
#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct UserFilePart {
    pub path: String,
    pub mirror_path: Option<String>,
    pub content: Option<String>,
}

/// 工作区类，用于映射虚拟工作区使用，便于开发时随时拿到用户区或虚拟工作区
#[derive(Clone, Serialize, Deserialize, Default, Debug)]
pub struct UserCodingInfo {
    pub user_workspace: String,
    pub agent_workspace: Option<String>,
    pub lang: Option<String>,
}
impl UserCodingInfo {
    /// 实例化 [`UserCodingInfo`]，对于windows的canonicalize导致的路径问题有简单的处理
    pub fn new(workspace: &str, lang: &Option<String>, has_mirror: bool) -> Result<Self> {
        let mut workspace_path = PathBuf::from_str(workspace)?;
        let workspace_path_str = workspace_path.to_str().unwrap_or("").to_owned();
        if !workspace_path.exists() {
            return Err(anyhow!("no such folder {workspace_path_str}"));
        }
        if workspace_path.is_relative() {
            workspace_path = workspace_path.canonicalize()?;
        }
        let agent_workspace = if has_mirror {
            let workspace_hash = common::utils::str_md5(&workspace_path_str)?;
            let mut roaming_path = PathBuf::from_str(&*ROAMING)?;
            if !roaming_path.exists() {
                std::fs::create_dir_all(&roaming_path)?;
            }
            if roaming_path.is_relative() {
                roaming_path = roaming_path.canonicalize()?;
                roaming_path = to_simple_path(&roaming_path);
            }
            let gitstore_path = roaming_path.join(&*GITSTORE);
            if !gitstore_path.exists() {
                std::fs::create_dir_all(&gitstore_path)?;
            }
            // agent工作目录下的用户区镜像
            let mirror_workspace_path = gitstore_path.join(&workspace_hash);
            if !mirror_workspace_path.exists() {
                std::fs::create_dir_all(&mirror_workspace_path)?;
            }
            Some(mirror_workspace_path.to_string_lossy().to_string())
        } else {
            None
        };
        Ok(Self {
            user_workspace: workspace_path.to_string_lossy().to_string(),
            agent_workspace,
            lang: lang.clone(),
        })
    }
    /// 设置工作区，如果有映射则同时更新映射
    pub fn set_workspace(&mut self, workspace: &str) {
        if self.user_workspace == *workspace {
            return;
        }
        if let Ok(Self {
            user_workspace,
            agent_workspace,
            ..
        }) = Self::new(workspace, &self.lang, self.has_mirror())
        {
            self.user_workspace = user_workspace;
            self.agent_workspace = agent_workspace;
        }
    }
    /// 获取用户工作区
    pub fn get_user_workspace(&self) -> String {
        self.user_workspace.clone()
    }
    /// 获取agent工作区
    pub fn get_agent_workspace(&self) -> Option<String> {
        self.agent_workspace.clone()
    }
    /// 获取可用工作区，优先寻找agent工作区，如果不存在(mode 0/2)寻找用户工作区
    pub fn get_work_workspace(&self) -> String {
        self.agent_workspace
            .as_ref()
            .map(|v| v.clone())
            .unwrap_or(self.user_workspace.clone())
    }
    pub fn get_lang(&self) -> Option<String> {
        self.lang.clone()
    }
    pub fn set_lang(&mut self, lang: &Option<String>) {
        self.lang = lang.clone();
    }
    /// 是否有映射区
    pub fn has_mirror(&self) -> bool {
        self.agent_workspace.is_some()
    }
}

impl PartialEq for UserCodingInfo {
    fn eq(&self, other: &Self) -> bool {
        self.user_workspace == other.user_workspace && self.agent_workspace == other.agent_workspace
    }
    fn ne(&self, other: &Self) -> bool {
        self.user_workspace != other.user_workspace || self.agent_workspace != other.agent_workspace
    }
}
/// windows下针对canonicalize导致的绝对路径包含//?字符的兼容处理
#[cfg(windows)]
fn to_simple_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::ffi::OsString;
    use std::path::Component;
    let mut components = path.components();
    let mut new_path = PathBuf::new();

    if let Some(Component::Prefix(prefix)) = components.next() {
        match prefix.kind() {
            std::path::Prefix::VerbatimDisk(disk) => {
                // Convert to normal drive path (e.g., "D:")
                new_path.push(format!("{}:", disk as char));
                for comp in components {
                    new_path.push(comp);
                }
            }
            std::path::Prefix::VerbatimUNC(server, share) => {
                // Convert to normal UNC path (e.g., "\\server\share")
                let mut unc = OsString::new();
                unc.push(r"\\");
                unc.push(server);
                unc.push(r"\");
                unc.push(share);
                new_path.push(unc);
                for comp in components {
                    new_path.push(comp);
                }
            }
            _ => return path.to_path_buf(), // Other prefixes unchanged
        }
    } else {
        return path.to_path_buf(); // Non-Windows or no prefix
    }
    new_path
}

/// 字符的兼容处理，linux下无效
#[cfg(not(windows))]
fn to_simple_path(path: &std::path::Path) -> std::path::PathBuf {
    path.to_path_buf() // No-op on non-Windows
}

#[test]
fn test_regex() {
    use regex::Regex;

    // let re = Regex::new(r"http[s]?:\/\/[^\s]+").unwrap();
    // let result = re.find_iter("https://localhost:8081 http://localhost:8080 \n tcp://localhost:80 \n udp://localhost:90 \n 123");
    // for (i, n) in result.enumerate() {
    //     println!("result {i} {n:?}");
    // }
    let re = Regex::new(r"^webrtc://(.+?)/live/\w+?(\?.+?)?$").unwrap();
    let c = re.replace(
        "webrtc://srs-stream.cn-huadong-1.xf-yun.com:9850/live/ase0001f2cahu19a771ab2a30442282",
        "https://$1/rtc/v1/play/$2",
    );
    println!("result {}", c.to_string());
}

#[test]
fn test_color() {
    // use ansi_term::Colour::{Blue, Green};
    let height = BANNER.len() / 45;
    for (i, c) in BANNER.chars().enumerate() {
        let offset = i / 45;
        let r = THEME.0 as i32
            + offset as i32 * (THEME.0 as i32 - THEME_OPTION.0 as i32) / height as i32;
        let g = THEME.1 as i32
            + offset as i32 * (THEME.1 as i32 - THEME_OPTION.1 as i32) / height as i32;
        let b = THEME.2 as i32
            + offset as i32 * (THEME.2 as i32 - THEME_OPTION.2 as i32) / height as i32;
        print!("\x1b[38;2;{};{};{}m{}\x1b[0m", r, g, b, c);
    }
}
// #[test]
// fn test_tabled() {
//     let mut table = tabled::Table::new(vec![]);
//     table.with(tabled::settings::Style::modern());
//     println!("table")
// }

#[test]
fn test_locales() {
    let locales = sys_locale::get_locales().collect::<Vec<String>>();
    println!("locales {locales:?}")
}

// #[test]
// fn test_dir() {
//     let path = PathBuf::from("/data/workspace/wasm");
//     let mut output = vec![];
//     let _ = list_dir(&path, &path, 0, &mut output, false, None, &vec![]);
//     println!("output {output:#?}");
// }

// #[test]
// fn test_scan_dir() {
//     // let path = PathBuf::from("/data/workspace/rust_playground/JiaBroAgent");
//     // let path = PathBuf::from("/data/workspace/rust_playground/qwen-code");
//     // let path = PathBuf::from("/data/workspace/android/ndk-samples/");
//     let path = PathBuf::from("/data/workspace/windows_drivers/mediafoundationsamples/MFVideoEVR");

//     let result = scan_dir(path.to_str().unwrap_or("")).unwrap();
//     println!("dst {result:#?}");
// }

// #[test]
// fn test_align_with() {
//     let rust_spec = LangSpec::new(vec!["Cargo.toml"], vec!["target", "debug", "release"]);
//     let path = PathBuf::from("/data/workspace/rust_playground/JiaBroAgent");
//     let result = rust_spec.align_with(path.to_str().unwrap_or("")).unwrap();
//     println!("dst {result:#?}");
// }

// #[test]
// fn test_list_print_dir() {
//     let path = "/data/workspace/wasm";
//     let output = list_print_dir(path, &vec![]).unwrap();
//     println!("output {output}");
// }
