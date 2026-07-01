//! `tools` 所有工具的入口，负责对所有内置工具链的管理，包括schema和description的标注和生成等
use crate::{
    llm::manager::WorkLLMManager,
    prompt::get_shell_command_status,
    tools::{
        manager::{AgentTool, WorkToolManager},
        shell::run_shell_command_toolchain_schema,
    },
    utils::{self, LANG_SPECS},
    work::{MessageOwner, WorkEvent},
};
use anyhow::{Result, anyhow};
use common::tokio_read_lock;
use globset::{GlobBuilder, GlobSetBuilder};
use kodegen_utils::fuzzy_search::{get_similarity_ratio, recursive_fuzzy_index_of_with_defaults};
use proc_macro::{OpenAISchema, openai_tool};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    io::{BufRead, Cursor, Read, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Weak},
    time::Duration,
    usize,
};
use tokio::sync::RwLock;
use uuid::Uuid;
// #[cfg(not(target_os = "windows"))]
// pub mod shell;
// #[cfg(not(target_os = "windows"))]
pub mod manager;
pub mod shell;

use shell::{RunShellCommandParam, run_shell_command};

// #[cfg(target_os = "windows")]
// pub mod shell_win;
// #[cfg(target_os = "windows")]
// use shell_win::{RunShellCommandParam, run_shell_command};

/// openai schema，是openai toolchain param的无成本抽象，方便各个类继承
pub trait OpenAISchema {
    fn schema() -> Value;
}
impl<T: OpenAISchema> OpenAISchema for Option<T> {
    fn schema() -> serde_json::Value {
        T::schema()
    }
}

/// [`list_directory`] 的参数，用于提供查询目录，忽略路径和是否遵循gitignore
///
/// [`ListDirectoryParam::path`]: 目录绝对路径
/// [`ListDirectoryParam::ignore`]: 忽略文件pattern, glob格式
/// [`ListDirectoryParam::file_filtering_options`]: gitignore设置
#[derive(Debug, Serialize, Deserialize, Clone, OpenAISchema)]
pub struct ListDirectoryParam {
    #[param(
        description = "The absolute path to the directory to list (must be absolute, not relative)"
    )]
    pub path: String,
    #[param(description = "Optional: List of glob patterns to ignore")]
    pub ignore: Option<Vec<String>>,
    #[param(description = "Optional: Whether to respect ignore patterns from .gitignore")]
    pub file_filtering_options: Option<FileFilteringOptions>,
}
/// [`list_directory`] 参数 [`ListDirectoryParam`] 的内部类型 [`ListDirectoryParam::file_filtering_options`]
#[derive(Debug, Serialize, Deserialize, Clone, OpenAISchema)]
pub struct FileFilteringOptions {
    #[param(
        description = "Optional: Whether to respect .gitignore patterns when listing files. Only available in git repositories. Defaults to true."
    )]
    pub respect_git_ignore: Option<bool>,
    // #[param(
    //     description = "Optional: Whether to respect .geminiignore patterns when listing files. Defaults to true."
    // )]
    // pub respect_gemini_ignore: Option<bool>,
}
impl FileFilteringOptions {
    /// 获取目录中.gitignore中忽略的词条
    pub fn fetch_ignore_list(path: &str) -> Vec<String> {
        let base = Path::new(&path);
        let gitignore_file = base.join(".gitignore");
        if let Ok(f) = std::fs::File::open(gitignore_file) {
            let reader = std::io::BufReader::new(f);
            return reader
                .lines()
                .into_iter()
                .filter(|v| v.is_ok())
                .map(|v| v.unwrap())
                .collect();
        }
        vec![]
    }
}
/// 获取当前目录结构，为std格式的完整树形结构
#[openai_tool(
    // name = "list_directory",
    description = "Lists the names of files and subdirectories directly within a specified directory path. Can optionally ignore entries matching provided glob patterns."
)]
pub fn list_directory(
    arg: ListDirectoryParam,
    language: Option<&str>,
    workspace: &str,
) -> Result<String> {
    if !is_inside_workspace(&arg.path, workspace)? {
        return Err(anyhow!("path {} is not inside {workspace}", arg.path));
    }
    let lang = language.as_ref().map(|v| *v).unwrap_or("nodejs");
    let mut my_ignores = LANG_SPECS
        .get(lang)
        .map(|v| {
            v.get_skips_rel_pathbuf()
                .iter()
                .map(|s| s.to_str())
                .filter(|v| v.is_some())
                .map(|v| v.unwrap().to_owned())
                .collect()
        })
        .unwrap_or(vec![]);

    if let Some(ignores) = &arg.ignore {
        my_ignores.extend_from_slice(ignores);
    }
    // let mut default_ignore = vec![];
    // let my_ignores = arg.ignore.as_mut().unwrap_or(&mut default_ignore);
    if let Some(option) = arg.file_filtering_options {
        if option.respect_git_ignore.unwrap_or(false) {
            let mut new_ignores = FileFilteringOptions::fetch_ignore_list(&arg.path);
            my_ignores.append(&mut new_ignores);
            my_ignores.sort();
            my_ignores.dedup();
        }
    }
    Ok(utils::list_print_dir(&arg.path, &my_ignores)?)
}

/// [`read_file`] 的参数，提供读取路径，文件seek offset和最大读取行数
///
/// [`ReadFileParam::path`]: 文件绝对路径
/// [`ReadFileParam::offset`]: 文件seek offset
/// [`ReadFileParam::limit`]: 最大读取行数
#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct ReadFileParam {
    #[param(
        description = "The absolute path to the file to read (e.g., '/home/user/project/file.txt'). Relative paths are not supported. You must provide an absolute path."
    )]
    pub path: String,
    #[param(
        description = "Optional: For text files, the 0-based line number to start reading from. Requires 'limit' to be set. Use for paginating through large files."
    )]
    pub offset: Option<u32>,
    #[param(
        description = "Optional: For text files, maximum number of lines to read. Use with 'offset' to paginate through large files. If omitted, reads the entire file (if feasible, up to a default limit)."
    )]
    pub limit: Option<u32>,
}
#[openai_tool(
    // name = "read_file",
    description = "Reads and returns the content of a specified file from the local filesystem. Handles text, images (PNG, JPG, GIF, WEBP, SVG, BMP), and PDF files. For text files, it can read specific line ranges."
)]
pub fn read_file(arg: ReadFileParam, workspace: &str) -> Result<String> {
    if !is_inside_workspace(&arg.path, workspace)? {
        return Err(anyhow!("path {} is not inside {workspace}", arg.path));
    }
    let br = std::io::BufReader::new(std::fs::File::open(&arg.path)?);
    let lines = br.lines();
    let skipped = lines.skip(arg.offset.as_ref().map(|v| *v).unwrap_or(0) as usize);
    let (_, bound) = skipped.size_hint();
    let limited = std::cmp::min(
        bound.unwrap_or(usize::MAX),
        arg.limit.as_ref().map(|v| *v).unwrap_or(u32::MAX) as usize,
    );
    Ok(skipped
        .take(limited)
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect::<Vec<String>>()
        .join("\n"))
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct ReadFilesParam {
    #[param(description = "The reading param for each file")]
    pub list: Vec<ReadFileParam>,
}

#[openai_tool(
    // name = "read_file",
    description = "Reads and returns the content of many specified file from the local filesystem. Handles text, images (PNG, JPG, GIF, WEBP, SVG, BMP), and PDF files. For text files, it can read specific line ranges."
)]
pub fn read_many_files(arg: ReadFilesParam, workspace: &str) -> Vec<String> {
    arg.list
        .into_iter()
        .map(|v| read_file(v, workspace))
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect()
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct SearchFileContentParam {
    #[param(
        description = "The regular expression (regex) pattern to search for within file contents (e.g., 'function\\s+myFunction', 'import\\s+\\{.*\\}\\s+from\\s+.*')."
    )]
    pub pattern: String,
    #[param(
        description = "Optional: The absolute path to the directory to search within. If omitted, searches the current working directory."
    )]
    pub path: Option<String>,
    #[param(
        description = "Optional: A glob pattern to filter which files are searched (e.g., '*.js', '*.{ts,tsx}', 'src/**'). If omitted, searches all files (respecting potential global ignores)."
    )]
    pub include: Option<String>,
}
#[openai_tool(
    description = "Searches for a regular expression pattern within the content of files in a specified directory (or current working directory). Can filter files by a glob pattern. Returns the lines containing matches, along with their file paths and line numbers."
)]
pub fn search_file_content(mut arg: SearchFileContentParam, workspace: &str) -> Result<String> {
    let include_spec = if let Some(filter) = &arg.include {
        format!(" (filter: \"{filter}\")")
    } else {
        "".to_owned()
    };
    let mut scaned_dirs = 0;
    let mut use_workspace = false;
    if let Some(p) = &arg.path {
        if !is_inside_workspace(p, workspace)? {
            return Err(anyhow!("path {p} is not inside {workspace}"));
        }
    } else {
        arg.path.replace(workspace.to_owned());
        use_workspace = true;
    }
    let scan_rst = search_file_content_inner(&arg, &mut scaned_dirs);
    let in_workspace_spec = if use_workspace {
        if scaned_dirs <= 1 {
            "in the workspace directory".to_owned()
        } else {
            format!("across {scaned_dirs} workspace directories")
        }
    } else {
        format!("in path \"{}\"", arg.path.as_ref().unwrap())
    };
    match scan_rst {
        Ok(founded) => {
            let founded_len = founded.len();
            let match_verb = if founded_len > 1 { "matches" } else { "match" };
            let sep = "\n---";
            let founded_line = founded
                .iter()
                .map(|(f, n, l)| format!("\nFile: {f}\nL{n}: {l}"))
                .collect::<Vec<String>>()
                .join(sep);
            Ok(format!(
                "Found {founded_len} {match_verb} for pattern \"{}\" {in_workspace_spec}{include_spec}:\n---{founded_line}{sep}",
                arg.pattern
            ))
        }
        Err(e) => Err(anyhow!(
            "Error:\"{}\" for pattern \"{}\" {in_workspace_spec}{include_spec}.",
            e.to_string(),
            arg.pattern
        )),
    }
}
fn search_file_content_inner(
    arg: &SearchFileContentParam,
    scaned_dirs: &mut usize,
) -> Result<Vec<(String, usize, String)>> {
    let path_str = arg.path.as_ref().map(|v| v.as_str()).unwrap_or("./");
    if !std::fs::exists(path_str)? {
        return Err(anyhow!("no such path {path_str}"));
    }
    let path = PathBuf::from_str(path_str)?;
    if !path.is_dir() {
        return Err(anyhow!("path {path_str} is not dir"));
    }
    let mut output = vec![];
    let re = Regex::new(&arg.pattern)?;

    let includes = match &arg.include {
        Some(glob_pattern) => {
            let glob_path = path.join(glob_pattern);
            Some(
                glob::glob(glob_path.to_str().unwrap_or(""))?
                    .filter(|v| v.is_ok())
                    .map(|v| v.unwrap())
                    .collect(),
            )
        }
        None => None,
    };
    let _ = search_file_content_inner_recursive(
        &path,
        &path,
        &re,
        &mut output,
        &includes,
        scaned_dirs,
    )?;
    Ok(output)
}

fn search_file_content_inner_recursive(
    base: &PathBuf,
    path: &PathBuf,
    re: &Regex,
    output: &mut Vec<(String, usize, String)>,
    includes: &Option<Vec<PathBuf>>,
    scaned_dirs: &mut usize,
) -> Result<()> {
    if path.is_dir() {
        let mut d = path.read_dir()?;
        *scaned_dirs += 1;
        while let Some(e) = d.next() {
            let entry = e?;
            let _ = search_file_content_inner_recursive(
                base,
                &entry.path(),
                re,
                output,
                includes,
                scaned_dirs,
            );
        }
    } else {
        if let Some(list) = includes {
            if !list.contains(path) {
                return Ok(());
            }
        }
        let mut br = std::io::BufReader::new(std::fs::File::open(path)?);
        let mut buf = String::new();
        let mut i = 0;
        let relative_path = path.strip_prefix(base)?;
        // let match_radius = 50;
        loop {
            if br.read_line(&mut buf)? == 0 {
                break;
            } else {
                if re.is_match(&buf) {
                    output.push((relative_path.to_string_lossy().to_string(), i, buf.clone()));
                }
            }
            buf.clear();
            i += 1;
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct GlobParam {
    #[param(description = "The glob pattern to match against (e.g., '**/*.py', 'docs/*.md').")]
    pub pattern: String,
    #[param(
        description = "Optional: The absolute path to the directory to search within. If omitted, searches the root directory."
    )]
    pub path: Option<String>,
    #[param(
        description = "Optional: Whether the search should be case-sensitive. Defaults to false."
    )]
    pub case_sensitive: Option<bool>,
    #[param(
        description = "Optional: Whether to respect .gitignore patterns when finding files. Only available in git repositories. Defaults to true."
    )]
    pub respect_git_ignore: Option<bool>,
}
#[openai_tool(
    description = "Efficiently finds files matching specific glob patterns (e.g., `src/**/*.ts`, `**/*.md`), returning absolute paths sorted by modification time (newest first). Ideal for quickly locating files based on their name or path structure, especially in large codebases. If no matches, returns `(none)`"
)]
pub fn glob(arg: GlobParam, workspace: &str, skips: &[String]) -> Result<String> {
    let mut builder = GlobBuilder::new(&arg.pattern);
    let case_sensitive = arg.case_sensitive.unwrap_or(false);
    builder.case_insensitive(!case_sensitive);
    let glob_matcher = builder.build()?.compile_matcher();

    let work_dir = arg.path.as_ref().map(|v| v.as_str()).unwrap_or(workspace);
    let workspace_path = PathBuf::from(workspace);
    if !is_inside_workspace(work_dir, workspace)? {
        return Err(anyhow!("path {work_dir} is not inside {workspace}"));
    }
    let mut work_path = PathBuf::from(work_dir);
    if !work_path.exists() {
        return Err(anyhow!("path {work_dir} does not exist"));
    }
    if work_path.is_relative() {
        work_path = workspace_path.join(&work_path);
    }

    let mut my_ignores = if arg.respect_git_ignore.unwrap_or(false) {
        FileFilteringOptions::fetch_ignore_list(work_dir)
    } else {
        vec![]
    };
    my_ignores.extend_from_slice(skips);
    my_ignores.sort();
    my_ignores.dedup();

    let mut skips_builder = GlobSetBuilder::new();
    for skip in my_ignores.iter() {
        skips_builder.add(globset::Glob::new(skip.as_str()).unwrap());
    }
    let skip_set = skips_builder.build()?;

    let mut result = vec![];
    let mut walker = walkdir::WalkDir::new(&work_path).into_iter();
    while let Some(entry) = walker.next() {
        if entry.is_err() {
            continue;
        }
        let entry = entry?;
        let entry_path = entry.path();
        if let Ok(relative_path) = entry_path.strip_prefix(&work_path) {
            if skip_set.is_match(relative_path) {
                if entry_path.is_dir() {
                    walker.skip_current_dir();
                }
                continue;
            } else if glob_matcher.is_match(relative_path) {
                result.push((
                    entry.metadata()?.modified()?.elapsed()?,
                    relative_path.to_string_lossy().to_string(),
                ));
            }
        }
    }
    if result.len() > 0 {
        result.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(result
            .iter()
            .map(|v| v.1.as_str())
            .collect::<Vec<&str>>()
            .join("\n"))
    } else {
        Ok("(None)".to_owned())
    }
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct ReplaceParam {
    #[param(description = "The absolute path to the file to modify. Must start with '/'.")]
    pub path: String,
    #[param(
        description = "The exact literal text to replace, preferably unescaped. For single replacements (default), include at least 3 lines of context BEFORE and AFTER the target text, matching whitespace and indentation precisely. For multiple replacements, specify expected_replacements parameter. If this string is not the exact literal text (i.e. you escaped it) or does not match exactly, the tool will fail."
    )]
    pub old_content: String,
    #[param(
        description = "The exact literal text to replace `old_content` with, preferably unescaped. Provide the EXACT text. Ensure the resulting code is correct and idiomatic."
    )]
    pub new_content: String,
    #[param(
        description = "Number of replacements expected. Defaults to 1 if not specified. Use when you want to replace multiple occurrences.",
        minimum = 1
    )]
    pub expected_replacements: Option<u32>,
}
#[openai_tool(
    description = "Replaces text within a file. By default, replaces a single occurrence, but can replace multiple occurrences when `expected_replacements` is specified. This tool requires providing significant context around the change to ensure precise targeting. Always use the read_file tool to examine the file's current content before attempting a text replacement.\n\n      The user has the ability to modify the `new_content` content. If modified, this will be stated in the response.\n\nExpectation for required parameters:\n1. `file_path` MUST be an absolute path; otherwise an error will be thrown.\n2. `old_content` MUST be the exact literal text to replace (including all whitespace, indentation, newlines, and surrounding code etc.).\n3. `new_content` MUST be the exact literal text to replace `old_content` with (also including all whitespace, indentation, newlines, and surrounding code etc.). Ensure the resulting code is correct and idiomatic.\n4. NEVER escape `old_content` or `new_content`, that would break the exact literal text requirement.\n**Important:** If ANY of the above are not satisfied, the tool will fail. CRITICAL for `old_content`: Must uniquely identify the single instance to change. Include at least 3 lines of context BEFORE and AFTER the target text, matching whitespace and indentation precisely. If this string matches multiple locations, or does not match exactly, the tool will fail.\n**Multiple replacements:** Set `expected_replacements` to the number of occurrences you want to replace. The tool will replace ALL occurrences that match `old_content` exactly. Ensure the number of replacements matches your expectation. Your must use as few text as possible for both 'old_content' and 'new_content' to save tokens"
)]
pub async fn replace(arg: ReplaceParam, workspace: &str) -> Result<String> {
    // let re = Regex::new(&arg.old_content)?;
    let ReplaceParam {
        path,
        mut old_content,
        mut new_content,
        expected_replacements,
    } = arg;
    if !is_inside_workspace(&path, workspace)? {
        return Err(anyhow!("path {path} is not inside {workspace}"));
    }
    let mut f = std::fs::File::open(&path)?;
    let mut data = vec![];
    let _ = f.read_to_end(&mut data);
    let mut data_str = common::utils::guess_decode_content(&data)
        .ok_or(anyhow!("file {path} encoding maybe corrupt"))?;
    data_str = data_str.replace("\r", "");
    old_content = old_content.replace("\r", "");
    new_content = new_content.replace("\r", "");

    let nomal_data = data_str.as_bytes();

    let hint_msg = format!("The old string in {path} got successfully replaced by the new string",);
    if data_str.contains(&old_content) {
        let new_data_str = if let Some(n) = &expected_replacements {
            data_str.replacen(&old_content, &new_content, *n as usize)
        } else {
            data_str.replacen(&old_content, &new_content, 1)
        };
        let mut f = std::fs::File::create(&path)?;
        let _ = f.write_all(new_data_str.as_bytes())?;
        let _ = f.flush()?;
        return Ok(hint_msg);
    }

    let mut updated_data = vec![];
    let mut cursor = 0;
    for _ in 0..expected_replacements.unwrap_or(1) {
        let mut cursor_updated = false;
        if let Some(content) = common::utils::guess_decode_content(&nomal_data[cursor..]) {
            let result = recursive_fuzzy_index_of_with_defaults(&content, &old_content);
            let similarity = get_similarity_ratio(&result.value, &old_content);
            if similarity > 0.8 {
                updated_data.extend_from_slice(&nomal_data[cursor..result.start]);
                updated_data.extend_from_slice(new_content.as_bytes());
                updated_data.extend_from_slice(&nomal_data[result.end..]);
                cursor = result.end;
                cursor_updated = true;
            }
        }
        if !cursor_updated {
            break;
        }
    }
    if updated_data.is_empty() {
        return Ok("Fail to find matching for old_content".to_owned());
    }
    let opt_data_str = String::from_utf8(updated_data)?;
    // let opt_data_str = String::from_utf8(nomal_data)?;
    // let escaped = opt_data_str
    //     .replace("\\", "\\\\")
    //     .replace("\r", "\\r")
    //     .replace("\n", "\\n");
    // println!("escaped {escaped}");
    let mut f = std::fs::File::create(&path)?;
    let _ = f.write_all(opt_data_str.as_bytes())?;
    let _ = f.flush()?;
    return Ok(hint_msg);
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct WriteFileParam {
    #[param(
        description = "The absolute path to the file to write to (e.g., '/home/user/project/file.txt'). Relative paths are not supported."
    )]
    pub path: String,
    #[param(description = "The content to write to the file.")]
    pub content: String,
}
#[openai_tool(
    description = "Writes content to a specified file in the local filesystem.\n\n      The user has the ability to modify `content`. If modified, this will be stated in the response."
)]
pub fn write_file(arg: WriteFileParam, workspace: &str) -> Result<String> {
    if !is_inside_workspace(&arg.path, workspace)? {
        return Err(anyhow!("path {} is not inside {workspace}", arg.path));
    }
    let file_path = Path::new(&arg.path);
    if let Some(parent) = file_path.parent() {
        if !parent.exists() {
            let _ = std::fs::create_dir_all(parent)
                .map_err(|e| anyhow!("Failed to create directory {}: {}", parent.display(), e))?;
        }
    }
    let mut f = std::fs::File::create(&arg.path)
        .map_err(|e| anyhow!("Failed to create file {}: {}", arg.path, e))?;
    let _ = f
        .write_all(arg.content.as_bytes())
        .map_err(|e| anyhow!("Failed to write to file {}: {}", arg.path, e))?;
    let _ = f
        .flush()
        .map_err(|e| anyhow!("Failed to flush file {}: {}", arg.path, e))?;
    // let time = format!("{}", Local::now().naive_local().format("%Y%m%d%H%M%S"));
    // let _ = std::fs::copy(&arg.path, format!("../{time}.js",));

    Ok(format!(
        "The content got successfully written to {}",
        arg.path
    ))
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct WebFetchParam {
    #[param(
        description = "A comprehensive prompt that includes the URL(s) (up to 20) to fetch and specific instructions on how to process their content (e.g., \"Summarize https://example.com/article and extract key points from https://another.com/data\"). Must contain as least one URL starting with http:// or https://."
    )]
    pub prompt: String,
}

// 默认是tokio实现的异步上下文中使用
#[openai_tool(
    description = "Processes content from URL(s), including local and private network addresses (e.g., localhost), embedded in a prompt. Include up to 20 URLs and instructions (e.g., summarize, extract specific data) directly in the 'prompt' parameter."
)]
pub async fn web_fetch(arg: WebFetchParam, llm: &Weak<WorkLLMManager>) -> Result<String> {
    let re = Regex::new(r"http[s]?:\/\/[^\s]+")?;
    let prompt_data = arg.prompt.as_bytes();
    let founded = re
        .find_iter(&arg.prompt)
        .map(|v| std::str::from_utf8(&prompt_data[v.start()..v.end()]))
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect::<Vec<&str>>();
    let html_map = web_fetcher(&founded).await?;
    let content = html_map
        .into_iter()
        .map(|(k, v)| {
            let width = v.len();
            (
                k,
                html2text::from_read(Cursor::new(v), width).unwrap_or_else(|e| e.to_string()),
            )
        })
        .map(|(k, v)| format!("### URL: {k} \n {v} \n"))
        .collect::<Vec<String>>()
        .join("\n");
    let request = format!(
        "The user requested the following: \"{}\".\n\nI was unable to access the URLs directly. Instead, I have fetched the raw content of the page. Please use the following content to answer the user's request. Do not attempt to access the URLs again.\n\n---\n{content}\n---",
        arg.prompt
    );
    llm.upgrade()
        .ok_or(anyhow!("llm model failed analysis during web_fetch"))?
        .request_llm(&request, None)
        .await
}

// async fn web_fetch_answer(
//     request: &str,
//     content: &str,
//     llm: &Weak<WorkLLMManager>,
// ) -> Result<String> {
//     // let (client, metadata) = orphan_client;get_wetfetch_prompt
//     let mut request_arg = CreateChatCompletionRequestArgs::default();
//     request_arg
//         .max_tokens(32768u32)
//         .model(&*OPENAI_MODEL)
//         .messages([
//             ChatCompletionRequestSystemMessageArgs::default()
//                 .content(SYSTEM_PROMPT)
//                 .build()?
//                 .into(),
//             ChatCompletionRequestUserMessageArgs::default()
//                 .content(get_wetfetch_prompt(request, content))
//                 .build()?
//                 .into(),
//         ]);
//     if let Some(m) = metadata {
//         request_arg.metadata(m.clone());
//     }
//     let request = request_arg.build()?;
//     let mut response = client.chat().create_stream(request).await?;
//     let mut datas = vec![];
//     while let Some(result) = response.next().await {
//         match result {
//             Ok(response) => {
//                 response.choices.iter().for_each(|chat_choice| {
//                     if let Some(content) = &chat_choice.delta.content {
//                         datas.push(content.clone());
//                     }
//                 });
//             }
//             Err(err) => return Err(err.into()),
//         }
//     }

//     // let choice = response
//     //     .choices
//     //     .first()
//     //     .ok_or(anyhow!("System error when responsing"))?;
//     // let content = choice
//     //     .message
//     //     .content
//     //     .as_ref()
//     //     .map(|v| v.as_str())
//     //     .ok_or(anyhow!("System error when analysising"))?
//     //     .to_owned();
//     Ok(datas.join(""))
// }
async fn web_fetcher(url: &[&str]) -> Result<HashMap<String, String>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .danger_accept_invalid_certs(true)
        .build()?;
    let mut result = HashMap::new();
    let responses = futures::future::join_all(url.iter().map(|v| client.get(*v).send()))
        .await
        .into_iter()
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect::<Vec<reqwest::Response>>();
    for (i, text) in futures::future::join_all(responses.into_iter().map(|v| v.text()))
        .await
        .into_iter()
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .enumerate()
    {
        result.insert(url[i].to_owned(), text);
    }
    Ok(result)
}

pub async fn shell_command_status_checker(
    command: &str,
    output: &str,
    err: &str,
    elipsed: u128,
    llm: &Weak<WorkLLMManager>,
) -> Result<String> {
    llm.upgrade()
        .ok_or(anyhow!("llm failed when shell_command_status_checker"))?
        .request_llm(
            &get_shell_command_status(command, output, err, elipsed),
            None,
        )
        .await
    // let (client, metadata) = orphan_client;
    // let mut request_arg = CreateChatCompletionRequestArgs::default();
    // request_arg
    //     .max_tokens(32768u32)
    //     .model(&*OPENAI_MODEL)
    //     .messages([
    //         ChatCompletionRequestSystemMessageArgs::default()
    //             .content(SYSTEM_PROMPT)
    //             .build()?
    //             .into(),
    //         ChatCompletionRequestUserMessageArgs::default()
    //             .content(get_shell_command_status(command, output, err, elipsed))
    //             .build()?
    //             .into(),
    //     ]);
    // if let Some(m) = metadata {
    //     request_arg.metadata(m.clone());
    // }
    // let request = request_arg.build()?;
    // let response = client.chat().create(request).await?;
    // let mut datas = vec![];
    // for chat_choice in &response.choices {
    //     if let Some(content) = &chat_choice.message.content {
    //         datas.push(content.clone());
    //     }
    // }
    // Ok(datas.join(""))
}

// pub async fn summarize_with_llm(
//     output: &str,
//     orphan_client: &(
//         async_openai::Client<OpenAIConfig>,
//         Option<serde_json::Value>,
//     ),
// ) -> Result<String> {
//     let (client, metadata) = orphan_client;
//     let mut request_arg = CreateChatCompletionRequestArgs::default();
//     request_arg
//         .max_tokens(32768u32)
//         .model(&*OPENAI_MODEL)
//         .messages([
//             ChatCompletionRequestSystemMessageArgs::default()
//                 .content(SYSTEM_PROMPT)
//                 .build()?
//                 .into(),
//             ChatCompletionRequestUserMessageArgs::default()
//                 .content(get_summary_prompt(output))
//                 .build()?
//                 .into(),
//         ]);
//     if let Some(m) = metadata {
//         request_arg.metadata(m.clone());
//     }

//     let request = request_arg.build()?;
//     let response = client.chat().create(request).await?;
//     let mut datas = vec![];
//     for chat_choice in &response.choices {
//         if let Some(content) = &chat_choice.message.content {
//             datas.push(content.clone());
//         }
//     }
//     Ok(datas.join(""))
// }

// #[cfg(target_os = "windows")]
// pub fn windows_setup_killonclose() {
//     let job = unsafe { CreateJobObjectW(None, None) }.unwrap();

//     // Configure "kill on close"
//     let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
//     info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
//     unsafe {
//         SetInformationJobObject(
//             job,
//             JobObjectExtendedLimitInformation,
//             &info as *const _ as *const _,
//             std::mem::size_of_val(&info) as u32,
//         );
//     }
// }

// #[derive(Debug, Serialize, Deserialize, OpenAISchema)]
// pub struct SaveMemoryParam {
//     #[param(
//         description = "The specific fact or piece of information to remember. Should be a clear, self-contained statement."
//     )]
//     pub fact: String,
// }
// #[openai_tool(
//     description = "\nSaves a specific piece of information or fact to your long-term memory.\n\nUse this tool:\n\n- When the user explicitly asks you to remember something (e.g., \"Remember that I like pineapple on pizza\", \"Please save this: my cat's name is Whiskers\").\n- When the user states a clear, concise fact about themselves, their preferences, or their environment that seems important for you to retain for future interactions to provide a more personalized and effective assistance.\n\nDo NOT use this tool:\n\n- To remember conversational context that is only relevant for the current session.\n- To save long, complex, or rambling pieces of text. The fact should be relatively short and to the point.\n- If you are unsure whether the information is a fact worth remembering long-term. If in doubt, you can ask the user, \"Should I remember that for you?\"\n\n## Parameters\n\n- `fact` (string, required): The specific fact or piece of information to remember. This should be a clear, self-contained statement. For example, if the user says \"My favorite color is blue\", the fact would be \"My favorite color is blue\".\n"
// )]
// pub fn save_memory(arg: SaveMemoryParam) -> Result<String> {
//     Ok("".to_owned())
// }

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct TodoWriteParamItem {
    #[param(
        description = "The content describing what should be done",
        min_length = 1
    )]
    pub content: String,
    #[param(description = "The status of the todo item", enum_items = ["pending", "in_progress", "completed"])]
    pub status: String,
    pub id: u32,
    // #[param(description = "The related message ids, which is the offset of the message list")]
    // pub related_message: Option<Vec<i32>>,
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct TodoWriteParam {
    #[param(description = "The todo item list")]
    pub todos: Vec<TodoWriteParamItem>,
}
// #[derive(Debug, Serialize, Deserialize, OpenAISchema)]
// pub struct TodoWriteParamStringify {
//     pub todos: String,
// }
#[openai_tool(
    description = "\nUse this tool to create and manage a structured task list for your current coding session. This helps you track progress, organize complex tasks, and demonstrate thoroughness to the user.\nIt also helps the user understand the progress of the task and overall progress of their requests.\n\n## When to Use This Tool\nUse this tool proactively in these scenarios:\n\n1. Complex multi-step tasks - When a task requires 3 or more distinct steps or actions\n2. Non-trivial and complex tasks - Tasks that require careful planning or multiple operations\n3. User explicitly requests todo list - When the user directly asks you to use the todo list\n4. User provides multiple tasks - When users provide a list of things to be done (numbered or comma-separated)\n5. After receiving new instructions - Immediately capture user requirements as todos\n6. When you start working on a task - Mark it as in_progress BEFORE beginning work. Ideally you should only have one todo as in_progress at a time\n7. After completing a task - Mark it as completed and add any new follow-up tasks discovered during implementation\n\n## When NOT to Use This Tool\n\nSkip using this tool when:\n1. There is only a single, straightforward task\n2. The task is trivial and tracking it provides no organizational benefit\n3. The task can be completed in less than 3 trivial steps\n4. The task is purely conversational or informational\n\nNOTE that you should not use this tool if there is only one trivial task to do. In this case you are better off just doing the task directly.\n\n## Examples of When to Use the Todo List\n\n<example>\nUser: I want to add a dark mode toggle to the application settings. Make sure you run the tests and build when you're done!\nAssistant: I'll help add a dark mode toggle to your application settings. Let me create a todo list to track this implementation.\n*Creates todo list with the following items:*\n1. Create dark mode toggle component in Settings page\n2. Add dark mode state management (context/store)\n3. Implement CSS-in-JS styles for dark theme\n4. Update existing components to support theme switching\n5. Run tests and build process, addressing any failures or errors that occur\n*Begins working on the first task*\n\n<reasoning>\nThe assistant used the todo list because:\n1. Adding dark mode is a multi-step feature requiring UI, state management, and styling changes\n2. The user explicitly requested tests and build be run afterward\n3. The assistant inferred that tests and build need to pass by adding \"Ensure tests and build succeed\" as the final task\n</reasoning>\n</example>\n\n<example>\nUser: Help me rename the function getCwd to getCurrentWorkingDirectory across my project\nAssistant: Let me first search through your codebase to find all occurrences of 'getCwd'.\n*Uses grep or search tools to locate all instances of getCwd in the codebase*\nAssistant: I've found 15 instances of 'getCwd' across 8 different files. Let me create a todo list to track these changes.\n*Creates todo list with specific items for each file that needs updating*\n\n<reasoning>\nThe assistant used the todo list because:\n1. First, the assistant searched to understand the scope of the task\n2. Upon finding multiple occurrences across different files, it determined this was a complex task with multiple steps\n3. The todo list helps ensure every instance is tracked and updated systematically\n4. This approach prevents missing any occurrences and maintains code consistency\n</reasoning>\n</example>\n\n\n<example>\nUser: I need to implement these features for my e-commerce site: user registration, product catalog, shopping cart, and checkout flow.\nAssistant: I'll help implement these features. First, let's add all the features to the todo list.\n*Creates a todo list breaking down each feature into specific tasks based on the project architecture*\nAssistant: Let's start with user registration. This will involve creating database models, API endpoints, and frontend forms that integrate with your existing authentication system.\n\n<reasoning>\nThe assistant used the todo list because:\n1. The user provided multiple complex features to implement in a comma separated list\n2. The todo list helps organize these large features into manageable tasks\n3. This approach allows for tracking progress across the entire implementation\n</reasoning>\n</example>\n\n<example>\nUser: Can you help optimize my React application? It's rendering slowly and has performance issues.</user>\nAssistant: I'll help optimize your React application. First, let me examine your codebase to identify potential performance bottlenecks.\n*Reviews component structure, render patterns, state management, and data fetching*\nAssistant: After analyzing your codebase, I've identified several performance issues. Let me create a todo list to track our optimization efforts.\n*Creates todo list with items like: 1) Implement memoization for expensive calculations in ProductList, 2) Add virtualization for long lists in Dashboard, 3) Optimize image loading in Gallery component, 4) Fix state update loops in ShoppingCart, 5) Review bundle size and implement code splitting*\nLet's start by implementing memoization for the expensive calculations in your ProductList component.</assistant>\n\n<reasoning>\nThe assistant used the todo list because:\n1. First, the assistant examined the codebase to identify specific performance issues\n2. Based on this analysis, it identified multiple optimization opportunities\n3. Performance optimization is a non-trivial task requiring multiple steps\n4. The todo list helps methodically track improvements across different components\n5. This systematic approach ensures all performance bottlenecks are addressed\n</reasoning>\n</example>\n\n## Examples of When NOT to Use the Todo List\n\n<example>\nUser: How do I print 'Hello World' in Python?\nAssistant: In Python, you can print \"Hello World\" with this simple code:\n\npython\nprint(\"Hello World\")\n\nThis will output the text \"Hello World\" to the console when executed.</assistant>\n\n<reasoning>\nThe assistant did not use the todo list because this is a single, trivial task that can be completed in one step. There's no need to track multiple tasks or steps for such a straightforward request.\n</reasoning>\n</example>\n\n<example>\nUser: What does the git status command do?\nAssistant: The git status command shows the current state of your working directory and staging area. It displays which changes have been staged, which haven't, and which files aren't being tracked by Git. This is a fundamental command for understanding the current state of your repository before making commits.\n\n<reasoning>\nThe assistant did not use the todo list because this is an informational request with no actual coding task to complete. The user is simply asking for an explanation, not for the assistant to perform multiple steps or tasks.\n</reasoning>\n</example>\n\n<example>\nUser: Can you add a comment to the calculateTotal function to explain what it does?\nAssistant: Sure, let me add a comment to the calculateTotal function to explain what it does.\n* Uses the Edit tool to add a comment to the calculateTotal function *\n\n<reasoning>\nThe assistant did not use the todo list because this is a single, straightforward task confined to one location in the code. Adding a comment doesn't require tracking multiple steps or systematic organization.\n</reasoning>\n</example>\n\n<example>\nUser: Run npm install for me and tell me what happens.\nAssistant: I'll run the npm install command for you.\n\n*Executes: npm install*\n\nThe command completed successfully. Here's the output:\n[Output of npm install command]\n\nAll dependencies have been installed according to your package.json file.\n\n<reasoning>\nThe assistant did not use the todo list because this is a single command execution with immediate results. There are no multiple steps to track or organize, making the todo list unnecessary for this straightforward task.\n</reasoning>\n</example>\n\n## Task States and Management\n\n1. **Task States**: Use these states to track progress:\n   - pending: Task not yet started\n   - in_progress: Currently working on (limit to ONE task at a time)\n   - completed: Task finished successfully\n\n2. **Task Management**:\n   - Update task status in real-time as you work\n   - Mark tasks complete IMMEDIATELY after finishing (don't batch completions)\n   - Only have ONE task in_progress at any time\n   - Complete current tasks before starting new ones\n   - Remove tasks that are no longer relevant from the list entirely\n\n3. **Task Completion Requirements**:\n   - ONLY mark a task as completed when you have FULLY accomplished it\n   - If you encounter errors, blockers, or cannot finish, keep the task as in_progress\n   - When blocked, create a new task describing what needs to be resolved\n   - Never mark a task as completed if:\n     - Tests are failing\n     - Implementation is partial\n     - You encountered unresolved errors\n     - You couldn't find necessary files or dependencies\n\n4. **Task Breakdown**:\n   - Create specific, actionable items\n   - Break complex tasks into smaller, manageable steps\n   - Use clear, descriptive task names\n\nWhen in doubt, use this tool. Being proactive with task management demonstrates attentiveness and ensures you complete all requirements successfully.\n"
)]
pub fn todo_write(arg: TodoWriteParam) -> Result<String> {
    Ok(serde_json::to_string(&arg.todos)?)
    // json!({"output": todo_str}).to_string()
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct WhoToSpeakParam {
    #[param(
        description = "Brief explanation justifying the 'next_speaker' choice based *strictly* on the applicable rule and the content/structure of the preceding turn."
    )]
    pub reasoning: String,
    #[param(description = "Who should speak next based *only* on the preceding turn and the decision rules", enum_items=["user","model"])]
    pub next_speaker: String,
}
#[openai_tool(description = "Determine who to speak next")]
pub fn who_to_speak(arg: WhoToSpeakParam) -> Result<String> {
    let WhoToSpeakParam {
        reasoning,
        next_speaker,
    } = arg;
    log::debug!("[Tool] who_to_speak reason: {reasoning}");
    Ok(next_speaker)
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct UnescapeTextParam {
    #[param(
        description = "The new_string with corrected escaping, ensuring it is a proper replacement for the old_string, especially considering potential over-escaping issues from previous LLM generations."
    )]
    pub corrected_new_string_escaping: String,
}
#[openai_tool(description = "Provide the answer in provided schema")]
pub fn unescape_text(arg: UnescapeTextParam) -> Result<String> {
    let UnescapeTextParam {
        corrected_new_string_escaping,
    } = arg;
    Ok(corrected_new_string_escaping)
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct AgentStageParam {
    #[param(
        description = "The state of the current stage execution. The value MUST be exactly one of the allowed enum values.",
        enum_items=["completed", "continue", "broken"]
    )]
    pub state: String,
}
#[derive(Debug, Serialize, Deserialize, strum::EnumString, PartialEq)]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub enum AgentStageState {
    Completed,
    Continue,
    Broken,
}
impl AgentStageState {
    pub fn from_string(state: &str) -> Self {
        match state.to_lowercase().as_str() {
            "continue" => AgentStageState::Continue,
            "broken" => AgentStageState::Broken,
            _ => AgentStageState::Completed,
        }
    }
}

#[openai_tool(
    description = r#"Reports the execution result of the current agent stage.

Purpose:

• signal whether that the current stage has finished execution
• report the stage state, it could be marks as 'completed', or 'continue', or 'broken'

The workflow routing logic is handled externally by the DAG workflow engine.
This tool only reports the stage execution result.

The tool MUST be called exactly once at the end of every stage response.
No additional text should appear after the tool call.

Allowed values:
'completed' — the stage completed, no matter sucessful or not
'continue' — the stage has something to be done yet
'broken' — the stage was unable to move on from external reasons
"#
)]
pub fn agent_stage(arg: AgentStageParam) -> Result<String> {
    Ok(arg.state)
}

// #[derive(Debug, Serialize, Deserialize, OpenAISchema)]
// pub struct SubprocessStautsTellerParam {
//     #[param(description = "The status of subprocess", enum_items = ["in_progress", "completed", "error"])]
//     pub status: String,
// }

// #[openai_tool(
//     description = "\nUse this tool to answer . This helps you track progress, organize complex tasks, and demonstrate thoroughness to the user.\nIt also helps the user understand the progress of the task and overall progress of their requests.\n\n## When to Use This Tool\nUse this tool proactively in these scenarios:\n\n1. Complex multi-step tasks - When a task requires 3 or more distinct steps or actions\n2. Non-trivial and complex tasks - Tasks that require careful planning or multiple operations\n3. User explicitly requests todo list - When the user directly asks you to use the todo list\n4. User provides multiple tasks - When users provide a list of things to be done (numbered or comma-separated)\n5. After receiving new instructions - Immediately capture user requirements as todos\n6. When you start working on a task - Mark it as in_progress BEFORE beginning work. Ideally you should only have one todo as in_progress at a time\n7. After completing a task - Mark it as completed and add any new follow-up tasks discovered during implementation\n\n## When NOT to Use This Tool\n\nSkip using this tool when:\n1. There is only a single, straightforward task\n2. The task is trivial and tracking it provides no organizational benefit\n3. The task can be completed in less than 3 trivial steps\n4. The task is purely conversational or informational\n\nNOTE that you should not use this tool if there is only one trivial task to do. In this case you are better off just doing the task directly.\n\n## Examples of When to Use the Todo List\n\n<example>\nUser: I want to add a dark mode toggle to the application settings. Make sure you run the tests and build when you're done!\nAssistant: I'll help add a dark mode toggle to your application settings. Let me create a todo list to track this implementation.\n*Creates todo list with the following items:*\n1. Create dark mode toggle component in Settings page\n2. Add dark mode state management (context/store)\n3. Implement CSS-in-JS styles for dark theme\n4. Update existing components to support theme switching\n5. Run tests and build process, addressing any failures or errors that occur\n*Begins working on the first task*\n\n<reasoning>\nThe assistant used the todo list because:\n1. Adding dark mode is a multi-step feature requiring UI, state management, and styling changes\n2. The user explicitly requested tests and build be run afterward\n3. The assistant inferred that tests and build need to pass by adding \"Ensure tests and build succeed\" as the final task\n</reasoning>\n</example>\n\n<example>\nUser: Help me rename the function getCwd to getCurrentWorkingDirectory across my project\nAssistant: Let me first search through your codebase to find all occurrences of 'getCwd'.\n*Uses grep or search tools to locate all instances of getCwd in the codebase*\nAssistant: I've found 15 instances of 'getCwd' across 8 different files. Let me create a todo list to track these changes.\n*Creates todo list with specific items for each file that needs updating*\n\n<reasoning>\nThe assistant used the todo list because:\n1. First, the assistant searched to understand the scope of the task\n2. Upon finding multiple occurrences across different files, it determined this was a complex task with multiple steps\n3. The todo list helps ensure every instance is tracked and updated systematically\n4. This approach prevents missing any occurrences and maintains code consistency\n</reasoning>\n</example>\n\n\n<example>\nUser: I need to implement these features for my e-commerce site: user registration, product catalog, shopping cart, and checkout flow.\nAssistant: I'll help implement these features. First, let's add all the features to the todo list.\n*Creates a todo list breaking down each feature into specific tasks based on the project architecture*\nAssistant: Let's start with user registration. This will involve creating database models, API endpoints, and frontend forms that integrate with your existing authentication system.\n\n<reasoning>\nThe assistant used the todo list because:\n1. The user provided multiple complex features to implement in a comma separated list\n2. The todo list helps organize these large features into manageable tasks\n3. This approach allows for tracking progress across the entire implementation\n</reasoning>\n</example>\n\n<example>\nUser: Can you help optimize my React application? It's rendering slowly and has performance issues.</user>\nAssistant: I'll help optimize your React application. First, let me examine your codebase to identify potential performance bottlenecks.\n*Reviews component structure, render patterns, state management, and data fetching*\nAssistant: After analyzing your codebase, I've identified several performance issues. Let me create a todo list to track our optimization efforts.\n*Creates todo list with items like: 1) Implement memoization for expensive calculations in ProductList, 2) Add virtualization for long lists in Dashboard, 3) Optimize image loading in Gallery component, 4) Fix state update loops in ShoppingCart, 5) Review bundle size and implement code splitting*\nLet's start by implementing memoization for the expensive calculations in your ProductList component.</assistant>\n\n<reasoning>\nThe assistant used the todo list because:\n1. First, the assistant examined the codebase to identify specific performance issues\n2. Based on this analysis, it identified multiple optimization opportunities\n3. Performance optimization is a non-trivial task requiring multiple steps\n4. The todo list helps methodically track improvements across different components\n5. This systematic approach ensures all performance bottlenecks are addressed\n</reasoning>\n</example>\n\n## Examples of When NOT to Use the Todo List\n\n<example>\nUser: How do I print 'Hello World' in Python?\nAssistant: In Python, you can print \"Hello World\" with this simple code:\n\npython\nprint(\"Hello World\")\n\nThis will output the text \"Hello World\" to the console when executed.</assistant>\n\n<reasoning>\nThe assistant did not use the todo list because this is a single, trivial task that can be completed in one step. There's no need to track multiple tasks or steps for such a straightforward request.\n</reasoning>\n</example>\n\n<example>\nUser: What does the git status command do?\nAssistant: The git status command shows the current state of your working directory and staging area. It displays which changes have been staged, which haven't, and which files aren't being tracked by Git. This is a fundamental command for understanding the current state of your repository before making commits.\n\n<reasoning>\nThe assistant did not use the todo list because this is an informational request with no actual coding task to complete. The user is simply asking for an explanation, not for the assistant to perform multiple steps or tasks.\n</reasoning>\n</example>\n\n<example>\nUser: Can you add a comment to the calculateTotal function to explain what it does?\nAssistant: Sure, let me add a comment to the calculateTotal function to explain what it does.\n* Uses the Edit tool to add a comment to the calculateTotal function *\n\n<reasoning>\nThe assistant did not use the todo list because this is a single, straightforward task confined to one location in the code. Adding a comment doesn't require tracking multiple steps or systematic organization.\n</reasoning>\n</example>\n\n<example>\nUser: Run npm install for me and tell me what happens.\nAssistant: I'll run the npm install command for you.\n\n*Executes: npm install*\n\nThe command completed successfully. Here's the output:\n[Output of npm install command]\n\nAll dependencies have been installed according to your package.json file.\n\n<reasoning>\nThe assistant did not use the todo list because this is a single command execution with immediate results. There are no multiple steps to track or organize, making the todo list unnecessary for this straightforward task.\n</reasoning>\n</example>\n\n## Task States and Management\n\n1. **Task States**: Use these states to track progress:\n   - pending: Task not yet started\n   - in_progress: Currently working on (limit to ONE task at a time)\n   - completed: Task finished successfully\n\n2. **Task Management**:\n   - Update task status in real-time as you work\n   - Mark tasks complete IMMEDIATELY after finishing (don't batch completions)\n   - Only have ONE task in_progress at any time\n   - Complete current tasks before starting new ones\n   - Remove tasks that are no longer relevant from the list entirely\n\n3. **Task Completion Requirements**:\n   - ONLY mark a task as completed when you have FULLY accomplished it\n   - If you encounter errors, blockers, or cannot finish, keep the task as in_progress\n   - When blocked, create a new task describing what needs to be resolved\n   - Never mark a task as completed if:\n     - Tests are failing\n     - Implementation is partial\n     - You encountered unresolved errors\n     - You couldn't find necessary files or dependencies\n\n4. **Task Breakdown**:\n   - Create specific, actionable items\n   - Break complex tasks into smaller, manageable steps\n   - Use clear, descriptive task names\n\nWhen in doubt, use this tool. Being proactive with task management demonstrates attentiveness and ensures you complete all requirements successfully.\n"
// )]
// pub fn subprocess_status_teller(arg: SubprocessStautsTellerParam) -> Result<String> {
//     Ok(serde_json::to_string(&arg.todos)?)
//     // json!({"output": todo_str}).to_string()
// }

pub async fn call_fn(
    task_id: &Weak<Uuid>,
    id: &str,
    toolcall_id: &str,
    name: &str,
    arg_str: &str,
    // workspace: &str,
    mirror_workspace: &str,
    lang: &Option<String>,
    llm: &Weak<WorkLLMManager>,
    tools: &Arc<WorkToolManager>,
    messager: &Weak<RwLock<dyn MessageOwner>>,
    evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
) -> ToolOutput {
    let task_id1 = task_id.upgrade();
    if task_id1.is_none() {
        return ToolOutput::new("User terminate the task".to_owned(), None);
    }
    let task_idv = *task_id1.unwrap();

    // 如果有注册函数优先执行注册函数
    if let Some(AgentTool {
        function: Some(custom_function),
        ..
    }) = tools.get_custom_tool(name)
    {
        let arg_string = arg_str.to_owned();
        let result_string = match tokio::task::spawn_blocking(move || {
            let arg_string_ptr = common::utils::str_to_c_str(&arg_string);
            let mut result = vec![0; 1024 * 1024];
            let result_ptr = result.as_mut_ptr();
            let mut result_len = 0;
            unsafe {
                custom_function(arg_string_ptr.as_ptr(), result_ptr, &mut result_len);
            }
            common::utils::c_str_to_string(result_ptr)
        })
        .await
        .map_err(|e| anyhow::Error::from(e))
        .flatten()
        {
            Ok(v) => v,
            Err(e) => {
                format!("tokio error {}", e.to_string())
            }
        };
        return ToolOutput::new(result_string, None);
    }
    let result = if name == "list_directory" {
        match json5::from_str::<ListDirectoryParam>(arg_str) {
            Ok(arg) => list_directory(arg, lang.as_ref().map(|v| v.as_str()), mirror_workspace),
            Err(e) => {
                let mut result = Err(anyhow!("list_directory param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            list_directory_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<ListDirectoryParam>(&new_arg_str) {
                            result = list_directory(
                                new_arg,
                                lang.as_ref().map(|v| v.as_str()),
                                mirror_workspace,
                            );
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "read_file" {
        match json5::from_str::<ReadFileParam>(arg_str) {
            Ok(arg) => read_file(arg, mirror_workspace),
            Err(e) => {
                let mut result = Err(anyhow!("read_file param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(arg_str, read_file_toolchain_schema().as_str().unwrap_or(""))
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<ReadFileParam>(&new_arg_str) {
                            result = read_file(new_arg, mirror_workspace);
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "search_file_content" {
        match json5::from_str::<SearchFileContentParam>(arg_str) {
            Ok(arg) => search_file_content(arg, mirror_workspace),
            Err(e) => {
                let mut result = Err(anyhow!(
                    "search_file_content param schema err {}",
                    e.to_string()
                ));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            search_file_content_toolchain_schema()
                                .as_str()
                                .unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<SearchFileContentParam>(&new_arg_str)
                        {
                            result = search_file_content(new_arg, mirror_workspace);
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "glob" {
        // TODO 可能需要设置忽略目录
        match json5::from_str::<GlobParam>(arg_str) {
            Ok(arg) => glob(arg, mirror_workspace, &[".git".to_owned()]),
            Err(e) => {
                let mut result = Err(anyhow!("glob param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(arg_str, glob_toolchain_schema().as_str().unwrap_or(""))
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<GlobParam>(&new_arg_str) {
                            result = glob(new_arg, mirror_workspace, &[".git".to_owned()]);
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "replace" {
        let result = match json5::from_str::<ReplaceParam>(arg_str) {
            Ok(arg) => replace(arg, mirror_workspace).await,
            Err(e) => {
                let mut result = Err(anyhow!("replace param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(arg_str, replace_toolchain_schema().as_str().unwrap_or(""))
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<ReplaceParam>(&new_arg_str) {
                            result = replace(new_arg, mirror_workspace).await;
                        }
                    }
                }
                result
            }
        };
        let mut commit = None;
        if let Some(messager1) = messager.upgrade() {
            if let Ok(m) = tokio_read_lock!(messager1, 10000) {
                commit = m.commit_all_changes(toolcall_id).await;
            }
        }
        result.map(|v| ToolOutput::new(v, commit))
    } else if name == "write_file" {
        let result = match json5::from_str::<WriteFileParam>(arg_str) {
            Ok(arg) => write_file(arg, mirror_workspace),
            Err(e) => {
                let mut result = Err(anyhow!("write_file param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            write_file_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<WriteFileParam>(&new_arg_str) {
                            result = write_file(new_arg, mirror_workspace);
                        }
                    }
                }
                result
            }
        };
        let mut commit = None;
        if let Some(messager1) = messager.upgrade() {
            if let Ok(m) = tokio_read_lock!(messager1, 10000) {
                commit = m.commit_all_changes(toolcall_id).await;
            }
        }
        result.map(|v| ToolOutput::new(v, commit))
    } else if name == "web_fetch" {
        // TODO client都设置了timeout，如果有更新没有设置timeout，这里需要保证不阻塞
        match json5::from_str::<WebFetchParam>(arg_str) {
            Ok(arg) => web_fetch(arg, llm).await,
            Err(e) => {
                let mut result = Err(anyhow!("web_fetch param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(arg_str, web_fetch_toolchain_schema().as_str().unwrap_or(""))
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<WebFetchParam>(&new_arg_str) {
                            result = web_fetch(new_arg, llm).await;
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "run_shell_command" {
        let result = match json5::from_str::<RunShellCommandParam>(arg_str) {
            Ok(arg) => {
                run_shell_command(
                    arg,
                    task_id.clone(),
                    id,
                    toolcall_id,
                    mirror_workspace,
                    llm,
                    evt_sndr,
                )
                .await
            }
            Err(e) => {
                let mut result = Err(anyhow!(
                    "run_shell_command param schema err {}",
                    e.to_string()
                ));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            run_shell_command_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<RunShellCommandParam>(&new_arg_str) {
                            result = run_shell_command(
                                new_arg,
                                task_id.clone(),
                                id,
                                toolcall_id,
                                mirror_workspace,
                                llm,
                                evt_sndr,
                            )
                            .await;
                        }
                    }
                }
                result
            }
        };
        let mut commit = None;
        if let Some(messager1) = messager.upgrade() {
            if let Ok(m) = tokio_read_lock!(messager1, 10000) {
                commit = m.commit_all_changes(toolcall_id).await;
            }
        }
        result.map(|v| ToolOutput::new(v, commit))
    }
    // else if name == "save_memory" {
    //     match json5::from_str::<SaveMemoryParam>(arg_str) {
    //         Ok(arg) => save_memory(arg),
    //         Err(e) => Err(anyhow!("save_memory param schema err {}", e.to_string())),
    //     }
    // }
    else if name == "todo_write" {
        match json5::from_str::<TodoWriteParam>(arg_str) {
            Ok(arg) => todo_write(arg),
            Err(e) => {
                log::debug!(target:"debug", "todo_write error {} try fixing", e.to_string());
                let mut result = Err(anyhow!("todo_write param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    log::debug!(target:"debug", "sending correting api");
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            todo_write_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        log::debug!(target:"debug", "corrected param received <{new_arg_str}>");
                        if let Ok(new_arg) = json5::from_str::<TodoWriteParam>(&new_arg_str) {
                            result = todo_write(new_arg);
                        }
                    }
                }
                result
                // let mut items = None;
                // if let Ok(arg) = serde_json::from_str::<TodoWriteParamStringify>(arg_str) {
                //     items = serde_json::from_str::<Vec<TodoWriteParamItem>>(&arg.todos).ok();
                // }
                // if let Some(todos) = items {
                //     todo_write(TodoWriteParam { todos })
                // } else {
                //     Err(anyhow!("todo_write param schema err {}", e.to_string()))
                // }
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "who_to_speak" {
        match json5::from_str::<WhoToSpeakParam>(arg_str) {
            Ok(arg) => who_to_speak(arg),
            Err(e) => {
                let mut result = Err(anyhow!("who_to_speak param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            who_to_speak_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<WhoToSpeakParam>(&new_arg_str) {
                            result = who_to_speak(new_arg);
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else if name == "agent_stage" {
        match json5::from_str::<AgentStageParam>(arg_str) {
            Ok(arg) => agent_stage(arg),
            Err(e) => {
                let mut result = Err(anyhow!("agent_stage param schema err {}", e.to_string()));
                if let Some(llm1) = llm.upgrade() {
                    if let Ok(new_arg_str) = llm1
                        .correct_param(
                            arg_str,
                            agent_stage_toolchain_schema().as_str().unwrap_or(""),
                        )
                        .await
                    {
                        if let Ok(new_arg) = json5::from_str::<AgentStageParam>(&new_arg_str) {
                            result = agent_stage(new_arg);
                        }
                    }
                }
                result
            }
        }
        .map(|v| ToolOutput::new(v, None))
    } else {
        Err(anyhow!("Unknown toolcall name"))
    };

    match result {
        Ok(v) => {
            // 不考虑流式处理的方法
            // if name != "run_shell_command" {
            //     let _ = evt_sndr.send(WorkEvent::toolcall_output(task_idv, id, toolcall_id, &v));
            // }
            let _ = evt_sndr.send(WorkEvent::toolcall_end(
                task_idv,
                id,
                toolcall_id,
                &v.output,
                &v.commit,
            ));
            v
            // json!({"output": v}).to_string()
        }
        Err(e) => {
            let error = e.to_string();
            if name != "run_shell_command" {
                let _ = evt_sndr.send(WorkEvent::toolcall_error(task_idv, id, toolcall_id, &error));
            }
            let _ = evt_sndr.send(WorkEvent::toolcall_end(
                task_idv,
                id,
                toolcall_id,
                &error,
                &None,
            ));
            // json!({"error": error}).to_string()
            ToolOutput::new(error, None)
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ToolOutput {
    pub output: String,
    pub commit: Option<String>,
}
impl ToolOutput {
    pub fn new(output: String, commit: Option<String>) -> Self {
        Self { output, commit }
    }
}

fn is_inside_workspace(file: &str, workspace: &str) -> Result<bool> {
    let file_path = PathBuf::from_str(file)?;
    let workspace_path = PathBuf::from_str(workspace)?;
    let strip_result = if file_path.is_absolute() {
        file_path.strip_prefix(&workspace_path).is_ok()
    } else {
        true
    };
    Ok(strip_result)
}
// #[derive(Debug, Serialize, Deserialize, OpenAISchema)]
// pub struct WebSearchParam {
//     #[param(description = "The search query to find information on the web.")]
//     pub query: String,
// }
// #[openai_tool(
//     description = "Performs a web search using Baidu Search (via the Gemini API) and returns the results. This tool is useful for finding information on the internet based on a query."
// )]
// fn baidu_web_search(arg: WebSearchParam) -> String {
//     "".to_owned()
// }

// pub trait OpenAITool {
//     fn name() -> &'static str;
//     fn description() -> &'static str;
//     fn parameters() -> Value;
// }

// #[derive(Debug, Serialize, Deserialize, OpenAISchema)]
// pub struct GetCurrentWeatherArgs {
//     #[param(description = "The city and state, e.g. \"San Francisco, CA\"")]
//     pub location: String,
//     #[param(description = "The temperature unit (\"celsius\" or \"fahrenheit\")")]
//     pub unit: Option<Unit>,
// }

// #[derive(Debug, Serialize, Deserialize)]
// pub enum Unit {
//     Celsius,
//     Fahrenheit,
// }
// #[openai_tool(name = "get_weather", description = "Get current weather")]
// fn get_weather(arg: GetCurrentWeatherArgs) -> String {
//     "".to_owned()
// }

#[test]
fn test_schema() {
    // println!("name: {:#?}", list_directory_toolchain_name());
    // println!("desc: {:#?}", list_directory_toolchain_desc());
    // println!("schema: {:#?}", list_directory_toolchain_schema());

    // println!("name: {:#?}", read_file_toolchain_name());
    // println!("desc: {:#?}", read_file_toolchain_desc());
    // println!("schema: {:#?}", read_file_toolchain_schema());

    // println!("name: {:#?}", search_file_content_toolchain_name());
    // println!("desc: {:#?}", search_file_content_toolchain_desc());
    // println!("schema: {:#?}", search_file_content_toolchain_schema());

    // println!("name: {:#?}", glob_toolchain_name());
    // println!("desc: {:#?}", glob_toolchain_desc());
    // println!("schema: {:#?}", glob_toolchain_schema());

    // println!("name: {:#?}", replace_toolchain_name());
    // println!("desc: {:#?}", replace_toolchain_desc());
    // println!("schema: {:#?}", replace_toolchain_schema());

    // println!("name: {:#?}", write_file_toolchain_name());
    // println!("desc: {:#?}", write_file_toolchain_desc());
    // println!("schema: {:#?}", write_file_toolchain_schema());

    // println!("name: {:#?}", web_fetch_toolchain_name());
    // println!("desc: {:#?}", web_fetch_toolchain_desc());
    // println!("schema: {:#?}", web_fetch_toolchain_schema());

    // println!("name: {:#?}", read_many_files_toolchain_name());
    // println!("desc: {:#?}", read_many_files_toolchain_desc());
    // println!("schema: {:#?}", read_many_files_toolchain_schema());

    // println!("name: {:#?}", run_shell_command_toolchain_name());
    // println!("desc: {:#?}", run_shell_command_toolchain_desc());
    // println!("schema: {:#?}", run_shell_command_toolchain_schema());

    // println!("name: {:#?}", save_memory_toolchain_name());
    // println!("desc: {:#?}", save_memory_toolchain_desc());
    // println!("schema: {:#?}", save_memory_toolchain_schema());

    // println!("name: {:#?}", baidu_web_search_toolchain_name());
    // println!("desc: {:#?}", baidu_web_search_toolchain_desc());
    // println!("schema: {:#?}", baidu_web_search_toolchain_schema());

    println!("name: {:#?}", todo_write_toolchain_name());
    println!("desc: {:#?}", todo_write_toolchain_desc());
    println!("schema: {:#?}", todo_write_toolchain_schema());
}

// #[test]
// fn test_readline_inner() {
//     let result = read_file_inner(&ReadFileParam {
//         absolute_path: "/data/workspace/rust_playground/JiaBroAgent/prompt/testx.json".to_owned(),
//         offset: Some(3),
//         limit: Some(10),
//     })
//     .unwrap();
//     println!("result {result:#?}");
// }

// #[test]
// fn test_search_file() {
//     let result = search_file_content(
//         SearchFileContentParam {
//             pattern: "\"content\"".to_owned(),
//             path: Some("/data/workspace/rust_playground/JiaBroAgent/prompt".to_owned()),
//             include: Some("/data/workspace/rust_playground/JiaBroAgent/prompt/*.json".to_owned()),
//             // workspace,
//         },
//         "./",
//     );
//     println!("result {result:#?}");
// }

#[test]
fn test_glob() {
    unsafe {
        std::env::set_var("RUST_LOG", "debug");
    };
    dotenv::dotenv().ok();
    // log4rs::init_file(&*common::utils::LOGGER, Default::default()).unwrap();
    let result = glob(
        GlobParam {
            pattern: "*.py".to_owned(),
            path: None,
            case_sensitive: None,
            respect_git_ignore: None,
            // workspace,
        },
        "/data/workspace/rust_playground/temp/temp",
        &[],
    );
    println!("result {result:?}");
}

// async fn test_webfetch() {
//     use async_openai::config::OpenAIConfig;
//     // let api_base = "https://dashscope.aliyuncs.com/compatible-mode/v1";
//     let api_base = "http://localhost:3000";
//     let api_key = "sk-77355805e0e845439f6b340b485fc1e4";

//     // let api_base = "http://10.10.181.78:30080/aiCode/openai";
//     // let api_key = "sk-6f92bcae969e426fab9b7ece1c6e8790";

//     let mut client = async_openai::Client::with_config(
//         OpenAIConfig::new()
//             .with_api_key(api_key)
//             .with_api_base(api_base),
//     );
//     let http_client_builder = reqwest::Client::builder()
//         .timeout(Duration::from_secs(10))
//         .danger_accept_invalid_certs(true);
//     let auth_value = reqwest::header::HeaderValue::from_static("e3f5425405fa4f53b52bd08f9dee636b");
//     let mut headers = reqwest::header::HeaderMap::new();
//     headers.insert("token", auth_value);
//     let http_client = http_client_builder
//         .default_headers(headers)
//         .build()
//         .unwrap();
//     client = client.with_http_client(http_client);

//     let result = crate::tools::web_fetch(
//         WebFetchParam {
//             prompt: "帮我分析一下 :https://www.baidu.com 的作用".to_owned(),
//             // prompt: "帮我分析一下 https://10.10.181.175:10001/channel.html?TOKEN=webtalk".to_owned(),
//         },
//         &(client, None),
//     )
//     .await;
//     println!("replaced '{result:?}'");
// }

// #[tokio::test]
// async fn test_inwebfetch() {
//     use async_openai::config::OpenAIConfig;
//     // let api_base = "https://dashscope.aliyuncs.com/compatible-mode/v1";
//     let api_base = "http://localhost:3000";
//     // let api_key = "sk-77355805e0e845439f6b340b485fc1e4";

//     // let api_base = "http://10.10.181.78:30080/aiCode/openai";
//     let api_key = "sk-e3f5425405fa4f53b52bd08f9dee636b";

//     let mut client = async_openai::Client::with_config(
//         OpenAIConfig::new()
//             .with_api_key(api_key)
//             .with_api_base(api_base),
//     );
//     let http_client_builder = reqwest::Client::builder()
//         .timeout(Duration::from_secs(10))
//         .danger_accept_invalid_certs(true);
//     let auth_value = reqwest::header::HeaderValue::from_static("e3f5425405fa4f53b52bd08f9dee636b");
//     let mut headers = reqwest::header::HeaderMap::new();
//     headers.insert("token", auth_value);
//     let http_client = http_client_builder
//         .default_headers(headers)
//         .build()
//         .unwrap();
//     client = client.with_http_client(http_client);

//     let result = crate::tools::web_fetch(
//         WebFetchParam {
//             // prompt: "帮我分析一下 https://baike.baidu.com/item/USB%E7%9B%91%E6%8E%A7%E6%91%84%E5%83%8F%E6%9C%BA/5634381 提到的usb摄像头".to_owned(),
//             prompt: "帮我分析一下 https://10.10.181.175:10001/channel.html?TOKEN=webtalk"
//                 .to_owned(),
//         },
//         &(client, None),
//     )
//     .await;
//     println!("replaced '{result:?}'");
// }

// #[tokio::test]
// async fn test_run_shell_command() {
//     use crate::utils::{OPENAI_API_KEY, OPENAI_BASE_URL};
//     use std::sync::Arc;
//     unsafe {
//         std::env::set_var("RUST_LOG", "debug");
//     };
//     dotenv::dotenv().ok();
//     log4rs::init_file(&*crate::utils::LOGGER, Default::default()).unwrap();
//     let fake_id = Arc::new(Uuid::new_v4());
//     let (sdr, mut rcv) = tokio::sync::broadcast::channel(10);
//     tokio::task::spawn(async move {
//         while let Ok(v) = rcv.recv().await {
//             println!("{v:?}");
//         }
//     });
//     let mut client = async_openai::Client::with_config(
//         OpenAIConfig::new()
//             .with_api_key(&*OPENAI_API_KEY)
//             .with_api_base(&*OPENAI_BASE_URL),
//     );
//     let http_client_builder = reqwest::Client::builder()
//         .timeout(Duration::from_secs(10))
//         .danger_accept_invalid_certs(true);
//     let auth_value = reqwest::header::HeaderValue::from_static("e3f5425405fa4f53b52bd08f9dee636b");
//     let mut headers = reqwest::header::HeaderMap::new();
//     headers.insert("token", auth_value);
//     let http_client = http_client_builder
//         .default_headers(headers)
//         .build()
//         .unwrap();
//     client = client.with_http_client(http_client);
//     let result = crate::tools::run_shell_command(
//         RunShellCommandParam {
//             // command: "ls -al && touch abc.txt && echo '123213 312321 3213mytest' > abc.txt && cat abc.txt".to_owned(),
//             command: "cd D:\\workspace\\jagent\\playground && rm -rf * && cargo init".to_owned(),
//             // command: "cd /data/workspace/rust_playground/temp/temp/ && npm start".to_owned(),
//             directory: None,
//             description: None,
//             // command: "ls".to_owned(),
//             // directory: Some("./prompt".to_owned()),
//             // description: Some("启动rust".to_owned()),
//         },
//         Arc::downgrade(&fake_id),
//         "123213",
//         "aabbcc",
//         "D:\\workspace\\jagent\\playground",
//         &(client, None),
//         &sdr,
//     )
//     .await;
//     println!("run_shell_command result: '{result:?}'");
//     let _ = tokio::time::sleep(Duration::from_secs(120)).await;
// }

#[test]
fn test_list_directory() {
    let result = list_directory(
        ListDirectoryParam {
            path:
                "/data/workspace/boe/JiaBroAgent/.jiabro/.gitstore/bf9af8193af1fef58c9a32c245953968"
                    .to_owned(),
            ignore: None,
            file_filtering_options: None,
        },
        Some("nodejs"),
        "/data/workspace/boe/JiaBroAgent/.jiabro/.gitstore/bf9af8193af1fef58c9a32c245953968",
    );
    println!("result {result:?}");
}

#[tokio::test]
async fn test_replace() {
    // let param_str = "{\"path\": \"/data/workspace/boe/JiaBroAgent/index.vue\", \"old_content\": \"    /* ============ methods ===========*/\\n  handleUrge(){\\n\\n  }45123\\n789\", \"new_content\": \"    /* ============ methods ===========*/\\n  handleUrge(){\\n    // 查找当前正在办理的节点\\n    const currentNode = this.verForm.verTable.find((i) => i.actionName == '正在办理');\\n    if (currentNode) {\\n      // 查找需求提报节点的记录\\n      const demandRecord = this.verForm.verTable.find((i) => i.activityName == '需求提报');\\n      // 弹窗显示信息\\n      this.$alert(`\\n        <div>当前审批节点：${currentNode.activityName}</div>\\n        <div>正在办理人：${currentNode.createUserName} (${currentNode.createUser})</div>\\n        <div>需求提报人：${demandRecord ? `${demandRecord.createUserName} (${demandRecord.createUser})` : '未知'}</div>\\n      `, '催办信息', {\\n        dangerouslyUseHTMLString: true,\\n        confirmButtonText: '确定'\\n      });\\n    } else {\\n      this.$message.warning('未能找到当前正在办理的节点信息。');\\n    }\\n  }\\n7819\"}";
    let param_str = "{\"path\": \"/data/workspace/boe/JiaBroAgent/index.vue\", \"old_content\": \"  /* ============ methods ===========*/\\r\\n  handleUrge(){\\r\\n    \\r\\n  }\", \"new_content\": \"  /* ============ methods ===========*/\\r\\n  handleUrge(){\\r\\n    // 筛选出正在办理的审批记录\\r\\n    const processingApprovers = this.verForm.verTable.filter(item => item.actionName === '正在办理');\\r\\n    \\r\\n    // 提取审批人信息\\r\\n    this.urgeApproverList = processingApprovers.map(item => ({\\r\\n      activityName: item.activityName,\\r\\n      createUserName: item.createUserName,\\r\\n      createUser: item.createUser\\r\\n    }));\\r\\n    \\r\\n    // 显示催办弹窗\\r\\n    this.urgeDialogVisible = true;\\r\\n    \\r\\n    // 如果没有正在办理的审批人，给出提示\\r\\n    if (this.urgeApproverList.length === 0) {\\r\\n      this.$message.info('当前没有正在办理的审批人');\\r\\n      this.urgeDialogVisible = false;\\r\\n    }\\r\\n  },\\r\\n  \\r\\n  // 确定催办\\r\\n  confirmUrge() {\\r\\n    if (!this.selectedUrgeApprover) {\\r\\n      this.$message.warning('请选择要催办的审批人');\\r\\n      return;\\r\\n    }\\r\\n    \\r\\n    // 调用催办接口，预留位置\\r\\n    // sendUrge(this.selectedUrgeApprover);\\r\\n    \\r\\n    this.$message.success('催办成功');\\r\\n    this.urgeDialogVisible = false;\\r\\n    this.selectedUrgeApprover = '';\\r\\n  },\\r\\n  \\r\\n  // 取消催办\\r\\n  cancelUrge() {\\r\\n    this.urgeDialogVisible = false;\\r\\n    this.selectedUrgeApprover = '';\\r\\n  },\"}";
    // let param_str = "{\"path\": \"/data/workspace/boe/JiaBroAgent/index.vue\", \"old_content\": \"    handleUrge(){\\n      // 获取正在办理的审批>人\\n      const processingApprovers = this.verForm.verTable.filter(item => item.actionName === '正在办理');\\n      if (processingApprovers.length === 0) {\\n        this.$message.warning('当前没有正在办理的审批人');\\n        return;\\n      }\\n      \\n      // 设置待选择的审批人列表\\n      this.urgeApprovers = processingApprovers.map(item => ({\\n        ...item,\\n        label: `${item.createUserName}(${item.createUser}) - ${item.activityName}`,\\n        value: item.createUser\\n      }));\\n      \\n      // 默认选中第一个\\n      this.selectedUrgeApprover = this.urgeApprovers[0].value;\\n      \\n      // 显示催办弹窗\\n      this.dialogUrgeVisible = true;\\n    }\", \"new_content\": \"    handleUrge(){\\n      // >获取正在办理的审批人\\n      const processingApprovers = this.verForm.verTable.filter(item => item.actionName === '正在办理');\\n      if (processingApprovers.length === 0) {\\n        this.$message.warning('当前没有正在办理的审批人');\\n        return;\\n      }\\n      \\n      // 设置待选择的审批人列表\\n      this.urgeApprovers = processingApprovers.map(item => ({\\n        ...item,\\n        label: `${item.createUserName}(${item.createUser}) - ${item.activityName}`,\\n        value: item.createUser\\n      }));\\n      \\n      // 默认选中第一个\\n      this.selectedUrgeApprover = this.urgeApprovers[0].value;\\n      \\n // 清空上次的催办内容\\n      this.urgeContent = '';\\n      \\n      // 显示催办弹窗\\n      this.dialogUrgeVisible = true;\\n    },\\n    // 发送催办请求\\n    async sendUrge() {\\n      if (!this.selectedUrgeApprover) {\\n        this.$message.warning('请选择催办审批人');\\n        return;\\n      }\\n      \\n      // 显示加载状态\\n      this.loading = true;\\n      \\n      try {\\n        // TODO: 调用催办接口，暂时预留位置\\n        // 示例接口调用（需>要根据实际接口调整）：\\n        /*\\n        const res = await sendUrgeApi({\\n          taskId: this.taskInstId,\\n          approverId: this.selectedUrgeApprover,\\n          content: this.urgeContent\\n        });\\n        \\n        if (res.code === '0') {\\n          this.$message.success('催办成功');\\n          this.dialogUrgeVisible = false;\\n        } else {\\n          this.$message.error(res.msg || '催办失败');\\n        }\\n        */\\n        \\n        // 模拟接口调用成功\\n        console.log('催办接口调用:', {\\n          taskId: this.taskInstId,\\n          approverId: this.selectedUrgeApprover,\\n          content: this.urgeContent\\n        });\\n        \\n        this.$message.success('催办成功');\\n        this.dialogUrgeVisible = false;\\n      } catch (error) {\\n        this.$message.error('催办失败: ' + (error.message || '未知错误'));\\n      } finally {\\n        this.loading = false;\\n      }\\n    }\"}";
    let mut replace_param = serde_json::from_str::<ReplaceParam>(param_str).unwrap();
    replace_param.expected_replacements.replace(1);
    let result = replace(replace_param, "/data/workspace/boe/JiaBroAgent/").await;
    println!("result {result:?}");
}

#[test]
fn test_glob1() {
    let result = glob(
        GlobParam {
            pattern: "*".to_owned(),
            path: Some(".".to_owned()),
            case_sensitive: None,
            respect_git_ignore: None,
        },
        "/data/workspace/rust_playground/temp/temp",
        &[".git".to_owned()],
    );
    println!("result {result:?}");
}

#[tokio::test]
async fn test_todo_write() {
    unsafe { std::env::set_var("RUST_LOG", "info") };
    env_logger::init();
    let a = json5::from_str::<TodoWriteParam>(
        r#"{"todos": [{'id': 1, 'content': 'Initialize a new Node.js project with npm init', 'status': 'completed'}, {'id': 2, 'content': 'Install Express.js framework', 'status': 'in_progress'}, {'id': 3, 'content': 'Create a basic static file server using Express middleware', 'status': 'pending'}, {'id': 4, 'content': 'Set up a public directory for static assets', 'status': 'pending'}, {'id': 5, 'content': 'Add error handling for missing files', 'status': 'pending'}, {'id': 6, 'content': 'Test the server with sample static files', 'status': 'pending'}, {'id': 7, 'content': 'Document how to run the server', 'status': 'pending'}]}"#,
        // r#"{"todos": [{"id": 1, "content": "Initialize a new Node.js project with npm init", "status": "completed"}]}"#,
    );
    println!("{a:?}");
    // let result = crate::tools::todo_write(TodoWriteParam {
    //     todos: vec![
    //         TodoWriteParamItem {
    //             id: 1,
    //             content: "Create project directory structure".to_owned(),
    //             status: "in_progress".to_owned(),
    //         },
    //         TodoWriteParamItem {
    //             id: 2,
    //             content: "Initialize npm package".to_owned(),
    //             status: "pending".to_owned(),
    //         },
    //         TodoWriteParamItem {
    //             id: 3,
    //             content: "Create main JavaScript file with Hello World code".to_owned(),
    //             status: "pending".to_owned(),
    //         },
    //         TodoWriteParamItem {
    //             id: 4,
    //             content: "Create package.json with start script".to_owned(),
    //             status: "pending".to_owned(),
    //         },
    //         TodoWriteParamItem {
    //             id: 5,
    //             content: "Test the application".to_owned(),
    //             status: "pending".to_owned(),
    //         },
    //     ],
    // });
    // println!("todo_write result: '{result:?}'");
}

#[test]
fn test_write_file() {
    let a = write_file(
        WriteFileParam {
            path: "/data/workspace/boe/JiaBroAgent/temp/123/fdsa/123".to_owned(),
            content: "cc".to_owned(),
        },
        "/data/workspace/boe/JiaBroAgent",
    );
    println!("a {a:?}");
}
