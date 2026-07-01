//! `git` 为基于libgit的模块，负责对agent工作输出的版本做管理
use crate::{
    git::sync_to_source_branch,
    prompt::{ASSIST_CONFIRM, SYSTEM_PROMPT, get_system_context},
    utils::{LANG_SPECS, scan_dir},
    work::{MemoryItem, MemoryItemContent, MessageOwner, PredefinePrompt, WorkLLMManager},
};
use anyhow::{Result, anyhow};
use async_openai::{
    error::OpenAIError,
    types::{
        ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageArgs,
        ChatCompletionRequestAssistantMessageContent, ChatCompletionRequestMessage,
        ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestToolMessage,
        ChatCompletionRequestToolMessageContent, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageArgs, ChatCompletionRequestUserMessageContent,
        CompletionUsage,
    },
};
use async_trait::async_trait;
use common::{
    elogger, tokio_mutex_lock, tokio_read_lock,
    utils::{DAGNAME, GITSTORE, MEMSTORE, PREFERENCE, ROAMING},
};
use git2::{
    Commit, Delta, Error, IndexConflict, MergeOptions, Oid, Repository, RepositoryState, ResetType,
    Signature, build::CheckoutBuilder,
};
use git2::{IndexAddOption, StatusOptions};
use serde::{Deserialize, Serialize};
use std::{io::LineWriter, time::Duration};
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Weak},
};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

/// Git消息管理器，在此模式下开启DAG模式，即用户工作区视为A，agent工作区B，用户工作区对B的影子分支C
///
/// 在此管理器下的设计模式如下:
/// A = 不可变源，是用户操作的部分
/// B = 可变本地库，是agent工作区
/// C = 可变镜像库，是用户端agent的映射
#[derive(Clone)]
pub struct GitMessageManager {
    // session id，全局唯一，主要用于记忆
    aid: Arc<RwLock<Uuid>>,
    // 用户工作区
    workspace: Arc<RwLock<String>>,
    // agent工作区
    mirror_workspace: Arc<RwLock<String>>,
    // 用户期待开发语言
    lang: Arc<RwLock<Option<String>>>,
    // 为了减少句柄使用而设计的原子锁型文件读写
    memory_file: Arc<Mutex<std::fs::File>>,
    // task全部记录，暂定，目前无用
    tasks: Vec<Vec<ChatCompletionRequestMessage>>,
    // 长期agent记忆，包括所有task的总结和每次merge的diff
    long_term_memory: Vec<String>,
    // 上一轮对话后助手的总结或提示，用于下一轮对话中和自然语言衔接
    assist_followup: Vec<ChatCompletionRequestMessage>,
    // 系统提示词和用户环境的缓存，每轮都需更新，临时缓存用于其他非业务请求
    cache_context: Vec<ChatCompletionRequestMessage>,
    // 大模型管理器的弱指针
    assistant: Weak<WorkLLMManager>,
    // 预定义提示词
    predefined_prompts: Vec<PredefinePrompt>,
}

impl GitMessageManager {
    /// 初始化消息管理器，包含了对用户区的初始化操作
    pub async fn new(
        aid: &Arc<RwLock<Uuid>>,
        workspace: &Arc<RwLock<String>>,
        lang: &Arc<RwLock<Option<String>>>,
        // cache_nb: usize,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<Self> {
        let (mirror_workspace, fs, long_term_memory) = Self::init(
            &tokio_read_lock!(workspace, 10000)?,
            &*tokio_read_lock!(lang, 10000)?,
        )?;
        Ok(Self {
            aid: aid.clone(),
            workspace: workspace.to_owned(),
            mirror_workspace: Arc::new(RwLock::new(mirror_workspace)),
            lang: lang.clone(),
            memory_file: Arc::new(Mutex::new(fs)),
            tasks: vec![],
            long_term_memory,
            cache_context: vec![],
            assistant: Arc::downgrade(assistant),
            assist_followup: vec![],
            predefined_prompts: vec![],
        })
    }
    /// 消息管理初始化方法，是整个管理器的核心，负责对DAG整个链路的可靠性管理
    pub fn init(
        workspace: &str,
        language: &Option<String>,
    ) -> Result<(String, std::fs::File, Vec<String>)> {
        // 用户工作区初始化，包括检查git
        let mut workspace_path = PathBuf::from_str(workspace)?;
        let workspace_path_str = workspace_path.to_str().unwrap_or("").to_owned();
        if !workspace_path.exists() {
            return Err(anyhow!("no such folder {workspace_path_str}"));
        }
        if workspace_path.is_relative() {
            workspace_path = workspace_path.canonicalize()?;
        }
        // let git_open = git2::Repository::open(&workspace_path);
        let workspace_hash = common::utils::str_md5(&workspace_path_str)?;
        // agent工作目录的检查
        let mut roaming_path = PathBuf::from_str(&*ROAMING)?;
        if !roaming_path.exists() {
            std::fs::create_dir_all(&roaming_path)?;
        }
        if !roaming_path.exists() {
            std::fs::create_dir_all(&roaming_path)?;
        }
        if roaming_path.is_relative() {
            roaming_path = roaming_path.canonicalize()?;
        }
        let gitstore_path = roaming_path.join(&*GITSTORE);
        if !gitstore_path.exists() {
            std::fs::create_dir_all(&gitstore_path)?;
        }
        // agent工作目录记忆库的检查
        let memstore_path = roaming_path.join(&*MEMSTORE);
        if !memstore_path.exists() {
            std::fs::create_dir_all(&memstore_path)?;
        }
        // agent工作目录下的用户区镜像
        let mirror_workspace_path = gitstore_path.join(&workspace_hash);
        let mirror_memstore_path = memstore_path.join(&workspace_hash);
        let mirror_workspace_path_str = mirror_workspace_path.to_string_lossy();
        let preference_path = PREFERENCE.to_owned();

        // 用户工作区git保证存在
        let user_repo = match git2::Repository::open(&workspace_path) {
            Ok(user_git) => {
                let _ = check_add_gitignore(&workspace_path, &vec![preference_path])?;
                user_git
            }
            Err(_) => {
                log::info!("GitMessager open <{workspace}> failed, trying to <<git init>>");
                let lang = match &language {
                    Some(v) => v.to_string(),
                    None => scan_dir(&workspace_path_str).unwrap_or("nodejs".to_owned()),
                };
                let spec = LANG_SPECS
                    .get(&lang)
                    .unwrap_or(LANG_SPECS.get("nodejs").unwrap());
                let mut skips = spec.get_skips().clone();
                skips.push(preference_path);
                let repo = Repository::init(&workspace_path)?;
                let _ = check_add_gitignore(&workspace_path, &skips)?;
                let _ = commit_all_repo_changes(&repo, "init")?;
                repo
            }
        };
        log::info!(
            "GitMessager initializing [A->B]=<{workspace}> into <{mirror_workspace_path_str}>"
        );
        // 记忆库文件操作句柄
        // windows 不允许read的同时可以append
        let mut fs = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            // .append(true)
            .open(&mirror_memstore_path)?;
        let mirror_exist = mirror_workspace_path.exists();
        // 如果agent工作区存在，则尝试git打开用户工作区，因为我们上面已经确保文件夹存在了，所以不能打开时认为是git没有被初始化，此时尝试对用户工作区做最初的git初始化
        let long_term_memory = if !mirror_exist {
            // git clone操作
            log::info!(
                "GitMessager downloading [A->B]=<{workspace}> into <{mirror_workspace_path_str}>"
            );
            let mut fetch_options = git2::FetchOptions::new();
            fetch_options.download_tags(git2::AutotagOption::All);
            let agent_repo = git2::Repository::clone(&workspace_path_str, &mirror_workspace_path)?;
            // 反向在用户区内创建dag源和dag分支
            log::info!(
                "GitMessager initializing [B->C]=<{mirror_workspace_path_str}> into <{workspace}>"
            );
            sync_to_dag_branch(&user_repo, &agent_repo)?;
            // 初始状态，长时记忆为空
            vec![]
        } else {
            // agent以用户工作区为中心作同步操作
            // 获得最新的长时memory
            log::info!(
                "GitMessager synchronizing [A->B]=<{workspace}> into <{mirror_workspace_path_str}>"
            );
            sync_to_source_branch(&workspace_path, &mirror_workspace_path, &mut fs)?
        };
        // let long_term_memory = Self::get_memory(&mut fs);
        log::info!("long_term_memory is {long_term_memory:?}");
        Ok((
            mirror_workspace_path.to_str().unwrap_or("").to_string(),
            fs,
            long_term_memory
                .into_iter()
                .map(|v| match v.content {
                    Some(MemoryItemContent::Summary(t)) => Some(t),
                    Some(MemoryItemContent::UserMerge(t)) => Some(t),
                    _ => None,
                })
                .filter(|v| v.is_some())
                .map(|v| v.unwrap())
                .collect(),
        ))
    }

    /// 任务结束时的记忆存入磁盘
    async fn memorize(
        &self,
        tid: Uuid,
        items: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        log::info!("GitMessager memorizing {tid} ");
        let mut memory_file = tokio_mutex_lock!(self.memory_file, 10000)?;
        let _ = memory_file.seek(SeekFrom::End(0));
        let sid = *tokio_read_lock!(self.aid, 10000)?;
        // memory_file.write(b"\n")?;
        for item in items {
            let memories = match item {
                ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
                    content: ChatCompletionRequestUserMessageContent::Text(text),
                    ..
                }) => vec![MemoryItem::new(
                    sid,
                    tid,
                    None,
                    None,
                    Some(MemoryItemContent::UserInput(text)),
                )],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        content: Some(ChatCompletionRequestAssistantMessageContent::Text(text)),
                        ..
                    },
                ) => vec![MemoryItem::new(
                    sid,
                    tid,
                    None,
                    None,
                    Some(MemoryItemContent::AssistOutput(text)),
                )],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        tool_calls: Some(tool_calls),
                        ..
                    },
                ) => tool_calls
                    .into_iter()
                    .map(|v| {
                        MemoryItem::new(
                            sid,
                            tid,
                            Some(v.id),
                            None,
                            Some(MemoryItemContent::ToolInput {
                                name: v.function.name,
                                param: v.function.arguments,
                            }),
                        )
                    })
                    .collect(),
                #[allow(deprecated)]
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        function_call: Some(function_call),
                        ..
                    },
                ) => vec![MemoryItem::new(
                    sid,
                    tid,
                    None,
                    None,
                    Some(MemoryItemContent::ToolInput {
                        name: function_call.name,
                        param: function_call.arguments,
                    }),
                )],
                ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                    content: ChatCompletionRequestToolMessageContent::Text(text),
                    tool_call_id,
                    commit,
                }) => {
                    vec![MemoryItem::new(
                        sid,
                        tid,
                        Some(tool_call_id),
                        commit.clone(),
                        Some(MemoryItemContent::ToolOutput(text)),
                    )]
                }
                _ => vec![],
            };
            for memory in memories {
                if let Ok(s) = serde_json::to_string(&memory) {
                    memory_file.write(format!("{s}\n").as_bytes())?;
                }
            }
        }
        if let Some(s) = summary {
            let summary_memory =
                MemoryItem::new(sid, tid, None, None, Some(MemoryItemContent::Summary(s)));
            if let Ok(s) = serde_json::to_string(&summary_memory) {
                memory_file.write(format!("{s}\n").as_bytes())?;
            }
        }

        memory_file.flush()?;
        Ok(())
    }
    /// 获取实际工作区
    pub fn get_mirror_workspace(&self) -> Arc<RwLock<String>> {
        self.mirror_workspace.clone()
    }
    // /// 获取长时记忆，长时记忆包括总结和merge结果
    // fn get_memory(fs: &mut std::fs::File) -> Vec<MemoryItem> {
    //     let _ = fs.seek(SeekFrom::Start(0));
    //     let mut data = vec![];
    //     let _ = fs.read_to_end(&mut data);
    //     data.split(|v| *v == 0x0A)
    //         .map(|v| String::from_utf8_lossy(v))
    //         .map(|v| serde_json::from_str::<MemoryItem>(&v))
    //         .filter(|v| {
    //             v.as_ref()
    //                 .map(|s| match &s.content {
    //                     Some(MemoryItemContent::Summary(_)) => true,
    //                     Some(MemoryItemContent::UserMerge(_)) => true,
    //                     _ => false,
    //                 })
    //                 .unwrap_or(false)
    //         })
    //         .map(|v| v.unwrap())
    //         .collect::<Vec<MemoryItem>>()
    // }
}

#[async_trait]
impl MessageOwner for GitMessageManager {
    async fn reset(&mut self) -> Result<()> {
        self.tasks.clear();
        self.long_term_memory.clear();
        self.cache_context.clear();
        self.predefined_prompts.clear();
        self.assist_followup.clear();

        let (mirror_workspace, fs, long_term_memory) = Self::init(
            &tokio_read_lock!(self.workspace, 10000)?,
            &*tokio_read_lock!(self.lang, 10000)?,
        )?;
        self.mirror_workspace = Arc::new(RwLock::new(mirror_workspace));
        self.memory_file = Arc::new(Mutex::new(fs));
        self.long_term_memory = long_term_memory;
        Ok(())
    }
    // async fn reconfig(
    //     &mut self,
    //     sid: Option<Uuid>,
    //     workspace: &Option<String>,
    //     lang: &Option<String>,
    //     reset: bool,
    // ) -> Result<()> {
    //     let mut should_reset = reset;
    //     if let Some(w) = sid {
    //         self.sid = w;
    //         should_reset = true;
    //     }
    //     if let Some(workspace1) = workspace {
    //         let mut w2 = tokio_write_lock!(self.workspace, 10000)?;
    //         if *w2 != *workspace1 {
    //             *w2 = workspace1.to_owned();
    //             should_reset = true;
    //         }
    //     }
    //     if let Some(lang1) = lang {
    //         let mut l2 = tokio_write_lock!(self.lang, 10000)?;
    //         if l2.as_ref().map(|v| *v != *lang1).unwrap_or(true) {
    //             l2.replace(lang1.to_owned());
    //         }
    //     }

    //     if should_reset {
    //         self.tasks.clear();
    //         self.long_term_memory.clear();
    //         self.cache_context.clear();
    //         self.predefined_prompts.clear();
    //         self.assist_followup.clear();

    //         let (mirror_workspace, fs, long_term_memory) = Self::init(
    //             &tokio_read_lock!(self.workspace, 10000)?,
    //             &*tokio_read_lock!(self.lang, 10000)?,
    //         )?;
    //         self.mirror_workspace = Arc::new(RwLock::new(mirror_workspace));
    //         self.memory_file = Arc::new(Mutex::new(fs));
    //         self.long_term_memory = long_term_memory;
    //     }
    //     Ok(())
    // }
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        self.predefined_prompts.clear();
        self.predefined_prompts.extend_from_slice(prompts);
    }
    fn get_prompts(&self) -> Vec<PredefinePrompt> {
        self.predefined_prompts.clone()
    }
    /// 生成上下文消息，该git管理器增加了git A->B并B->的工作流
    async fn generate_context_message(&mut self) -> Result<Vec<ChatCompletionRequestMessage>> {
        let aid = *tokio_read_lock!(self.aid, 10000)?;
        let workspace = tokio_read_lock!(self.workspace, 10000)?.clone();
        let mirror_workspace = tokio_read_lock!(self.mirror_workspace, 10000)?.clone();
        let lang = tokio_read_lock!(self.lang, 10000)?.clone();
        let mut real_context: Vec<ChatCompletionRequestMessage> =
            if self.predefined_prompts.len() > 0 {
                self.predefined_prompts
                    .iter()
                    .map(|PredefinePrompt { role: r, prompt: v }| {
                        if r == "system" {
                            ChatCompletionRequestSystemMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else if r == "user" {
                            ChatCompletionRequestUserMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else if r == "assistant" {
                            ChatCompletionRequestAssistantMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else {
                            Err(OpenAIError::InvalidArgument(
                                "no such prompt type".to_owned(),
                            ))
                        }
                    })
                    .filter(|v| v.is_ok())
                    .map(|v| v.unwrap().into())
                    .collect()
            } else {
                vec![
                    ChatCompletionRequestSystemMessageArgs::default()
                        .content(SYSTEM_PROMPT)
                        .build()?
                        .into(),
                    ChatCompletionRequestUserMessageArgs::default()
                        .content(get_system_context(
                            &mirror_workspace,
                            lang.as_ref().map(|v| v.as_str()),
                        ))
                        .build()?
                        .into(),
                ]
            };
        // 尝试同步，并将diff数据写入memory中，并获取
        self.long_term_memory = {
            log::info!("GitMessager synchronizing [A->B] message context for {aid}",);
            let mut fs = tokio_mutex_lock!(self.memory_file, 10000)?;
            sync_to_source_branch(&workspace, &mirror_workspace, &mut fs)?
                .into_iter()
                .filter(|v| v.sid == aid)
                .map(|v| match v.content {
                    Some(MemoryItemContent::Summary(t)) => Some(t),
                    Some(MemoryItemContent::UserMerge(t)) => Some(t),
                    _ => None,
                })
                .filter(|v| v.is_some())
                .map(|v| v.unwrap())
                .collect()
        };

        // 将memory tag移除
        self.cache_context = real_context.clone();

        let mut followup = self.assist_followup.split_off(0);
        real_context.append(&mut followup.clone());
        self.cache_context.append(&mut followup);

        if self.long_term_memory.len() > 0 {
            let memory_items = self
                .long_term_memory
                .iter()
                .enumerate()
                .map(|(i, v)| format!("\n**Work Round No.{i}:**\n{v}\n"))
                .collect::<Vec<String>>()
                .join("");
            let title = format!("**What we have done this far:** \n {memory_items}");
            real_context.push(
                ChatCompletionRequestUserMessageArgs::default()
                    .content(format!("\n<memory>\n{title}\n</memory>\n",))
                    .build()?
                    .into(),
            );
        }
        let confirm_message: ChatCompletionRequestMessage =
            ChatCompletionRequestAssistantMessageArgs::default()
                .content(ASSIST_CONFIRM)
                .build()?
                .into();
        real_context.push(confirm_message.clone());
        self.cache_context.push(confirm_message);
        Ok(real_context)
    }

    /// 将对话记录落盘
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        chat_history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<Option<CompletionUsage>> {
        let aid = *tokio_read_lock!(self.aid, 10000)?;
        log::info!("GitMessager summarizing message context for {aid}-{tid}",);
        let mut usage = None;
        let summary = if chat_history
            .iter()
            .find(|v| matches!(v, ChatCompletionRequestMessage::Tool(_)))
            .is_some()
        {
            // 简单的多轮对话衔接，如果最后一句话是大模型的输出，将其保存下来，用于下一轮的开始，并将其他对话总结压缩
            if let Some(v) = chat_history.last() {
                if let ChatCompletionRequestMessage::Assistant(msg) = v {
                    if msg.content.is_some() {
                        self.assist_followup.clear();
                        self.assist_followup.push(v.clone());
                    }
                }
            }
            let summary_messages = [self.cache_context.split_off(0), chat_history.clone()]
                .into_iter()
                .flatten()
                .map(|v| v.clone())
                .collect::<Vec<ChatCompletionRequestMessage>>();
            let (summaried, usage1) = self
                .assistant
                .upgrade()
                .ok_or(anyhow!(
                    "assistant weak ptr upgrade failed for memorize_task"
                ))?
                .summary_history(summary_messages)
                .await?;
            self.long_term_memory.push(summaried.clone());
            self.tasks.push(chat_history.clone());
            usage = usage1;
            Some(summaried)
        } else {
            None
        };
        self.memorize(tid, chat_history, summary).await?;
        Ok(usage)
    }

    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>> {
        let mut fs = tokio_mutex_lock!(self.memory_file, 10000)?;
        let _ = fs.seek(SeekFrom::Start(0))?;
        let mut data = vec![];
        let _ = fs.read_to_end(&mut data);
        drop(fs);
        Ok(data
            .split(|v| *v == 0x0A)
            .map(|v| String::from_utf8_lossy(v))
            .map(|v| serde_json::from_str::<MemoryItem>(&v))
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .filter(|v| {
                sid.map(|s| s == v.sid).unwrap_or(true) && tid.map(|t| t == v.tid).unwrap_or(true)
            })
            .map(|v| v.clone())
            .collect::<Vec<MemoryItem>>())
    }
    async fn get_workspace(&self) -> Result<String> {
        Ok(tokio_read_lock!(self.workspace, 10000)?.clone())
    }
    fn get_mirror_workspace(&self) -> Arc<RwLock<String>> {
        self.mirror_workspace.clone()
    }
    // async fn relocate_memory(&mut self, tid: Uuid, commit: String, text: String) -> Result<()> {
    //     // 取得记忆库文件句柄
    //     let mut fs = tokio_mutex_lock!(self.memory_file, 10000)?;
    //     // 读取文件内容
    //     let _ = fs.seek(SeekFrom::Start(0))?;
    //     let mut data = vec![];
    //     let _ = fs.read_to_end(&mut data);
    //     // 定位commit id 位置
    //     let mut output = vec![];
    //     for memory in data
    //         .split(|v| *v == 0x0A)
    //         .map(|v| String::from_utf8_lossy(v))
    //         .map(|v| serde_json::from_str::<MemoryItem>(&v))
    //         .filter(|v| v.is_ok())
    //         .map(|v| v.unwrap())
    //     {
    //         if memory
    //             .commit
    //             .as_ref()
    //             .map(|v| *v == commit)
    //             .unwrap_or(false)
    //         {
    //             break;
    //         }
    //         if let Ok(s) = serde_json::to_string(&memory) {
    //             output.extend_from_slice(format!("{s}\n").as_bytes());
    //         }
    //     }
    //     // 截取并保留文件内容
    //     fs.set_len(output.len() as u64)?;
    //     // 尝试写入user merge内容
    //     let _ = fs.seek(SeekFrom::End(0))?;
    //     let user_merge = MemoryItem {
    //         sid: self.sid,
    //         tid,
    //         tool_id: None,
    //         commit: Some(commit),
    //         content: Some(MemoryItemContent::UserMerge(text.clone())),
    //     };
    //     if let Ok(s) = serde_json::to_string(&user_merge) {
    //         let _ = fs.write_all(format!("{s}\n").as_bytes())?;
    //         fs.flush()?;
    //         // 在assist_followup添加提示，使大模型可感知
    //         self.assist_followup.push(
    //             ChatCompletionRequestUserMessageArgs::default()
    //                 .content(text)
    //                 .build()
    //                 .map(|s| {
    //                     let t: ChatCompletionRequestMessage = s.into();
    //                     t
    //                 })?,
    //         );
    //     }
    //     drop(fs);
    //     Ok(())
    // }
}

#[test]
fn test_walker() {
    let mut walker = walkdir::WalkDir::new("/data/workspace/boe/JiaBroAgent/common")
        .max_depth(1)
        .into_iter();
    while let Some(entry) = walker.next() {
        let entry = entry.unwrap();
        let entry_path = entry.path();
        println!("entry_path {entry_path:?}");
    }
}

#[test]
fn test_git_init() {
    let a = GitMessageManager::init(
        "/data/workspace/rust_playground/temp/temp",
        &Some("nodejs".to_owned()),
    );
    match a {
        Ok((c, _d, e)) => {
            println!("c {c}, e {e:?}",);
        }
        Err(e) => {
            println!("e {e:?}",);
        }
    }
}
