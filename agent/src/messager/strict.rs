//! `git` 为基于libgit的模块，负责对agent工作输出的版本做管理
use crate::{
    llm::manager::WorkLLMManager,
    prompt::{ASSIST_CONFIRM, SYSTEM_PROMPT, get_system_context},
    utils::{LANG_SPECS, UserCodingInfo, UserFilePart, UserFiles, scan_dir},
    work::{MemoryItem, MemoryItemContent, MessageOwner, PredefinePrompt},
};
use anyhow::{Result, anyhow};
use async_openai::{
    error::OpenAIError,
    types::{
        ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageArgs,
        ChatCompletionRequestAssistantMessageContent, ChatCompletionRequestDeveloperMessage,
        ChatCompletionRequestDeveloperMessageContent, ChatCompletionRequestMessage,
        ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestToolMessage,
        ChatCompletionRequestToolMessageContent, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageArgs, ChatCompletionRequestUserMessageContent,
    },
};
use async_trait::async_trait;
use common::{
    elogger, tokio_mutex_lock, tokio_read_lock,
    utils::{AGENTNAME, GITSTORE, MEMSTORE, PREFERENCE, ROAMING, UPLOADDIR},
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
    sid: Weak<Uuid>,
    // 用户+agent工作区+lang
    workspace: Arc<RwLock<UserCodingInfo>>,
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
        sid: &Option<Uuid>,
        workspace: &Arc<RwLock<UserCodingInfo>>,
        // cache_nb: usize,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<(Self, Arc<Uuid>)> {
        let agent_workspace = tokio_read_lock!(workspace, 10000)?.clone();
        let (fs, all_memories) = Self::init(&agent_workspace)
            .map_err(|e| anyhow!("Git workspace init failed {}", e.to_string()))?;
        // 如果用户没有设置，则默认沿用之前的sid，如果用户有设置，则默认aid应该和sid一致，否则覆盖
        let sid_strong = if let Some(usid) = sid {
            Arc::new(*usid)
        } else {
            all_memories
                .last()
                .map(|v| Arc::new(v.sid))
                .unwrap_or(Arc::new(Uuid::new_v4()))
        };
        let assist_followup = if let Some(followup) = get_last_followup(*sid_strong, &all_memories)
        {
            ChatCompletionRequestAssistantMessageArgs::default()
                .content(followup.as_str())
                .build()
                .map(|s| {
                    let t: ChatCompletionRequestMessage = s.into();
                    vec![t]
                })
                .unwrap_or(vec![])
        } else {
            vec![]
        };
        let long_term_memory = all_memories
            .into_iter()
            .filter(|v| v.sid == *sid_strong)
            .map(|v| match v.content {
                Some(MemoryItemContent::Summary(t)) => Some(t),
                Some(MemoryItemContent::UserMerge(t)) => Some(t),
                _ => None,
            })
            .filter(|v| v.is_some())
            .map(|v| v.unwrap())
            .collect();
        Ok((
            Self {
                sid: Arc::downgrade(&sid_strong),
                workspace: workspace.clone(),
                // lang: lang.clone(),
                memory_file: Arc::new(Mutex::new(fs)),
                tasks: vec![],
                long_term_memory,
                cache_context: vec![],
                assistant: Arc::downgrade(assistant),
                assist_followup,
                predefined_prompts: vec![],
            },
            sid_strong,
        ))
    }
    /// 消息管理初始化方法，是整个管理器的核心，负责对DAG整个链路的可靠性管理
    pub fn init(workspace: &UserCodingInfo) -> Result<(std::fs::File, Vec<MemoryItem>)> {
        let UserCodingInfo {
            user_workspace,
            agent_workspace,
            lang: language,
        } = workspace;
        let agent_workspace = agent_workspace
            .as_ref()
            .ok_or(anyhow!("agent workspace missing"))?;
        // 用户工作区初始化，包括检查git
        let mut workspace_path = PathBuf::from_str(user_workspace)?;
        let workspace_path_str = workspace_path.to_str().unwrap_or("").to_owned();
        if !workspace_path.exists() {
            return Err(anyhow!("no such folder {workspace_path_str}"));
        }
        if workspace_path.is_relative() {
            workspace_path = workspace_path.canonicalize()?;
        }
        let workspace_hash = common::utils::str_md5(&workspace_path_str)?;
        // let workspace_hash = sid.to_string();
        // agent工作目录的检查
        let mut roaming_path = PathBuf::from_str(&*ROAMING)?;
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
        let agent_workspace_path = PathBuf::from_str(agent_workspace)?;
        let agent_memstore_path = memstore_path.join(&workspace_hash);
        let agent_workspace_path_str = agent_workspace_path.to_string_lossy();
        let preference_path = PREFERENCE.to_owned();
        // 用户工作区git保证存在
        let user_repo = match git2::Repository::open(&workspace_path) {
            Ok(user_git) => {
                let _ = check_add_gitignore(&workspace_path, &vec![preference_path])?;
                user_git
            }
            Err(_) => {
                log::info!("GitMessager open <{user_workspace}> failed, trying to <<git init>>");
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
            "GitMessager initializing [A->B]=<{user_workspace}> into <{agent_workspace_path_str}>"
        );
        // 记忆库文件操作句柄
        // windows 不允许read的同时可以append
        let mut fs = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            // .append(true)
            .open(&agent_memstore_path)?;
        let should_git_clone = !agent_workspace_path.exists()
            || git2::Repository::open(&agent_workspace_path).is_err();
        // 如果agent工作区存在，则尝试git打开用户工作区，因为我们上面已经确保文件夹存在了，所以不能打开时认为是git没有被初始化，此时尝试对用户工作区做最初的git初始化
        let long_term_memory = if should_git_clone {
            // git clone操作
            log::info!(
                "GitMessager downloading [A->B]=<{user_workspace}> into <{agent_workspace_path_str}>"
            );
            let mut fetch_options = git2::FetchOptions::new();
            fetch_options.download_tags(git2::AutotagOption::All);
            let agent_repo = git2::Repository::clone(&workspace_path_str, &agent_workspace_path)?;

            let source_changes = get_all_file_changes(&user_repo)?;

            apply_user_changes(&agent_repo, &workspace_path, source_changes)?;
            // 反向在用户区内创建dag源和dag分支
            log::info!(
                "GitMessager initializing [B->C]=<{agent_workspace_path_str}> into <{user_workspace}>"
            );
            sync_back_to_source(&user_repo, &agent_repo)?;
            // 初始状态，长时记忆为空
            vec![]
        } else {
            // agent以用户工作区为中心作同步操作
            // 获得最新的长时memory
            log::info!(
                "GitMessager synchronizing [A->B]=<{user_workspace}> into <{agent_workspace_path_str}>"
            );
            sync_to_source_branch(&workspace_path, &agent_workspace_path, &mut fs)?
        };
        // let long_term_memory = Self::get_memory(&mut fs);
        log::info!("long_term_memory is {long_term_memory:?}");
        Ok((fs, long_term_memory))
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
        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid drop when git memorizing"))?;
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
                ChatCompletionRequestMessage::Developer(
                    ChatCompletionRequestDeveloperMessage {
                        content: ChatCompletionRequestDeveloperMessageContent::Text(text),
                        ..
                    },
                ) => {
                    vec![MemoryItem::new(
                        sid,
                        tid,
                        None,
                        None,
                        Some(MemoryItemContent::Developer(text)),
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
    // /// 和get_history类似但属于在没有实例化的前提下寻找长期记忆
    // pub fn get_memory(
    //     workspace_path_str: &str,
    //     sid: Option<Uuid>,
    //     tid: Option<Uuid>,
    // ) -> Result<Vec<MemoryItem>> {
    //     let workspace_hash = common::utils::str_md5(workspace_path_str)?;
    //     let roaming_path = PathBuf::from_str(&format!(".{}", &*AGENTNAME))?;
    //     let memstore_path = roaming_path.join(&*MEMSTORE);
    //     let memory_path = memstore_path.join(&workspace_hash);
    //     let mut fs = std::fs::File::open(&memory_path)?;
    //     let mut data = vec![];
    //     let _ = fs.read_to_end(&mut data);
    //     drop(fs);
    //     Ok(data
    //         .split(|v| *v == 0x0A)
    //         .map(|v| String::from_utf8_lossy(v))
    //         .map(|v| serde_json::from_str::<MemoryItem>(&v))
    //         .filter(|v| v.is_ok())
    //         .map(|v| v.unwrap())
    //         .filter(|v| {
    //             sid.map(|s| s == v.sid).unwrap_or(true) && tid.map(|t| t == v.tid).unwrap_or(true)
    //         })
    //         .map(|v| v.clone())
    //         .collect::<Vec<MemoryItem>>())
    // }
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

        let (fs, all_memories) = Self::init(&tokio_read_lock!(self.workspace, 10000)?.clone())?;
        self.memory_file = Arc::new(Mutex::new(fs));

        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid drop when git resetting"))?;
        self.long_term_memory = all_memories
            .into_iter()
            .filter(|v| v.sid == sid)
            .map(|v| match v.content {
                Some(MemoryItemContent::Summary(t)) => Some(t),
                Some(MemoryItemContent::UserMerge(t)) => Some(t),
                _ => None,
            })
            .filter(|v| v.is_some())
            .map(|v| v.unwrap())
            .collect();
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
    async fn generate_context_message(
        &mut self,
    ) -> Result<(Vec<ChatCompletionRequestMessage>, Option<String>)> {
        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid drop when git generate_context_message"))?;
        let (user_workspace, agent_workspace, lang) = {
            let workspace = tokio_read_lock!(self.workspace, 10000)?;
            let user_workspace = workspace.get_user_workspace();
            let agent_workspace = workspace
                .get_agent_workspace()
                .ok_or(anyhow!("agent workspace empty generate_context_message"))?;
            let lang = workspace.get_lang();
            (user_workspace, agent_workspace, lang)
        };
        // 预制提示词 = 系统提示词 + 用户环境扫描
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
                        .content(SYSTEM_PROMPT.clone())
                        .build()?
                        .into(),
                ]
            };

        real_context.push(
            ChatCompletionRequestUserMessageArgs::default()
                .content(get_system_context(
                    &agent_workspace,
                    lang.as_ref().map(|v| v.as_str()),
                ))
                .build()?
                .into(),
        );
        // assistant假消息，确认
        let confirm_message: ChatCompletionRequestMessage =
            ChatCompletionRequestAssistantMessageArgs::default()
                .content(ASSIST_CONFIRM.clone())
                .build()?
                .into();
        real_context.push(confirm_message.clone());

        // 上一轮assistant的提问
        let mut followup = self.assist_followup.split_off(0);
        real_context.append(&mut followup);

        self.cache_context = real_context.clone();
        let mut commit_id = None;
        // 长时记忆，尝试同步，并将diff数据写入memory中，并获取
        self.long_term_memory = {
            log::info!("GitMessager synchronizing [A->B] message context for {sid}",);
            let mut fs = tokio_mutex_lock!(self.memory_file, 10000)?;
            sync_to_source_branch(&user_workspace, &agent_workspace, &mut fs)?
                .into_iter()
                .filter(|v| v.sid == sid)
                .map(|v| {
                    if let Some(id) = v.commit {
                        commit_id.replace(id);
                    }
                    match v.content {
                        Some(MemoryItemContent::Summary(t)) => Some(t),
                        Some(MemoryItemContent::UserMerge(t)) => Some(t),
                        _ => None,
                    }
                })
                .filter(|v| v.is_some())
                .map(|v| v.unwrap())
                .collect()
        };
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

        Ok((real_context, commit_id))
    }

    /// 将对话记录落盘
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        chat_history: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid drop when git memorize_task"))?;
        log::info!("GitMessager summarizing message context for {sid}-{tid}",);
        // let mut usage = None;

        // 简单的多轮对话衔接，如果最后一句话是大模型的输出，将其保存下来，用于下一轮的开始，并将其他对话总结压缩
        if let Some(v) = chat_history.last() {
            if let ChatCompletionRequestMessage::Assistant(msg) = v {
                if msg.content.is_some() {
                    self.assist_followup.clear();
                    self.assist_followup.push(v.clone());
                }
            }
        }
        // let summary = if chat_history
        //     .iter()
        //     .find(|v| matches!(v, ChatCompletionRequestMessage::Tool(_)))
        //     .is_some()
        // {
        //     // if let Some(v) = chat_history.last() {
        //     //     if let ChatCompletionRequestMessage::Assistant(msg) = v {
        //     //         if msg.content.is_some() {
        //     //             self.assist_followup.clear();
        //     //             self.assist_followup.push(v.clone());
        //     //         }
        //     //     }
        //     // }
        //     let summary_messages = [self.cache_context.split_off(0), chat_history.clone()]
        //         .into_iter()
        //         .flatten()
        //         .map(|v| v.clone())
        //         .collect::<Vec<ChatCompletionRequestMessage>>();
        //     let (summaried, usage1) = self
        //         .assistant
        //         .upgrade()
        //         .ok_or(anyhow!(
        //             "assistant weak ptr upgrade failed for memorize_task"
        //         ))?
        //         .summary_history(summary_messages)
        //         .await?;
        //     self.long_term_memory.push(summaried.clone());
        //     self.tasks.push(chat_history.clone());
        //     usage = usage1;
        //     Some(summaried)
        // } else {
        //     None
        // };
        self.memorize(tid, chat_history, summary).await?;
        Ok(())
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
    // async fn get_workspace(&self) -> Result<String> {
    //     Ok(tokio_read_lock!(self.workspace, 10000)?.clone())
    // }
    // fn get_mirror_workspace(&self) -> Arc<RwLock<String>> {
    //     self.mirror_workspace.clone()
    // }
    async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles> {
        let mut files = files.clone();
        let workspace = tokio_read_lock!(self.workspace, 10000)?.clone();
        let user_workspace = PathBuf::from_str(&workspace.get_user_workspace())?;
        let mirror_workspace = PathBuf::from_str(
            &workspace
                .get_agent_workspace()
                .ok_or(anyhow!("agent workspace empty sync_file_to_workspace"))?,
        )?;
        let relative_upload_dir = PathBuf::from_str(&*UPLOADDIR)?;
        let upload_dir = mirror_workspace.join(&relative_upload_dir);
        if !upload_dir.exists() {
            std::fs::create_dir_all(&upload_dir)?;
        }
        let mut upload_msg = vec![];
        for file in &mut files {
            let mut file_path = PathBuf::from_str(&file.path)?;
            if !file_path.exists() {
                continue;
            }
            if file_path.is_relative() {
                file_path = file_path.canonicalize()?;
            }
            // 不允许从虚拟工作区中拖拽文件
            if file_path.strip_prefix(&mirror_workspace).is_ok() {
                continue;
            }
            if let Ok(_relative_file_path) = file_path.strip_prefix(&user_workspace) {
                // file.path = relative_file_path.to_string_lossy().to_string();
                file.mirror_path.replace(file.path.clone());
            } else if file.content.is_some() {
                file.mirror_path.replace(file.path.clone());
            } else {
                let file_path_str = file_path.to_string_lossy().to_string();
                let new_file_name = common::utils::str_md5(&file_path_str)?;
                let new_file_path = upload_dir.join(&new_file_name);
                std::fs::copy(&file_path, &new_file_path)?;
                let relative_file = relative_upload_dir.join(&new_file_name);
                let relative_file_str = relative_file.to_string_lossy().to_string();
                upload_msg.push(format!("'{file_path_str}' to '{relative_file_str}'"));
                file.mirror_path
                    .replace(new_file_path.to_string_lossy().to_string());
            }
        }
        let result = if upload_msg.len() > 0 {
            let outsider_str = upload_msg.join(",");
            let message = format!("User has uploaded these files: {outsider_str}");
            let agent_repo = Repository::open(&mirror_workspace)?;
            UserFiles::new(
                files,
                commit_all_repo_changes(&agent_repo, &message)?.map(|v| v.to_string()),
                Some(message),
            )
        } else {
            UserFiles::new(files, None, None)
        };
        Ok(result)
    }
    async fn commit_all_changes(&self, message: &str) -> Option<String> {
        elogger!(commit_strict_changes(&self.workspace, message).await)
            .ok()
            .unwrap_or(None)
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

/// 文件改动类型
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FileChangeType {
    Added,
    Modified,
    Deleted,
    Renamed,
    // Copied,
    // Untracked,
    TypeChange,
    Others,
}

/// 文件改动条目
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileChange {
    pub path: String,
    pub change_type: FileChangeType,
    pub old_path: Option<String>, // For renames/copies
}
impl FileChange {
    pub fn to_text(&self) -> String {
        match self.change_type {
            FileChangeType::Added => {
                format!("'{}' added", self.path)
            }
            FileChangeType::Modified => {
                format!("'{}' modified", self.path)
            }
            FileChangeType::Deleted => {
                format!("'{}' deleted", self.path)
            }
            FileChangeType::Renamed => {
                format!(
                    "'{}' renamed from {}",
                    self.path,
                    self.old_path.as_ref().unwrap_or(&"".to_owned())
                )
            }
            _ => {
                format!("'{}' got changed", self.path)
            }
        }
    }
}

/// 同步A -> B, B -> C
fn sync_to_source_branch<P: AsRef<Path>>(
    source_path: &P,
    local_path: &P,
    fs: &mut std::fs::File,
) -> Result<Vec<MemoryItem>> {
    let repo = Repository::open(local_path)?;
    let local_head = repo.head()?;
    let local_commit = local_head.peel_to_commit()?;
    let local_commit_id = local_commit.id();

    // ---- ensure clean worktree (optional but recommended) ----
    let statuses = repo.statuses(None)?;
    if !statuses.is_empty() {
        repo.reset(local_commit.as_object(), ResetType::Hard, None)?;
    }
    // ---- open source repo ----
    let source_repo = Repository::open(source_path)?;
    if is_worktree_locked(&source_repo) {
        return Err(anyhow!("User workspace is locked, agent refuse to work"));
    }

    // ---- detect source HEAD branch ----
    let source_head = source_repo.head()?;
    let source_branch = source_head
        .shorthand()
        .ok_or_else(|| Error::from_str("Source HEAD is detached"))?
        .to_string();
    // log::debug!(target:"debug","Source branch: {source_branch}");

    // ---- fetch source into local repo ----
    let mut remote = repo.remote_anonymous(source_path.as_ref().to_str().unwrap_or(""))?;
    let refspec = "refs/heads/*:refs/remotes/source/*";
    remote.fetch(&[refspec], None, None)?;
    let source_ref = format!("refs/remotes/source/{}", source_branch);
    let source_oid = repo.refname_to_id(&source_ref)?;
    let source_commit = repo.find_commit(source_oid)?;
    let source_changes = get_all_file_changes(&source_repo)?;

    // ---- ensure local branch exists ----
    let local_branch_ref = format!("refs/heads/{source_branch}",);
    if repo.find_reference(&local_branch_ref).is_err() {
        repo.branch(&source_branch, &source_commit, false)?;
        log::debug!("Created local branch {}", source_branch);
    }

    // ---- checkout source branch locally ----
    repo.set_head(&local_branch_ref)?;
    repo.checkout_head(None)?;

    // ---- HARD RESET to source commit ----
    // repo.reset(source_commit.as_object(), ResetType::Hard, None)?;
    if elogger!(smart_merge(&repo, source_path, &source_commit)).is_err() {
        let _ = elogger!(cleanup_merge_state(&repo));
    }
    apply_user_changes(&repo, source_path, source_changes)?;

    // log::debug!(target:"debug","Local repo synced to source branch {source_branch}");
    // ---- check dag branch ----
    let _ = elogger!(sync_back_to_source(&source_repo, &repo));

    memorize_diffs(local_commit_id, &repo, fs)
        .map_err(|e| anyhow!("memorize_diffs err {}", e.to_string()))
}

/// 将agent工作区反向映射到用户工作区中，也就是B->C的过程
fn sync_back_to_source(user_repo: &Repository, agent_repo: &Repository) -> Result<()> {
    let agent_head = agent_repo.head()?;
    let agent_branch = agent_head
        .shorthand()
        .ok_or_else(|| Error::from_str("Source HEAD is detached"))?
        .to_string();
    let user_path = user_repo.workdir().ok_or(anyhow!("workdir not exist"))?;
    let user_url = if user_path.is_relative() {
        user_path.canonicalize()?.to_str().unwrap_or("").to_owned()
    } else {
        user_path.to_str().unwrap_or("").to_owned()
    };
    let user_branch_name = format!("{}", common::utils::str_md5(&user_url)?);
    // let user_branch_name = sid.to_string();
    let path = agent_repo.workdir().ok_or(anyhow!("workdir not exist"))?;
    let agent_url = if path.is_relative() {
        path.canonicalize()?.to_str().unwrap_or("").to_owned()
    } else {
        path.to_str().unwrap_or("").to_owned()
    };
    let mut user_remote = match user_repo.find_remote(&*AGENTNAME) {
        Ok(remote) => {
            let mut remote_align = true;
            if let Some(remote_url) = remote.url() {
                if !remote_url.eq(&agent_url) {
                    remote_align = false;
                }
            }
            if !remote_align {
                user_repo.remote_delete(&*AGENTNAME)?;
                user_repo.remote(&*AGENTNAME, &agent_url)?
            } else {
                remote
            }
        }
        Err(_) => user_repo.remote(&*AGENTNAME, &agent_url)?,
    };
    user_remote.fetch(
        &[format!("refs/heads/*:refs/remotes/{}/*", &*AGENTNAME)],
        None,
        None,
    )?;
    let agent_ref = format!("refs/remotes/{}/{agent_branch}", &*AGENTNAME);
    let agent_oid = user_repo.refname_to_id(&agent_ref)?;
    match user_repo.find_branch(&user_branch_name, git2::BranchType::Local) {
        Ok(branch) => {
            branch
                .into_reference()
                .set_target(agent_oid, "Update agent review branch")?;
        }
        Err(_) => {
            let agent_commit = user_repo.find_commit(agent_oid)?;
            user_repo.branch(&user_branch_name, &agent_commit, false)?;
            log::debug!("Created dag branch {user_branch_name}");
        }
    }
    Ok(())
}

/// 智能合并，用于将用户工作区A合并到agent工作区B
fn smart_merge<P: AsRef<Path>>(
    repo: &Repository,
    source_path: &P,
    source_commit: &Commit,
) -> Result<Oid> {
    let local_path = repo.workdir().ok_or(anyhow!("workdir not exist"))?;
    let source_path_ref = source_path.as_ref();

    let _ = elogger!(cleanup_merge_state(repo));

    // ---- prepare annotated commit ----
    let annotated = repo.find_annotated_commit(source_commit.id())?;
    let (analysis, _) = repo.merge_analysis(&[&annotated])?;
    if analysis.is_up_to_date() {
        // log::debug!(target:"debug","is_up_to_date");
        // repo.reset(source_commit.as_object(), ResetType::Hard, None)?;
        // ---- force-apply source snapshot without touching history ----
        let tree = source_commit.tree()?;
        let mut checkout_opts = CheckoutBuilder::new();
        checkout_opts.force().remove_untracked(true);
        repo.checkout_tree(tree.as_object(), Some(&mut checkout_opts))?;
        repo.set_head(repo.head()?.name().unwrap())?;
        let agent_changes = get_all_file_changes(&repo)?;
        if agent_changes.len() > 0 {
            let changes = agent_changes
                .iter()
                .map(|v| v.to_text())
                .collect::<Vec<String>>()
                .join(", ");
            let message = format!("Reverting to user changes {changes:?}");
            // log::debug!(target:"debug","{message}");
            commit_all_repo_changes(repo, &message)?;
        }
    } else if analysis.is_fast_forward() {
        log::debug!(target:"debug","is_fast_forward");
        // ---- fast-forward ----
        let refname = repo.head()?.name().unwrap().to_string();
        let mut reference = repo.find_reference(&refname)?;
        reference.set_target(source_commit.id(), "Fast-forward agent sync")?;
        repo.set_head(&refname)?;
        repo.checkout_head(Some(
            CheckoutBuilder::new()
                .force()
                .remove_untracked(true)
                .use_theirs(true),
        ))?;
    } else if analysis.is_normal() {
        // log::debug!(target:"debug","is_normal");
        // ---- attempt normal merge ----
        let mut merge_opts = MergeOptions::new();
        merge_opts
            .file_favor(git2::FileFavor::Theirs)
            .find_renames(true);
        let mut checkout_opts = CheckoutBuilder::new();
        checkout_opts
            .allow_conflicts(true)
            .conflict_style_diff3(true);
        repo.merge(
            &[&annotated],
            Some(&mut merge_opts),
            Some(&mut checkout_opts),
        )?;
        let mut index = repo.index()?;
        let merge_pathes = index
            .iter()
            .map(|v| String::from_utf8(v.path))
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .collect::<Vec<String>>();
        let merge_path = if merge_pathes.len() > 10 {
            let preview = merge_pathes
                .iter()
                .take(10)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            format!("{}...etc, a total of {} files", preview, merge_pathes.len())
        } else {
            merge_pathes.join(", ")
        };
        if index.has_conflicts() {
            let mut add_pathes = vec![];
            let mut remove_pathes = vec![];
            for conflict in index
                .conflicts()?
                .into_iter()
                .filter(|v| v.is_ok())
                .map(|v| v.unwrap())
            {
                let IndexConflict { our, their, .. } = conflict;
                if let Some(their1) = their {
                    let our_file = if let Some(our1) = our {
                        local_path.join(String::from_utf8(our1.path)?)
                    } else {
                        local_path.join(String::from_utf8(their1.path.clone())?)
                    };
                    let their_path = String::from_utf8(their1.path)?;
                    let their_file = source_path_ref.join(&their_path);
                    let _ = elogger!(std::fs::copy(their_file, our_file));
                    add_pathes.push(their_path);
                } else {
                    if let Some(our1) = our {
                        let our_path = String::from_utf8(our1.path)?;
                        let our_file = source_path_ref.join(&our_path);
                        if our_file.is_dir() {
                            let _ = elogger!(std::fs::remove_dir_all(&our_file));
                        } else {
                            let _ = elogger!(std::fs::remove_file(&our_file))?;
                        }
                        remove_pathes.push(our_path);
                    }
                }
            }
            for path in add_pathes {
                index.add_path(Path::new(&path))?;
            }
            for path in remove_pathes {
                index.remove_path(Path::new(&path))?;
            }
            index.write()?;
            log::warn!("Merge conflict detected, applying user changes manually");
        }
        let mut final_checkout = CheckoutBuilder::new();
        final_checkout.force();
        repo.checkout_index(Some(&mut index), Some(&mut final_checkout))?;
        commit_merging_changes(&repo, &format!("Merging user changes: {merge_path}"))?;
        let _ = elogger!(cleanup_merge_state(repo));
    }
    let head = repo.head()?;
    let commit = head.peel_to_commit()?;
    Ok(commit.id())
}

/// 清除MERGE状态
fn cleanup_merge_state(repo: &Repository) -> Result<()> {
    if repo.find_reference("MERGE_HEAD").is_ok() {
        let _ = repo.cleanup_state();
    }
    let msg_path = repo.path().join("MERGE_MSG");
    if msg_path.exists() {
        let _ = std::fs::remove_file(msg_path);
    }
    Ok(())
}

/// 将用户未stage的文件添加进来并commit，并返回可为空的commit_oid，空则表示无修改
fn apply_user_changes<P: AsRef<Path>>(
    repo: &Repository,
    source_path: &P,
    source_changes: Vec<FileChange>,
) -> Result<Option<Oid>> {
    // log::debug!(target:"debug","applying user changes {source_changes:?}");
    let source_path_ref = source_path.as_ref();
    let local_path_ref = repo.workdir().ok_or(anyhow!("workdir not exist"))?;
    // log::debug!("local {local_path_ref:?} source {source_path_ref:?}");
    let has_untracking = source_changes.len() > 0;
    // ---- Copy unstaged changes to local ----
    for change in &source_changes {
        // log::debug!("change {change:?}");
        match change.change_type {
            FileChangeType::Added => {
                let src_file = source_path_ref.join(&change.path);
                let dst_file = local_path_ref.join(&change.path);
                let dst_parent = dst_file.parent();
                // log::debug!(target:"debug","copying {src_file:?} to {dst_file:?} src_file.exists() {}", src_file.exists());
                if src_file.exists() {
                    if dst_file.exists() {
                        // log::debug!("removing {dst_file:?}");
                        if dst_file.is_dir() {
                            std::fs::remove_dir_all(&dst_file)?;
                        } else {
                            std::fs::remove_file(&dst_file)?;
                        }
                    }
                    if src_file.is_dir() {
                        // log::debug!("creating dir {dst_file:?}");
                        std::fs::create_dir_all(&dst_file)?;
                    } else {
                        if let Some(dst_parent1) = dst_parent {
                            if !dst_parent1.exists() {
                                std::fs::create_dir_all(&dst_parent1)?;
                            }
                        }
                        // log::debug!("adding {src_file:?} to {dst_file:?}");
                        std::fs::copy(&src_file, &dst_file)?;
                    }
                }
            }
            FileChangeType::TypeChange | FileChangeType::Modified => {
                let src_file = source_path_ref.join(&change.path);
                let dst_file = local_path_ref.join(&change.path);
                // log::debug!(target:"debug","copying {src_file:?} to {dst_file:?} src_file.exists() {}", src_file.exists());
                if src_file.exists() {
                    // log::debug!("modifying {src_file:?} to {dst_file:?}");
                    if src_file.is_dir() {
                        if dst_file.is_file() {
                            // log::debug!("removing file {dst_file:?}");
                            std::fs::remove_file(&dst_file)?;
                        } else if !dst_file.exists() {
                            // log::debug!("creting dir {dst_file:?}");
                            std::fs::create_dir_all(&dst_file)?;
                        }
                    } else {
                        if dst_file.is_dir() {
                            // log::debug!("deleting dir {dst_file:?}");
                            std::fs::remove_dir_all(&dst_file)?;
                        }
                        // log::debug!("copying {src_file:?} {dst_file:?}");
                        std::fs::copy(&src_file, &dst_file)?;
                    }
                }
            }
            FileChangeType::Deleted => {
                let src_file = source_path_ref.join(&change.path);
                let dst_file = local_path_ref.join(&change.path);
                // log::debug!(target:"debug","removing {dst_file:?} !src_file.exists() && dst_file.exists() {} {}", !src_file.exists(), dst_file.exists());
                if !src_file.exists() && dst_file.exists() {
                    // log::debug!("removing {dst_file:?}");
                    if dst_file.is_dir() {
                        std::fs::remove_dir_all(&dst_file)?;
                    } else {
                        std::fs::remove_file(&dst_file)?;
                        // git不跟踪空目录，如果是一个删除文件导致文件夹为空，导致垃圾空文件夹产生，故清理
                        if let Some(dst_parent) = dst_file.parent() {
                            if dst_parent.exists()
                                && let Ok(entries) = std::fs::read_dir(dst_parent)
                            {
                                if entries.count() == 0 {
                                    let _ = std::fs::remove_dir(dst_parent);
                                }
                            }
                        }
                    }
                }
            }
            FileChangeType::Renamed => {
                let src_file = source_path_ref.join(&change.path);
                let old_src_file = change.old_path.as_ref().map(|v| source_path_ref.join(v));
                let dst_file = local_path_ref.join(&change.path);
                let old_dst_file = change.old_path.as_ref().map(|v| local_path_ref.join(v));
                if src_file.exists()
                    && !old_src_file.as_ref().map(|v| v.exists()).unwrap_or(false)
                    && !dst_file.exists()
                    && let Some(file) = old_dst_file
                {
                    // log::debug!(target:"debug","renaming {dst_file:?} src_file.exists()
                    // && !old_src_file.map(|v| v.exists()).unwrap_or(false)
                    // && !dst_file.exists() file.exists() {} {} {} {}",src_file.exists()
                    // , !old_src_file.map(|v| v.exists()).unwrap_or(false)
                    // , !dst_file.exists(), file.exists());
                    if file.exists() {
                        // log::debug!("renaming {file:?} to {dst_file:?}");
                        std::fs::rename(&file, &dst_file)?;
                    }
                }
            }
            _ => {}
        }
    }
    // log::debug!("applying done, commiting");
    let result = if has_untracking {
        let changes = source_changes
            .iter()
            .map(|v| v.to_text())
            .collect::<Vec<String>>()
            .join(", ");
        // log::debug!(target:"debug","applied user changes {changes:?}");
        commit_all_repo_changes(&repo, &format!("Applying user changes: {changes}"))?
    } else {
        None
    };
    // log::debug!("committing done");
    Ok(result)
}

/// 将所有改动都提交，返回可为空的commit_id，请戒慎使用
pub async fn commit_strict_changes(
    workspace: &Arc<RwLock<UserCodingInfo>>,
    message: &str,
) -> Result<Option<String>> {
    let workspace = tokio_read_lock!(workspace, 10000)?.clone();
    let user_workspace = PathBuf::from_str(&workspace.get_user_workspace())?;
    let mirror_workspace = PathBuf::from_str(
        &workspace
            .get_agent_workspace()
            .ok_or(anyhow!("agent empty commit_strict_changes"))?,
    )?;
    let agent_repo = Repository::open(mirror_workspace)?;
    match commit_all_repo_changes(&agent_repo, message) {
        Ok(v) => {
            let user_repo = Repository::open(user_workspace)?;
            sync_back_to_source(&user_repo, &agent_repo)?;
            Ok(v.map(|s| s.to_string()))
        }
        Err(e) => Err(anyhow::Error::from(e)),
    }
}
/// 将所有改动都提交，repo版，返回可为空的commit_oid，请戒慎使用
pub fn commit_all_repo_changes(
    repo: &Repository,
    message: &str,
) -> Result<Option<Oid>, git2::Error> {
    // Stage all changes
    let mut index = repo.index()?;
    index.add_all(["*"].iter(), IndexAddOption::DEFAULT, None)?;
    index.write()?;

    // Get the tree from the index
    let oid = index.write_tree()?;
    let tree = repo.find_tree(oid)?;
    let signature = get_repo_signature(&repo)?;
    // Get HEAD as the parent commit
    let parent_commits = match repo.head() {
        Ok(head) => {
            // 尝试将HEAD解析为提交
            match head.peel_to_commit() {
                Ok(commit) => vec![commit],
                Err(_) => {
                    // HEAD存在但无法解析为提交（可能是 unborn 分支）
                    log::debug!("HEAD exists but cannot peel to commit, assuming empty repo");
                    Vec::new()
                }
            }
        }
        Err(e) if e.code() == git2::ErrorCode::UnbornBranch => {
            // 空仓库，没有HEAD
            log::debug!("Empty repository (unborn branch)");
            Vec::new()
        }
        Err(e) => return Err(e), // 其他错误
    };
    // let head = repo.head()?;
    // let parent_commit = head.peel_to_commit()?;
    // Commit
    let oid = repo
        .commit(
            Some("HEAD"), // point HEAD to our new commit
            &signature,
            &signature,
            message,
            &tree,
            parent_commits
                .iter()
                .map(|v| v)
                .collect::<Vec<&Commit>>()
                .as_slice(),
        )
        .ok();

    Ok(oid)
}

/// 将merging状态的工作区提交，返回可为空的commit_oid，请戒慎使用
pub fn commit_merging_changes(
    repo: &Repository,
    message: &str,
) -> Result<Option<Oid>, git2::Error> {
    let mut index = repo.index()?;
    index.write()?;

    let tree_oid = index.write_tree()?;
    let tree = repo.find_tree(tree_oid)?;
    let sig = get_repo_signature(repo)?;

    // -------- parent commits --------
    let mut parents = Vec::new();

    // Parent 1: HEAD (if exists)
    if let Ok(head) = repo.head() {
        if let Ok(commit) = head.peel_to_commit() {
            parents.push(commit);
        }
    }

    // Parent 2: MERGE_HEAD (if this is a merge)
    if let Ok(merge_head) = repo.find_reference("MERGE_HEAD") {
        if let Some(oid) = merge_head.target() {
            let merge_commit = repo.find_commit(oid)?;
            parents.push(merge_commit);
        }
    }

    let parent_refs: Vec<&Commit> = parents.iter().collect();

    // -------- commit --------
    let oid = repo
        .commit(Some("HEAD"), &sig, &sig, message, &tree, &parent_refs)
        .ok();
    Ok(oid)
}

/// 获取该repo下所有的改动，等同于git status
pub fn get_all_file_changes(repo: &Repository) -> Result<Vec<FileChange>> {
    let mut changes = Vec::new();

    // Get status of all files
    let mut status_opts = StatusOptions::new();
    status_opts.include_untracked(true);
    status_opts.recurse_untracked_dirs(true);
    status_opts.renames_from_rewrites(true);
    status_opts.renames_head_to_index(true);
    // git2 rename 找不到新文件地址
    // status_opts.renames_index_to_workdir(true);

    let statuses = repo.statuses(Some(&mut status_opts))?;

    for entry in statuses.iter() {
        let status = entry.status();
        let path = entry.path().ok_or_else(|| anyhow!("Failed to get path"))?;
        // println!("path {path:?} status {status:?}");
        // Handle different status types
        if status.contains(git2::Status::INDEX_NEW) || status.contains(git2::Status::WT_NEW) {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Added,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_MODIFIED)
            || status.contains(git2::Status::WT_MODIFIED)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Modified,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_DELETED)
            || status.contains(git2::Status::WT_DELETED)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Deleted,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_RENAMED)
            || status.contains(git2::Status::WT_RENAMED)
        {
            // Get old path if available
            let old_path = entry
                .head_to_index()
                .and_then(|diff| diff.old_file().path())
                .map(|p| p.to_string_lossy().to_string());
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Renamed,
                old_path,
            });
        } else if status.contains(git2::Status::INDEX_TYPECHANGE)
            || status.contains(git2::Status::WT_TYPECHANGE)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::TypeChange,
                old_path: None,
            });
        } else if status.contains(git2::Status::IGNORED) {
            // Skip ignored files
            continue;
        } else {
            // For any other status, treat as modified
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Modified,
                old_path: None,
            });
        }
    }

    Ok(changes)
}

/// 获取该repo下所有签名
fn get_repo_signature(repo: &Repository) -> Result<git2::Signature<'_>, git2::Error> {
    // Try to get signature from repo config first
    if let Ok(config) = repo.config() {
        if let Ok(sig) = Signature::now(
            config
                .get_string("user.name")
                .unwrap_or("Unknown".to_owned())
                .as_str(),
            config
                .get_string("user.email")
                .unwrap_or("unknown@example.com".to_owned())
                .as_str(),
        ) {
            return Ok(sig);
        }
    }

    // Fallback to global config
    if let Ok(config) = git2::Config::open_default() {
        if let Ok(sig) = Signature::now(
            config
                .get_string("user.name")
                .unwrap_or("Unknown".to_owned())
                .as_str(),
            config
                .get_string("user.email")
                .unwrap_or("unknown@example.com".to_owned())
                .as_str(),
        ) {
            return Ok(sig);
        }
    }
    // Final fallback
    Signature::now("Unknown", "unknown@example.com")
}

/// 添加git ignore，可用于某些工程初始化下使用
fn check_add_gitignore<P: AsRef<Path>>(workspace: &P, skips: &Vec<String>) -> Result<()> {
    let git_skips = skips
        .iter()
        .filter(|v| *v != ".git")
        .map(|v| v.to_owned())
        .collect::<Vec<String>>();
    // git_skips.push(UPLOADDIR.to_owned());
    let path_ref = workspace.as_ref();
    let gitignore = path_ref.join(".gitignore");
    if !gitignore.exists() {
        let mut f = LineWriter::new(std::fs::File::create(&gitignore)?);
        for skip in git_skips {
            f.write(skip.as_bytes())?;
            f.write(b"\n")?;
        }
        f.flush()?;
    } else {
        // windows 不允许read的同时可以append
        let mut fs = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            // .append(true)
            .open(&gitignore)?;
        let _ = fs.seek(SeekFrom::Start(0))?;
        let mut data = vec![];
        let _ = fs.read_to_end(&mut data);
        let mut result = data
            .split(|v| *v == 0x0A)
            .map(|v| String::from_utf8_lossy(v).to_string())
            .collect::<Vec<String>>();
        result.retain_mut(|v| v.trim() != "");
        result.extend_from_slice(&git_skips);
        result.sort();
        result.dedup();
        let _ = fs.set_len(0)?;
        let _ = fs.seek(SeekFrom::Start(0))?;
        let mut f = LineWriter::new(fs);
        for skip in result {
            f.write(skip.as_bytes())?;
            f.write(b"\n")?;
        }
        f.flush()?;
    }
    Ok(())
}

// /// 添加git ignore，可用于某些工程初始化下使用，如果skips中的任何字符串因为任何原因出错，则忽略该条目
// fn check_add_gitignore(repo: &Repository, skips: &Vec<String>) -> Result<()> {
//     log::debug!(target:"debug", "adding skips {skips:?}");
//     for ignores in skips
//         .into_iter()
//         .filter(|v| !repo.is_path_ignored(*v).unwrap_or(true))
//     {
//         log::debug!(target:"debug", "adding ignores {ignores}");
//         repo.add_ignore_rule(ignores)?;
//     }
//     Ok(())
// }
/// 将agent工作区的两个commit比较，并将比较结果记录到memory中，并返回最新的memory
/// 返回所有记忆
fn memorize_diffs(
    prev_commit: Oid,
    agent_repo: &Repository,
    fs: &mut std::fs::File,
) -> Result<Vec<MemoryItem>> {
    let agent_head = agent_repo.head()?;
    let agent_commit = agent_head.peel_to_commit()?;
    let previous_commit = agent_repo.find_commit(prev_commit)?;
    let diffs = agent_repo.diff_tree_to_tree(
        Some(&previous_commit.tree()?),
        Some(&agent_commit.tree()?),
        None,
    )?;
    let mut changes = vec![];
    diffs.foreach(
        &mut |delta, _| {
            let old_file = delta
                .old_file()
                .path()
                .map(|p| p.to_string_lossy().to_string());
            let new_file = delta
                .new_file()
                .path()
                .map(|p| p.to_string_lossy().to_string());
            match delta.status() {
                Delta::Added => {
                    if let Some(new_file1) = new_file {
                        changes.push(FileChange {
                            path: new_file1,
                            old_path: old_file,
                            change_type: FileChangeType::Added,
                        })
                    }
                }
                Delta::Deleted => {
                    if let Some(old_file1) = old_file {
                        changes.push(FileChange {
                            path: old_file1.clone(),
                            old_path: Some(old_file1),
                            change_type: FileChangeType::Deleted,
                        })
                    }
                }
                Delta::Modified => {
                    if let Some(new_file1) = new_file {
                        changes.push(FileChange {
                            path: new_file1,
                            old_path: old_file,
                            change_type: FileChangeType::Modified,
                        })
                    }
                }
                Delta::Renamed => {
                    if let Some(new_file1) = new_file {
                        changes.push(FileChange {
                            path: new_file1,
                            old_path: old_file,
                            change_type: FileChangeType::Renamed,
                        })
                    }
                }
                Delta::Typechange => {
                    if let Some(new_file1) = new_file {
                        changes.push(FileChange {
                            path: new_file1,
                            old_path: old_file,
                            change_type: FileChangeType::TypeChange,
                        })
                    }
                }
                _ => {
                    if let Some(new_file1) = new_file {
                        changes.push(FileChange {
                            path: new_file1,
                            old_path: old_file,
                            change_type: FileChangeType::Others,
                        })
                    }
                }
            }
            true
        },
        None,
        None,
        None,
    )?;
    let _ = fs.seek(SeekFrom::Start(0))?;
    let mut data = vec![];
    let _ = fs.read_to_end(&mut data);
    let mut result: Vec<MemoryItem> = data
        .split(|v| *v == 0x0A)
        .map(|v| String::from_utf8_lossy(v))
        .map(|v| serde_json::from_str::<MemoryItem>(&v))
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .collect();
    if let Some(mem) = result.last().clone() {
        let changes_nb = changes.len();
        if changes_nb > 0 {
            let show_nb = std::cmp::min(10, changes_nb);
            let preview = changes
                .iter()
                .take(show_nb)
                .map(|v| v.to_text())
                .collect::<Vec<String>>()
                .join(", ");
            let change_text = if changes_nb > 10 {
                format!("{preview}...etc, a total of {changes_nb} files",)
            } else {
                preview
            };
            let user_merge_content = format!("Merging user changes: {change_text}");
            let user_merge = MemoryItem::new(
                mem.sid,
                mem.tid,
                None,
                Some(agent_commit.id().to_string()),
                Some(MemoryItemContent::UserMerge(user_merge_content.clone())),
            );
            if let Ok(s) = serde_json::to_string(&user_merge) {
                let _ = fs.seek(SeekFrom::End(0))?;
                let _ = fs.write_all(format!("{s}\n").as_bytes())?;
                fs.flush()?;
                result.push(user_merge);
            }
        }
    }
    Ok(result)
}

/// 检查是否处于需要保护的状态
pub fn is_worktree_locked(repo: &Repository) -> bool {
    let state = repo.state();
    match state {
        // 干净工作区，不锁定
        RepositoryState::Clean => false,
        // 合并状态，锁定
        RepositoryState::Merge => true,
        // 撤销状态，锁定
        RepositoryState::Revert => true,
        // 批量撤销状态，锁定
        RepositoryState::RevertSequence => true,
        // cherrypick状态，锁定
        RepositoryState::CherryPick => true,
        // 批量cherrypick状态，锁定
        RepositoryState::CherryPickSequence => true,
        // 二分查状态，锁定
        RepositoryState::Bisect => true,
        // rebase状态，锁定
        RepositoryState::Rebase => true,
        // rebase merge状态，锁定
        RepositoryState::RebaseMerge => true,
        // 修改用户信息状态，锁定
        RepositoryState::ApplyMailbox => true,
        // 修改用户信息并rebase状态，锁定
        RepositoryState::ApplyMailboxOrRebase => true,
        _ => true, // 未知状态也视为锁定
    }
}

/// 找到的历史中最后一个llm回答，条件是该回答为最后一条记录，或者该回答之后是summary，并且summary为最后一条记录
fn get_last_followup(sid: Uuid, memories: &Vec<MemoryItem>) -> Option<String> {
    let mem_len = memories.len();
    memories
        .iter()
        .filter(|v| v.sid == sid)
        .enumerate()
        .map(|(i, v)| {
            let next = (i + 1) % mem_len;
            match &v.content {
                Some(MemoryItemContent::AssistOutput(t)) => {
                    if next == 0
                        || (matches!(memories[next].content, Some(MemoryItemContent::Summary(_)))
                            && (next + 1 == mem_len))
                    {
                        Some(t.to_owned())
                    } else {
                        None
                    }
                }
                _ => None,
            }
        })
        .filter(|v| v.is_some())
        .map(|v| v.unwrap())
        .last()
}
// fn walk_tree(
//     repo: &Repository,
//     tree: &git2::Tree,
//     prefix: &str,
//     out: &mut Vec<String>,
// ) -> Result<(), Error> {
//     let path = repo.path();
//     for entry in tree.iter() {
//         let name = entry.name().unwrap_or("");
//         let path = if prefix.is_empty() {
//             name.to_string()
//         } else {
//             format!("{}/{}", prefix, name)
//         };

//         match entry.kind() {
//             Some(git2::ObjectType::Blob) => {
//                 out.push(path);
//             }
//             Some(git2::ObjectType::Tree) => {
//                 let subtree = repo.find_tree(entry.id())?;
//                 walk_tree(repo, &subtree, &path, out)?;
//             }
//             _ => {}
//         }
//     }
//     Ok(())
// }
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
