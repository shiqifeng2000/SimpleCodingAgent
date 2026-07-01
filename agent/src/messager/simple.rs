//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    llm::manager::WorkLLMManager,
    prompt::{ASSIST_CONFIRM, SYSTEM_PROMPT, get_system_context},
    utils::{UserCodingInfo, UserFilePart, UserFiles},
    work::{MemoryItem, MemoryItemContent, MessageOwner, PredefinePrompt},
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
    },
};
use async_trait::async_trait;
use common::{
    tokio_mutex_lock, tokio_read_lock,
    utils::{MEMSTORE, ROAMING},
};
use std::io::Seek;
use std::{io::SeekFrom, str::FromStr};
use std::{
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

/// 简单消息管理器，和git消息管理器不同的是，它没有版本管理，并且不负责记录完整的对话历史，只保留当前会话的对话历史
#[derive(Clone)]
pub struct SimpleMessageManager {
    sid: Weak<Uuid>,
    workspace: Arc<RwLock<UserCodingInfo>>,
    // lang: Arc<RwLock<Option<String>>>,
    // 为了减少句柄使用而设计的原子锁型文件读写
    memory_file: Arc<Mutex<std::fs::File>>,
    // live_history: Vec<MemoryItem>,
    // 长期agent记忆，包括所有task的总结和每次merge的diff
    long_term_memory: Vec<String>,

    // 上一轮对话后助手的总结或提示，用于下一轮对话中和自然语言衔接
    assist_followup: Option<ChatCompletionRequestMessage>,
    // 系统提示词和用户环境的缓存，每轮都需更新，临时缓存用于其他非业务请求
    cache_context: Vec<ChatCompletionRequestMessage>,
    assistant: Weak<WorkLLMManager>,

    // role+prompt
    predefined_prompts: Vec<PredefinePrompt>,
}

impl SimpleMessageManager {
    pub async fn new(
        sid: &Option<Uuid>,
        workspace: &Arc<RwLock<UserCodingInfo>>,
        // lang: &Arc<RwLock<Option<String>>>,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<(Self, Arc<Uuid>)> {
        // .as_ref()
        //     .map(|v| v.clone())
        //     .unwrap_or("jiabro.md".to_owned());

        let workspace_path_str = tokio_read_lock!(workspace, 10000)?.get_user_workspace();
        let workspace_hash = common::utils::str_md5(&workspace_path_str)?;
        let roaming_path = PathBuf::from_str(&*ROAMING)?;
        if !roaming_path.exists() {
            std::fs::create_dir_all(&roaming_path)?;
        }
        let memstore_path = roaming_path.join(&*MEMSTORE);
        if !memstore_path.exists() {
            std::fs::create_dir_all(&memstore_path)?;
        }
        let memory_file_path = memstore_path.join(&workspace_hash);
        let mut memory_fs = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .open(&memory_file_path)?;
        let _ = memory_fs.seek(SeekFrom::Start(0))?;
        let mut data = vec![];
        let _ = memory_fs.read_to_end(&mut data);
        let all_memories: Vec<MemoryItem> = data
            .split(|v| *v == 0x0A)
            .map(|v| String::from_utf8_lossy(v))
            .map(|v| serde_json::from_str::<MemoryItem>(&v))
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .collect();

        let sid = Arc::new(sid.as_ref().map(|v| *v).unwrap_or(Uuid::new_v4()));
        let long_term_memory = all_memories
            .into_iter()
            .filter(|v| v.sid == *sid)
            .map(|v| match v.content {
                Some(MemoryItemContent::Summary(t)) => Some(t),
                _ => None,
            })
            .filter(|v| v.is_some())
            .map(|v| v.unwrap())
            .collect();
        // let data_str = String::from_utf8_lossy(&data).to_string();
        // memory.extend_from_slice(
        //     &data_str
        //         .split(MEMORY_SEP)
        //         .map(|v| v.to_owned())
        //         .collect::<Vec<String>>(),
        // );
        Ok((
            Self {
                sid: Arc::downgrade(&sid),
                workspace: workspace.clone(),
                // lang: lang.clone(),
                long_term_memory,
                memory_file: Arc::new(Mutex::new(memory_fs)),
                // live_history: vec![],
                cache_context: vec![],
                assistant: Arc::downgrade(assistant), // mcp: mcp.map(|v| v.clone()),
                assist_followup: None,
                predefined_prompts: vec![],
            },
            sid,
        ))
    }
    async fn memorize(
        &mut self,
        tid: Uuid,
        items: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        log::info!("SimpleMessageManager memorizing {tid}");
        let mut memory_file = tokio_mutex_lock!(self.memory_file, 10000)?;
        let _ = memory_file.seek(SeekFrom::End(0));
        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid dropped memorizing"))?;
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
            // cache_memories.append(&mut memories);
            // self.live_history.append(&mut memories);
            for memory in memories {
                if let Ok(s) = serde_json::to_string(&memory) {
                    memory_file.write(format!("{s}\n").as_bytes())?;
                }
            }
        }
        if let Some(s) = summary {
            let summary_memory =
                MemoryItem::new(sid, tid, None, None, Some(MemoryItemContent::Summary(s)));
            // cache_memories.push(summary_memory);
            // self.live_history.push(summary_memory);
            if let Ok(s) = serde_json::to_string(&summary_memory) {
                memory_file.write(format!("{s}\n").as_bytes())?;
            }
        }
        memory_file.flush()?;
        Ok(())
    }
}

#[async_trait]
impl MessageOwner for SimpleMessageManager {
    async fn reset(&mut self) -> Result<()> {
        // self.memory.clear();
        // self.live_history.clear();
        self.long_term_memory.clear();
        self.assist_followup.take();
        self.cache_context.clear();
        self.predefined_prompts.clear();
        Ok(())
    }
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        self.predefined_prompts.clear();
        self.predefined_prompts.extend_from_slice(prompts);
    }
    fn get_prompts(&self) -> Vec<PredefinePrompt> {
        self.predefined_prompts.clone()
    }
    async fn generate_context_message(&mut self) -> Result<(Vec<ChatCompletionRequestMessage>, Option<String>)> {
        let sid = *self
            .sid
            .upgrade()
            .ok_or(anyhow!("sid drop when git generate_context_message"))?;
        let (user_workspace, lang) = {
            let workspace = tokio_read_lock!(self.workspace, 10000)?;
            (workspace.get_user_workspace(), workspace.get_lang())
        };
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
                    &user_workspace,
                    lang.as_ref().map(|v| v.as_str()),
                ))
                .build()?
                .into(),
        );
        let confirm_message: ChatCompletionRequestMessage =
            ChatCompletionRequestAssistantMessageArgs::default()
                .content(ASSIST_CONFIRM.clone())
                .build()?
                .into();
        real_context.push(confirm_message.clone());

        if let Some(followup) = self.assist_followup.take() {
            real_context.push(followup);
        }
        self.cache_context = real_context.clone();

        // 长时记忆，尝试同步，并将diff数据写入memory中，并获取
        self.long_term_memory = {
            self.get_history(Some(sid), None)
                .await
                .unwrap_or(vec![])
                .into_iter()
                .map(|v| match v.content {
                    Some(MemoryItemContent::Summary(t)) => Some(t),
                    _ => None,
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

        // if self.memory.len() > 0 {
        //     let memory_items = self
        //         .memory
        //         .iter()
        //         .enumerate()
        //         .map(|(i, v)| format!("\n**Work Round No.{i}:**\n{v}\n"))
        //         .collect::<Vec<String>>()
        //         .join("");
        //     let title = format!("**What we have done this far:** \n {memory_items}");
        //     real_context.push(
        //         ChatCompletionRequestUserMessageArgs::default()
        //             .content(format!("\n<memory>\n{title}\n</memory>\n",))
        //             .build()?
        //             .into(),
        //     );
        // }

        Ok((real_context, None))
    }

    // 只有在memorize方法中才能清空cache_context
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        chat_history: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        // let mut usage = None;
        // 简单的多轮对话衔接，如果最后一句话是大模型的输出，将其保存下来，用于下一轮的开始，并将其他对话总结压缩
        if let Some(v) = chat_history.last() {
            if let ChatCompletionRequestMessage::Assistant(msg) = v {
                if msg.content.is_some() {
                    self.assist_followup.replace(v.clone());
                }
            }
        }
        // let summary = if chat_history
        //     .iter()
        //     .find(|v: &&ChatCompletionRequestMessage| {
        //         matches!(v, ChatCompletionRequestMessage::Tool(_))
        //     })
        //     .is_some()
        // {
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
        //     usage = usage1;
        //     Some(summaried)
        // } else {
        //     None
        // };
        self.memorize(tid, chat_history, summary).await?;
        Ok(())

        // if chat_history
        //     .iter()
        //     .find(|v| matches!(v, ChatCompletionRequestMessage::Tool(_)))
        //     .is_none()
        // {
        //     return Ok(None);
        // }
        // if let Some(v) = chat_history.last() {
        //     if let ChatCompletionRequestMessage::Assistant(msg) = v {
        //         if msg.content.is_some() {
        //             self.assist_followup = chat_history.pop();
        //         }
        //     }
        // }
        // log::debug!(target:"debug", "chat_history {chat_history:#?}");
        // let summary_messages = [self.cache_context.split_off(0), chat_history.clone()]
        //     .into_iter()
        //     .flatten()
        //     .map(|v| v.clone())
        //     .collect::<Vec<ChatCompletionRequestMessage>>();
        // let (summaried, usage) = self
        //     .assistant
        //     .upgrade()
        //     .ok_or(anyhow!(
        //         "assistant weak ptr upgrade failed for memorize_task"
        //     ))?
        //     .summary_history(summary_messages)
        //     .await?;
        // {
        //     if let Ok(mut f) = std::fs::File::options()
        //         .create(true)
        //         .append(true)
        //         .open(&self.memory_file)
        //     {
        //         let _ = f.write_all(format!("{MEMORY_SEP}{summaried}").as_bytes());
        //     }
        // }
        // self.memory.push(summaried);
        // self.tasks.insert(tid, chat_history);
        // // self.cache_context.clear();
        // Ok(usage)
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
    async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles> {
        let mut files = files.clone();
        for file in &mut files {
            file.mirror_path.replace(file.path.clone());
        }
        Ok(UserFiles::new(files, None, None))
    }
    async fn commit_all_changes(&self, _message: &str) -> Option<String> {
        None
    }
    // async fn relocate_memory(&mut self, _tid: Uuid, _commit: String, _text: String) -> Result<()> {
    //     Ok(())
    // }
}
