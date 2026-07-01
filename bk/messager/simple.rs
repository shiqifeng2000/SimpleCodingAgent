use crate::{
    prompt::{ASSIST_CONFIRM, SYSTEM_PROMPT, get_system_context},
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
use common::{tokio_read_lock, utils::MEMORY_SEP};
use std::{
    io::{Read, Write},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::RwLock;
use uuid::Uuid;

/// 简单消息管理器，和git消息管理器不同的是，它没有版本管理，并且不负责记录完整的对话历史，只保留当前会话的对话历史
#[derive(Clone)]
pub struct SimpleMessageManager {
    aid: Arc<RwLock<Uuid>>,
    workspace: Arc<RwLock<String>>,
    lang: Arc<RwLock<Option<String>>>,
    // pub history: Vec<ChatCompletionRequestMessage>,
    // 简单消息管理器的长时记忆
    memory: Vec<String>,
    // 简单消息管理器的长时记忆文件
    memory_file: String,
    // 简单消息管理器的所有对话历史
    live_history: Vec<MemoryItem>,

    // 上一轮对话后助手的总结或提示，用于下一轮对话中和自然语言衔接
    assist_followup: Option<ChatCompletionRequestMessage>,
    // 系统提示词和用户环境的缓存，每轮都需更新，临时缓存用于其他非业务请求
    cache_context: Vec<ChatCompletionRequestMessage>,
    assistant: Weak<WorkLLMManager>,

    // role+prompt
    predefined_prompts: Vec<PredefinePrompt>,
}

impl SimpleMessageManager {
    pub fn new(
        aid: &Arc<RwLock<Uuid>>,
        workspace: &Arc<RwLock<String>>,
        lang: &Arc<RwLock<Option<String>>>,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<Self> {
        let mut memory = vec![];
        // .as_ref()
        //     .map(|v| v.clone())
        //     .unwrap_or("jiabro.md".to_owned());
        let memory_file = "jiabro.md".to_owned();
        {
            if let Ok(mut f) = std::fs::File::open(&memory_file) {
                let mut data = vec![];
                f.read_to_end(&mut data)?;
                let data_str = String::from_utf8_lossy(&data).to_string();
                memory.extend_from_slice(
                    &data_str
                        .split(MEMORY_SEP)
                        .map(|v| v.to_owned())
                        .collect::<Vec<String>>(),
                );
            }
        }
        Ok(Self {
            aid: aid.clone(),
            workspace: workspace.clone(),
            lang: lang.clone(),
            memory,
            memory_file,
            live_history: vec![],
            cache_context: vec![],
            assistant: Arc::downgrade(assistant), // mcp: mcp.map(|v| v.clone()),
            assist_followup: None,
            predefined_prompts: vec![],
        })
    }
    async fn memorize(
        &mut self,
        tid: Uuid,
        items: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        log::info!("SimpleMessageManager memorizing {tid}");
        let sid = *tokio_read_lock!(self.aid, 10000)?;
        // memory_file.write(b"\n")?;
        for item in items {
            let mut memories = match item {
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
            self.live_history.append(&mut memories);
        }
        if let Some(s) = summary {
            let summary_memory =
                MemoryItem::new(sid, tid, None, None, Some(MemoryItemContent::Summary(s)));
            // cache_memories.push(summary_memory);
            self.live_history.push(summary_memory);
        }
        Ok(())
    }
}

#[async_trait]
impl MessageOwner for SimpleMessageManager {
    async fn reset(&mut self) -> Result<()> {
        self.memory.clear();
        self.live_history.clear();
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
    async fn generate_context_message(&mut self) -> Result<Vec<ChatCompletionRequestMessage>> {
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
                            &tokio_read_lock!(self.workspace, 10000)?,
                            tokio_read_lock!(self.lang, 10000)?
                                .as_ref()
                                .map(|v| v.as_str()),
                        ))
                        .build()?
                        .into(),
                ]
            };
        self.cache_context = real_context.clone();
        if let Some(followup) = self.assist_followup.take() {
            real_context.push(followup.clone());
            self.cache_context.push(followup);
        }
        if self.memory.len() > 0 {
            let memory_items = self
                .memory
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

    // 只有在memorize方法中才能清空cache_context
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        chat_history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<Option<CompletionUsage>> {
        let mut usage = None;
        let summary = if chat_history
            .iter()
            .find(|v| matches!(v, ChatCompletionRequestMessage::Tool(_)))
            .is_some()
        {
            if let Some(v) = chat_history.last() {
                if let ChatCompletionRequestMessage::Assistant(msg) = v {
                    if msg.content.is_some() {
                        self.assist_followup.replace(v.clone());
                    }
                }
            }
            // log::debug!(target:"debug", "chat_history {chat_history:#?}");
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
            {
                if let Ok(mut f) = std::fs::File::options()
                    .create(true)
                    .append(true)
                    .open(&self.memory_file)
                {
                    let _ = f.write_all(format!("{MEMORY_SEP}{summaried}").as_bytes());
                }
            }
            self.memory.push(summaried.clone());
            usage = usage1;
            Some(summaried)
        } else {
            None
        };
        self.memorize(tid, chat_history, summary).await?;
        Ok(usage)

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
    fn get_mirror_workspace(&self) -> Arc<RwLock<String>> {
        self.workspace.clone()
    }
    async fn get_workspace(&self) -> Result<String> {
        Ok(tokio_read_lock!(self.workspace, 10000)?.clone())
    }
    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>> {
        Ok(self
            .live_history
            .iter()
            .filter(|v| {
                sid.map(|s| s == v.sid).unwrap_or(true) && tid.map(|t| t == v.tid).unwrap_or(true)
            })
            .map(|v| v.clone())
            .collect::<Vec<MemoryItem>>())
    }
    // async fn relocate_memory(&mut self, _tid: Uuid, _commit: String, _text: String) -> Result<()> {
    //     Ok(())
    // }
}
