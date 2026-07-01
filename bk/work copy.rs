//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    git::GitMessageManager,
    prompt::{
        ASSIST_CONFIRM, CorrectedParam, SUMMARY_PROMPT, SYSTEM_PROMPT, WHO_TO_SPEAK,
        get_error_prompt, get_param_correction_prompt, get_summary_prompt, get_system_context,
        get_unescape_prompt,
    },
    tools::{
        ToolOutput, call_fn, glob_toolchain_desc, glob_toolchain_name, glob_toolchain_schema,
        list_directory_toolchain_desc, list_directory_toolchain_name,
        list_directory_toolchain_schema, read_file_toolchain_desc, read_file_toolchain_name,
        read_file_toolchain_schema, replace_toolchain_desc, replace_toolchain_name,
        replace_toolchain_schema, search_file_content_toolchain_desc,
        search_file_content_toolchain_name, search_file_content_toolchain_schema,
        shell::{
            run_shell_command_toolchain_desc, run_shell_command_toolchain_name,
            run_shell_command_toolchain_schema,
        },
        todo_write_toolchain_desc, todo_write_toolchain_name, todo_write_toolchain_schema,
        web_fetch_toolchain_desc, web_fetch_toolchain_name, web_fetch_toolchain_schema,
        write_file_toolchain_desc, write_file_toolchain_name, write_file_toolchain_schema,
    },
};
use anyhow::{Result, anyhow};
use async_openai::{
    config::OpenAIConfig,
    error::OpenAIError,
    types::{
        ChatCompletionMessageToolCall, ChatCompletionRequestAssistantMessage,
        ChatCompletionRequestAssistantMessageArgs, ChatCompletionRequestAssistantMessageContent,
        ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
        ChatCompletionRequestToolMessage, ChatCompletionRequestToolMessageArgs,
        ChatCompletionRequestToolMessageContent, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageArgs, ChatCompletionRequestUserMessageContent,
        ChatCompletionResponseStream, ChatCompletionTool, ChatCompletionToolArgs,
        ChatCompletionToolType, CompletionUsage, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs, CreateChatCompletionResponse, FinishReason, FunctionCall,
        FunctionObjectArgs,
    },
};
use async_trait::async_trait;
use common::{
    elogger, tokio_any_lock, tokio_rcv_lock, tokio_read_lock, tokio_write_lock,
    utils::{
        CONFIRM_TIMEOUT, GITSTORE, MAX_TOKEN, MCP_CONFIG, MEMORY_SEP, MEMSTORE, OPENAI_API_KEY,
        OPENAI_BASE_URL, OPENAI_MODEL, PREFERENCE, ROAMING, TOOKCALL_TIMEOUT,
    },
};
use futures::{StreamExt, future::join_all};
use lazy_static::lazy_static;
use mcp::client::{McpManager, McpResponse, McpResponseContent};
use rmcp::model::{CallToolResult, GetPromptResult, Prompt};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
    ser::SerializeStruct,
};
use std::str::FromStr;
use std::{
    collections::{HashMap, HashSet},
    hash::{Hash, Hasher},
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{RwLock, watch};
use uuid::Uuid;

lazy_static! {
    pub static ref INNER_TOOLS: HashMap<String, AgentTool> = {
        let mut hash = HashMap::new();
        let list_directory_toolchain_name = list_directory_toolchain_name();
        let list_directory_toolchain_tool = AgentTool::new(
            &list_directory_toolchain_name,
            Some(list_directory_toolchain_desc()),
            list_directory_toolchain_schema(),
            None,
        );
        hash.insert(list_directory_toolchain_name, list_directory_toolchain_tool);

        let read_file_toolchain_name = read_file_toolchain_name();
        let read_file_toolchain_tool = AgentTool::new(
            &read_file_toolchain_name,
            Some(read_file_toolchain_desc()),
            read_file_toolchain_schema(),
            None,
        );
        hash.insert(read_file_toolchain_name.clone(), read_file_toolchain_tool);
        let search_file_content_toolchain_name = search_file_content_toolchain_name();
        let search_file_content_toolchain_tool = AgentTool::new(
            &search_file_content_toolchain_name,
            Some(search_file_content_toolchain_desc()),
            search_file_content_toolchain_schema(),
            None,
        );
        hash.insert(
            search_file_content_toolchain_name.clone(),
            search_file_content_toolchain_tool,
        );
        let glob_toolchain_name = glob_toolchain_name();
        let glob_toolchain_tool = AgentTool::new(
            &glob_toolchain_name,
            Some(glob_toolchain_desc()),
            glob_toolchain_schema(),
            None,
        );
        hash.insert(glob_toolchain_name.clone(), glob_toolchain_tool);
        let replace_toolchain_name = replace_toolchain_name();
        let replace_toolchain_tool = AgentTool::new(
            &replace_toolchain_name,
            Some(replace_toolchain_desc()),
            replace_toolchain_schema(),
            None,
        );
        hash.insert(replace_toolchain_name, replace_toolchain_tool);
        let write_file_toolchain_name = write_file_toolchain_name();
        let write_file_toolchain_tool = AgentTool::new(
            &write_file_toolchain_name,
            Some(write_file_toolchain_desc()),
            write_file_toolchain_schema(),
            None,
        );
        hash.insert(write_file_toolchain_name, write_file_toolchain_tool);
        let web_fetch_toolchain_name = web_fetch_toolchain_name();
        let web_fetch_toolchain_tool = AgentTool::new(
            &web_fetch_toolchain_name,
            Some(web_fetch_toolchain_desc()),
            web_fetch_toolchain_schema(),
            None,
        );
        hash.insert(web_fetch_toolchain_name, web_fetch_toolchain_tool);
        let run_shell_command_toolchain_name = run_shell_command_toolchain_name();
        let run_shell_command_toolchain_tool = AgentTool::new(
            &run_shell_command_toolchain_name,
            Some(run_shell_command_toolchain_desc()),
            run_shell_command_toolchain_schema(),
            None,
        );
        hash.insert(
            run_shell_command_toolchain_name,
            run_shell_command_toolchain_tool,
        );
        let todo_write_toolchain_name = todo_write_toolchain_name();
        let todo_write_toolchain_tool = AgentTool::new(
            &todo_write_toolchain_name,
            Some(todo_write_toolchain_desc()),
            todo_write_toolchain_schema(),
            None,
        );
        hash.insert(todo_write_toolchain_name, todo_write_toolchain_tool);
        hash
    };
}

#[derive(clap::Parser, Deserialize)]
pub struct WorkArgs {
    #[arg(short, long, help = "会话ID, 也就是SessionId, 可选, 在ws模式下较重要")]
    pub id: Option<String>,
    #[arg(short, long, help = "工作区地址, 必填")]
    pub workspace: String,
    #[arg(short, long, help = "偏好开发语言, 可选")]
    pub lang: Option<String>,
    #[arg(short, long, help = "目标模型名, 可选")]
    pub model: Option<String>,

    #[arg(short, long, help = "特殊大模型调用时, JWT功能时的token, 可选")]
    pub token: Option<String>,
    #[arg(
        long,
        help = "特殊大模型调用时, 自定义请求头，必须以格式 k:v,k:v,k:v...组成, kv不能包含[,][:], 可选"
    )]
    pub custom_header: Option<String>,
    #[arg(long, help = "版本模式, 0: 简单模式, 1: Git模式, 可选")]
    pub mode: Option<i32>,
    #[arg(short, long, help = "特殊大模型调用时, 添加的功能性配置, 可选")]
    pub client_meta: Option<String>,
    #[arg(long, help = "MCP配置文件地址, 可选")]
    pub mcp_config: Option<String>,
}

#[derive(Clone, Debug)]
pub enum WorkEvent {
    Stop(Uuid), // tid
    Content {
        tid: Uuid,
        id: String,
        content: String,
    },
    Toolcall {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        toolcall_name: String,
        toolcall_arg: String,
    },
    ToolcallConfirm {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        toolcall_name: String,
        toolcall_arg: String,
        // #[serde(skip)]
        toolcall_response: tokio::sync::mpsc::Sender<Option<(i32, String)>>,
    },
    ToolcallOutput {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        output: String,
    },
    ToolcallEnd {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        output: String,
        commit: Option<String>,
    },
    ToolcallError {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        error: String,
    },
    Usage {
        tid: Uuid,
        usage: CompletionUsage,
    },
    Error {
        tid: Uuid,
        reason: String,
        retrying: Option<bool>,
    },
    Progress {
        tid: Uuid,
        progress: String,
    },
}
impl WorkEvent {
    pub fn is_streaming(&self, other: &Self) -> bool {
        match self {
            Self::Content { tid, id, .. } => {
                if let Self::Content {
                    tid: tid1, id: id1, ..
                } = other
                {
                    id == id1 && tid == tid1
                } else {
                    return false;
                }
            }
            Self::Toolcall {
                id,
                tid,
                toolcall_id,
                ..
            } => {
                if let Self::Toolcall {
                    id: id1,
                    tid: tid1,
                    toolcall_id: toolcall_id1,
                    ..
                } = other
                {
                    id == id1 && tid == tid1 && toolcall_id == toolcall_id1
                } else {
                    return false;
                }
            }
            Self::ToolcallOutput {
                tid,
                id,
                toolcall_id,
                ..
            } => {
                if let Self::ToolcallOutput {
                    tid: tid1,
                    id: id1,
                    toolcall_id: toolcall_id1,
                    ..
                } = other
                {
                    id == id1 && tid == tid1 && toolcall_id == toolcall_id1
                } else {
                    return false;
                }
            }
            Self::ToolcallError {
                tid,
                id,
                toolcall_id,
                ..
            } => {
                if let Self::ToolcallError {
                    tid: tid1,
                    id: id1,
                    toolcall_id: toolcall_id1,
                    ..
                } = other
                {
                    id == id1 && tid == tid1 && toolcall_id == toolcall_id1
                } else {
                    return false;
                }
            }
            _ => false,
        }
        // true
    }
}

impl WorkEvent {
    pub fn stop(tid: Uuid) -> Self {
        Self::Stop(tid)
    }
    pub fn content(tid: Uuid, id: &str, content: &str) -> Self {
        Self::Content {
            tid,
            id: id.to_owned(),
            content: content.to_owned(),
        }
    }
    pub fn toolcall(
        tid: Uuid,
        id: &str,
        toolcall_id: &str,
        toolcall_name: &str,
        toolcall_arg: &str,
    ) -> Self {
        Self::Toolcall {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            toolcall_name: toolcall_name.to_owned(),
            toolcall_arg: toolcall_arg.to_owned(),
        }
    }
    pub fn toolcall_confirm(
        tid: Uuid,
        id: &str,
        toolcall_id: &str,
        toolcall_name: &str,
        toolcall_arg: &str,
        toolcall_response: tokio::sync::mpsc::Sender<Option<(i32, String)>>,
    ) -> Self {
        Self::ToolcallConfirm {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            toolcall_name: toolcall_name.to_owned(),
            toolcall_arg: toolcall_arg.to_owned(),
            toolcall_response,
        }
    }

    pub fn toolcall_output(tid: Uuid, id: &str, toolcall_id: &str, output: &str) -> Self {
        Self::ToolcallOutput {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            output: output.to_owned(),
        }
    }
    pub fn toolcall_end(
        tid: Uuid,
        id: &str,
        toolcall_id: &str,
        output: &str,
        commit: &Option<String>,
    ) -> Self {
        Self::ToolcallEnd {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            output: output.to_owned(),
            commit: commit.clone(),
        }
    }
    pub fn toolcall_error(tid: Uuid, id: &str, toolcall_id: &str, error: &str) -> Self {
        Self::ToolcallError {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            error: error.to_owned(),
        }
    }
    pub fn progress(tid: Uuid, progress: &str) -> Self {
        Self::Progress {
            tid,
            progress: progress.to_owned(),
        }
    }
    pub fn usage(tid: Uuid, usage: CompletionUsage) -> Self {
        Self::Usage { tid, usage }
    }
}

#[derive(Clone)]
pub struct WorkManager {
    // 工具库
    tool: Arc<WorkToolManager>,
    // 大模型工具
    pub llm: Arc<WorkLLMManager>,
    // 记忆库和消息模块
    messager: Arc<RwLock<dyn MessageOwner>>,
    // 执行模块
    action: ActionManager,

    // 用户配置信息
    preference: AgentPreference,
    // 智能体多对多广播模式消息通道
    pub evt_sender: tokio::sync::broadcast::Sender<WorkEvent>,
    // 用户输入历史记录，最多10条
    // user_inputs: Vec<String>,
    // user_inputs_store: String,
}

impl WorkManager {
    pub async fn new(
        sid: Uuid,
        workspace: &str,
        language: &Option<String>,
        mode: &Option<i32>,
        client_config: HashMap<String, String>,
        metadata: Option<MetaConfig>,
        mcp_config: &Option<String>,
    ) -> Result<Self> {
        // 各种文件配置
        let mut workspace_path = PathBuf::from_str(workspace)?;
        if !workspace_path.exists() {
            std::fs::create_dir_all(workspace)?;
        } else if !workspace_path.is_dir() {
            return Err(anyhow!("target workspace {workspace} is no dir"));
        }
        if workspace_path.is_relative() {
            workspace_path = workspace_path.canonicalize()?;
        }
        let preference_path = workspace_path.join(&*PREFERENCE);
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
        let memstore_path = roaming_path.join(&*MEMSTORE);
        if !memstore_path.exists() {
            std::fs::create_dir_all(&memstore_path)?;
        }
        log::info!(
            "Workspace initializing:\nroaming:<{}>\ngitstore:<{}>\nmemstore:<{}>",
            roaming_path.to_string_lossy(),
            gitstore_path.to_string_lossy(),
            memstore_path.to_string_lossy()
        );
        // let jiabro_reader = BufReader::new(std::fs::File::open(&jiabro_store_path)?);
        // let user_inputs = jiabro_reader
        //     .lines()
        //     .filter(|v| v.as_ref().map(|s| !s.trim().is_empty()).unwrap_or(false))
        //     .map(|v| v.unwrap())
        //     .collect();
        // let user_inputs_store = jiabro_store_path.to_str().unwrap_or("").to_string();

        let (evt_sender, _) = tokio::sync::broadcast::channel(100);
        let mut preference =
            AgentPreference::new(workspace, language, preference_path.to_str().unwrap_or(""))?;
        let tool = Arc::new(WorkToolManager::new(mcp_config));
        let llm = Arc::new(WorkLLMManager::new(
            sid,
            &preference.model,
            client_config,
            metadata,
            &tool,
        )?);
        let messager: Arc<RwLock<dyn MessageOwner>> =
            if mode.as_ref().map(|v| *v == 0).unwrap_or(true) {
                let owner =
                    SimpleMessageManager::new(sid, &preference.workspace, &preference.lang, &llm)?;
                // 简单模式无必要
                // preference.set_mirror(owner.get_workspace());
                Arc::new(RwLock::new(owner))
            } else {
                let owner =
                    GitMessageManager::new(sid, &preference.workspace, &preference.lang, &llm)
                        .await?;
                // Git模式需要将git镜像区地址覆盖preference中的镜像
                preference.set_mirror(owner.get_mirror_workspace()).await;
                Arc::new(RwLock::new(owner))
            };
        // let mirror_workspace = message_manager.get_workspace();
        // let messager = Arc::new(RwLock::new(message_manager));
        let action = ActionManager::new(
            &preference.workspace,
            &preference.mirror_workspace,
            &preference.lang,
            &messager,
            &llm,
            &tool,
            &evt_sender,
        );

        let me = Self {
            tool,
            llm,
            messager,
            action,
            preference,
            evt_sender,
            // user_inputs,
            // user_inputs_store,
        };
        me.sync_preference().await;
        Ok(me)
    }

    pub async fn start_task(&mut self, task_id: &Weak<Uuid>, input: &str) -> Result<()> {
        // if !self.user_inputs.contains(&input.to_owned()) {
        //     self.user_inputs.push(input.to_owned());
        //     if let Ok(mut f) = std::fs::File::open(&self.user_inputs_store) {
        //         let data = self.user_inputs.join("\n");
        //         let _ = f.write_all(data.as_bytes());
        //     }
        // }
        self.action.start(task_id, input).await
    }

    pub fn list_inner_tools(&self) -> Vec<AgentTool> {
        self.tool
            .list_inner_tools()
            .into_iter()
            .map(|(_, s)| s)
            .collect()
    }
    pub async fn list_mcp_tools(&self) -> HashMap<String, Vec<AgentTool>> {
        self.tool.list_mcp_tools().await.unwrap_or(HashMap::new())
    }
    pub async fn list_mcp_prompts(&self) -> HashMap<String, Vec<Prompt>> {
        self.tool.list_mcp_prompts().await.unwrap_or(HashMap::new())
    }
    pub async fn get_mcp_prompt(&self, id: &Option<String>, arg: &str) -> Option<GetPromptResult> {
        self.tool.get_mcp_prompt(id, arg).await
    }
    /// 设置
    pub async fn setup_predefined_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        if prompts.len() > 0 {
            if let Ok(mut m) = tokio_write_lock!(self.messager, 10000) {
                m.set_prompts(prompts);
                self.preference.setup_predefined_prompts(prompts).await;
            }
        }
    }
    pub async fn list_predefined_prompts(&self) -> Vec<PredefinePrompt> {
        tokio_read_lock!(self.messager, 10000)
            .map(|v| v.get_prompts())
            .unwrap_or(vec![])
    }
    pub async fn list_tool_states(&self) -> HashSet<ToolState> {
        self.tool.list_tool_state().await
    }
    // 默认设置auto_approval会启动该工具
    pub async fn toggle_auto_approval_tools(&mut self, approve: bool, tools: &Vec<String>) {
        self.tool
            .set_tool_states(
                tools
                    .iter()
                    .map(|v| ToolState::new(v, Some(approve), None))
                    .collect(),
            )
            .await;
        self.preference
            .toggle_auto_approval_tools(approve, tools)
            .await;
    }
    pub async fn toggle_disable_tools(&mut self, disable: bool, tools: &Vec<String>) {
        self.tool
            .set_tool_states(
                tools
                    .iter()
                    .map(|v| ToolState::new(v, None, Some(disable)))
                    .collect(),
            )
            .await;
        self.preference
            .toggle_auto_approval_tools(disable, tools)
            .await;
    }
    // pub async fn set_model(&self, model: &str) {
    //     self.preference.set_model(model).await;
    // }
    pub async fn reconfig(
        &mut self,
        sid: &Option<String>,
        workspace: &Option<String>,
        lang: &Option<String>,
        model: &Option<String>,
        reset: bool,
    ) -> Result<()> {
        let sid_uuid = sid.as_ref().map(|v| Uuid::from_str(v).ok()).unwrap_or(None);
        if let Some(uuid) = &sid_uuid {
            self.llm.rebuild_client(
                [("sessionId".to_owned(), format!("mcp-{}", uuid.to_string()))]
                    .into_iter()
                    .collect(),
            )?;
        }
        if let Ok(mut m) = tokio_write_lock!(self.messager, 10000) {
            m.reconfig(sid_uuid, workspace, lang, reset).await?;
            // 假如是gitmessager则需要替换
            self.preference.set_mirror(m.get_mirror_workspace()).await;
        }

        if let Some(m) = model {
            self.preference.set_model(m).await;
        }

        if let Some(m) = model {
            self.preference.set_model(m).await;
        }
        Ok(())
    }
    async fn sync_preference(&self) {
        if !self.preference.prompts.is_empty() {
            if let Ok(mut m) = tokio_write_lock!(self.messager, 10000) {
                m.set_prompts(&self.preference.prompts);
            }
        }
        if !self.preference.disabled.is_empty() {
            let mut disabled = vec![];
            let mut enabled = vec![];
            for (k, v) in &self.preference.disabled {
                if *v {
                    disabled.push(k);
                } else {
                    enabled.push(k);
                }
            }
            if !disabled.is_empty() {
                self.tool
                    .set_tool_states(
                        disabled
                            .into_iter()
                            .map(|v| ToolState::new(v, None, Some(true)))
                            .collect(),
                    )
                    .await;
            }
            if !enabled.is_empty() {
                self.tool
                    .set_tool_states(
                        enabled
                            .into_iter()
                            .map(|v| ToolState::new(v, None, Some(false)))
                            .collect(),
                    )
                    .await;
            }
        }
        if !self.preference.auto_approve.is_empty() {
            let mut approve = vec![];
            let mut disapprove = vec![];
            for (k, v) in &self.preference.auto_approve {
                if *v {
                    approve.push(k);
                } else {
                    disapprove.push(k);
                }
            }
            if !approve.is_empty() {
                self.tool
                    .set_tool_states(
                        approve
                            .into_iter()
                            .map(|v| ToolState::new(v, Some(true), None))
                            .collect(),
                    )
                    .await;
            }
            if !disapprove.is_empty() {
                self.tool
                    .set_tool_states(
                        disapprove
                            .into_iter()
                            .map(|v| ToolState::new(v, Some(false), None))
                            .collect(),
                    )
                    .await;
            }
        }
    }
    pub async fn flushing_memory(&self, target: Option<Uuid>) {
        let _ = elogger!(self.action.flushing_memory(target).await);
    }
    pub async fn get_workspace(&self) -> Option<String> {
        let mut result = None;
        if let Ok(m) = tokio_read_lock!(self.messager, 10000) {
            result = m.get_workspace().await.ok();
        }
        result
    }
    pub async fn get_history(
        &self,
        sid: Option<Uuid>,
        tid: Option<Uuid>,
    ) -> Result<Vec<MemoryItem>> {
        let messager = tokio_read_lock!(self.messager, 10000)?;
        messager.get_history(sid, tid).await
    }
    // pub async fn git_merge(&self, tid: Uuid, commit: String, text: String) -> Result<()> {
    //     let mut messager = tokio_write_lock!(self.messager, 10000)?;
    //     messager.relocate_memory(tid, commit, text).await
    // }
}

#[derive(Clone)]
pub struct WorkToolManager {
    inner_tools: HashMap<String, AgentTool>,
    tool_states: Arc<RwLock<HashSet<ToolState>>>,
    mcp: Arc<McpManager>,
}
impl WorkToolManager {
    pub fn new(mcp_config: &Option<String>) -> Self {
        let mut hash = HashMap::new();
        let list_directory_toolchain_name = list_directory_toolchain_name();
        let list_directory_toolchain_tool = AgentTool::new(
            &list_directory_toolchain_name,
            Some(list_directory_toolchain_desc()),
            list_directory_toolchain_schema(),
            None,
        );
        hash.insert(list_directory_toolchain_name, list_directory_toolchain_tool);

        let read_file_toolchain_name = read_file_toolchain_name();
        let read_file_toolchain_tool = AgentTool::new(
            &read_file_toolchain_name,
            Some(read_file_toolchain_desc()),
            read_file_toolchain_schema(),
            None,
        );
        hash.insert(read_file_toolchain_name.clone(), read_file_toolchain_tool);
        let search_file_content_toolchain_name = search_file_content_toolchain_name();
        let search_file_content_toolchain_tool = AgentTool::new(
            &search_file_content_toolchain_name,
            Some(search_file_content_toolchain_desc()),
            search_file_content_toolchain_schema(),
            None,
        );
        hash.insert(
            search_file_content_toolchain_name.clone(),
            search_file_content_toolchain_tool,
        );
        let glob_toolchain_name = glob_toolchain_name();
        let glob_toolchain_tool = AgentTool::new(
            &glob_toolchain_name,
            Some(glob_toolchain_desc()),
            glob_toolchain_schema(),
            None,
        );
        hash.insert(glob_toolchain_name.clone(), glob_toolchain_tool);
        let replace_toolchain_name = replace_toolchain_name();
        let replace_toolchain_tool = AgentTool::new(
            &replace_toolchain_name,
            Some(replace_toolchain_desc()),
            replace_toolchain_schema(),
            None,
        );
        hash.insert(replace_toolchain_name, replace_toolchain_tool);
        let write_file_toolchain_name = write_file_toolchain_name();
        let write_file_toolchain_tool = AgentTool::new(
            &write_file_toolchain_name,
            Some(write_file_toolchain_desc()),
            write_file_toolchain_schema(),
            None,
        );
        hash.insert(write_file_toolchain_name, write_file_toolchain_tool);
        let web_fetch_toolchain_name = web_fetch_toolchain_name();
        let web_fetch_toolchain_tool = AgentTool::new(
            &web_fetch_toolchain_name,
            Some(web_fetch_toolchain_desc()),
            web_fetch_toolchain_schema(),
            None,
        );
        hash.insert(web_fetch_toolchain_name, web_fetch_toolchain_tool);
        let run_shell_command_toolchain_name = run_shell_command_toolchain_name();
        let run_shell_command_toolchain_tool = AgentTool::new(
            &run_shell_command_toolchain_name,
            Some(run_shell_command_toolchain_desc()),
            run_shell_command_toolchain_schema(),
            None,
        );
        hash.insert(
            run_shell_command_toolchain_name,
            run_shell_command_toolchain_tool,
        );
        let todo_write_toolchain_name = todo_write_toolchain_name();
        let todo_write_toolchain_tool = AgentTool::new(
            &todo_write_toolchain_name,
            Some(todo_write_toolchain_desc()),
            todo_write_toolchain_schema(),
            None,
        );
        hash.insert(todo_write_toolchain_name, todo_write_toolchain_tool);
        let mcp = McpManager::new(mcp_config.as_ref().unwrap_or(&*MCP_CONFIG));

        Self {
            inner_tools: hash,
            mcp: Arc::new(mcp),
            tool_states: Arc::new(RwLock::new(HashSet::new())),
        }
    }
    fn list_inner_tools(&self) -> HashMap<String, AgentTool> {
        self.inner_tools.clone()
    }
    async fn list_mcp_tools(&self) -> Result<HashMap<String, Vec<AgentTool>>> {
        let tools = self.mcp.list_tool().await?;
        let result = tools
            .into_iter()
            .map(|(k, l)| {
                let tools = l
                    .into_iter()
                    .map(|v| {
                        let rmcp::model::Tool {
                            name,
                            description,
                            input_schema,
                            output_schema,
                            ..
                        } = v;
                        let tool_name = name.to_string();
                        AgentTool::new(
                            &tool_name,
                            description.map(|v| v.to_string()),
                            serde_json::Value::Object(input_schema.as_ref().clone()),
                            output_schema.map(|s| serde_json::Value::Object(s.as_ref().clone())),
                        )
                    })
                    .collect::<Vec<AgentTool>>();
                (k, tools)
            })
            .collect::<HashMap<String, Vec<AgentTool>>>();
        Ok(result)
    }
    async fn list_mcp_prompts(&self) -> Result<HashMap<String, Vec<Prompt>>> {
        let prompts = self.mcp.list_prompt().await?;
        // let result = tools
        //     .into_iter()
        //     .map(|v| (v.name.clone(), v))
        //     .collect::<HashMap<String, Prompt>>();
        Ok(prompts)
    }
    pub async fn list_all_tools(&self) -> Result<HashMap<String, AgentTool>> {
        let mut inner_tools = self.list_inner_tools();
        let mcp_tools = self
            .list_mcp_tools()
            .await?
            .into_iter()
            .map(|(_, v)| v)
            .flatten()
            .map(|v| (v.name.clone(), v))
            .collect::<HashMap<String, AgentTool>>();
        // let tool_states = tokio_read_lock!(self.tool_states, 10000)?.clone();
        for (k, v) in mcp_tools {
            inner_tools.insert(k, v);
        }

        Ok(inner_tools)
    }
    fn get_inner_tool(&self, tool_name: &str) -> Option<AgentTool> {
        self.inner_tools.get(tool_name).map(|v| v.clone())
    }
    async fn get_mcp_tool(&self, tool_name: &str) -> Option<AgentTool> {
        self.mcp
            .get_tool(tool_name)
            .await
            .unwrap_or(None)
            .map(|v| v.into())
    }
    async fn get_mcp_prompt(&self, id: &Option<String>, arg: &str) -> Option<GetPromptResult> {
        let (sndr, mut recvr) = tokio::sync::mpsc::channel(1);
        if elogger!(self.mcp.get_prompt(id, arg, Some(&sndr))).is_err() {
            return None;
        };
        if let Some(McpResponse { content, .. }) =
            tokio_rcv_lock!(recvr, 10000).ok().unwrap_or(None)
        {
            if let McpResponseContent::GetPrompt(result) = content {
                return Some(result);
            }
        }
        None
    }
    async fn call_mcp_tool(
        &self,
        id: Option<&str>,
        tool_name: &str,
        arg: &str,
    ) -> Result<CallToolResult> {
        let (sndr, mut recvr) = tokio::sync::mpsc::channel(1);
        elogger!(self.mcp.call_tool(id, tool_name, arg, Some(&sndr)))?;
        if let Some(McpResponse { content, .. }) =
            tokio_rcv_lock!(recvr, 10000).ok().unwrap_or(None)
        {
            if let McpResponseContent::ToolCall(result) = content {
                return Ok(result);
            }
        }
        Err(anyhow!("unknown mcp message"))
    }
    async fn list_enabled_tools(
        &self,
        with_auto_approval: bool,
    ) -> Result<(HashMap<String, AgentTool>, Vec<String>)> {
        let mut all_tools = self.list_all_tools().await?;
        let all_states = tokio_read_lock!(self.tool_states, 10000)?;
        // 只保留目前有的工具状态
        // all_states.retain(|k| tool_names.contains(&k.name));

        let disabled_tools = all_states
            .iter()
            .filter(|v| v.disabled.unwrap_or(false))
            .map(|v| v.name.clone())
            .collect::<Vec<String>>();
        let auto_approval_tools = if with_auto_approval {
            all_states
                .iter()
                .filter(|v| v.auto_approve.unwrap_or(true))
                .map(|v| v.name.clone())
                .collect::<Vec<String>>()
        } else {
            vec![]
        };
        drop(all_states);
        all_tools.retain(|k, _| !disabled_tools.contains(k));
        Ok((all_tools, auto_approval_tools))
    }
    async fn list_tool_state(&self) -> HashSet<ToolState> {
        tokio_read_lock!(self.tool_states, 10000)
            .map(|v| v.clone())
            .unwrap_or(HashSet::new())
    }
    async fn set_tool_states(&self, tools: Vec<ToolState>) {
        let all_tool_names = self
            .list_all_tools()
            .await
            .map(|v| v.keys().map(|v| v.clone()).collect())
            .unwrap_or(vec![]);
        if let Ok(mut v) = tokio_write_lock!(self.tool_states, 10000) {
            v.retain(|v| all_tool_names.contains(&v.name));
            for mut tool in tools {
                let (previous_auto_approve, previous_disabled) = v
                    .take(&tool)
                    .map(
                        |ToolState {
                             auto_approve,
                             disabled,
                             ..
                         }| (auto_approve, disabled),
                    )
                    .unwrap_or((None, None));
                if tool.auto_approve.is_none() {
                    tool.auto_approve = previous_auto_approve;
                }
                if tool.disabled.is_none() {
                    tool.disabled = previous_disabled;
                }
                v.insert(tool);
            }
        }
    }
}

#[derive(Clone)]
pub struct WorkLLMManager {
    pub sid: Weak<RwLock<Uuid>>,
    pub model: Weak<RwLock<String>>,
    pub client: async_openai::Client<OpenAIConfig>,
    pub client_config: HashMap<String, String>,
    pub metadata: Option<MetaConfig>,
    tools: Weak<WorkToolManager>,
}
impl WorkLLMManager {
    pub fn new(
        sid: Arc<RwLock<Uuid>>,
        model: &Arc<RwLock<String>>,
        mut client_config: HashMap<String, String>,
        metadata: Option<MetaConfig>,
        tools: &Arc<WorkToolManager>,
    ) -> Result<Self> {
        let mut client = async_openai::Client::with_config(
            OpenAIConfig::new()
                .with_api_key(&*OPENAI_API_KEY)
                .with_api_base(&*OPENAI_BASE_URL),
        );
        let http_client_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(3600))
            .danger_accept_invalid_certs(true);
        // 远程llm需要添加的agent标识
        client_config.insert("sessionId".to_owned(), format!("mcp-{}", sid.to_string()));
        let http_client = Self::build_client(http_client_builder, client_config.clone())?;
        client = client.with_http_client(http_client);
        Ok(Self {
            model: Arc::downgrade(model),
            client_config,
            client,
            metadata,
            tools: Arc::downgrade(tools),
        })
    }

    pub fn build_client(
        http_client_builder: reqwest::ClientBuilder,
        http_header: HashMap<String, String>,
    ) -> Result<reqwest::Client> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (k, v) in http_header {
            let auth_value = reqwest::header::HeaderValue::from_bytes(v.as_bytes())?;
            let auth_key = reqwest::header::HeaderName::from_bytes(k.as_bytes())?;
            headers.insert(auth_key, auth_value);
        }
        let http_client = http_client_builder.default_headers(headers).build()?;
        Ok(http_client)
    }
    pub fn get_meta(&self) -> Option<serde_json::Value> {
        let mut me = self.metadata.clone();
        if let Some(meta) = &mut me {
            meta.extra_body.memorize.replace(false);
        }
        me.map(|v| serde_json::to_value(v).ok()).unwrap_or(None)
    }

    pub async fn chat_stream(
        &self,
        request: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream> {
        self.client
            .chat()
            .create_stream(request)
            .await
            .map_err(anyhow::Error::from)
    }
    pub async fn chat_request(
        &self,
        request: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse> {
        self.client
            .chat()
            .create(request)
            .await
            .map_err(anyhow::Error::from)
    }
    pub async fn request_llm(&self, request: &str, prompt: Option<String>) -> Result<String> {
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for request_llm"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg.max_tokens(32768u32).model(&model).messages([
            ChatCompletionRequestSystemMessageArgs::default()
                .content(prompt.unwrap_or(SYSTEM_PROMPT.to_owned()))
                .build()?
                .into(),
            ChatCompletionRequestUserMessageArgs::default()
                .content(request)
                .build()?
                .into(),
        ]);
        drop(model_arc);
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.clone());
            }
        }
        Ok(datas.join(""))
    }
    pub async fn summary_history(
        &self,
        mut history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<(String, Option<CompletionUsage>)> {
        history.push(
            ChatCompletionRequestUserMessageArgs::default()
                .content(SUMMARY_PROMPT)
                .build()?
                .into(),
        );
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for summary_history"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg
            .max_tokens(32768u32)
            .model(&model)
            .messages(history);
        drop(model_arc);
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.clone());
            }
        }
        let usage = response.usage.clone();
        Ok((datas.join(""), usage))
    }
    pub async fn summary_tool_output(
        &self,
        tool_name: &str,
        tool_input: &str,
        tool_output: &str,
    ) -> Result<String> {
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        let mut tool = None;
        let mcp = self.tools.upgrade().ok_or(anyhow!(
            "mcp weak ptr upgrade failed for summary_tool_output"
        ))?;
        if let Some(v) = mcp.get_inner_tool(tool_name) {
            tool.replace(v);
        } else if let Some(v) = mcp.get_mcp_tool(tool_name).await {
            tool.replace(v);
        }
        let model_arc = self.model.upgrade().ok_or(anyhow!(
            "model weak ptr upgrade failed for summary_tool_output"
        ))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        request_arg.max_tokens(32768u32).model(&model).messages([
            ChatCompletionRequestSystemMessageArgs::default()
                .content(SYSTEM_PROMPT)
                .build()?
                .into(),
            ChatCompletionRequestUserMessageArgs::default()
                .content(get_summary_prompt(tool_name, tool_input, tool_output))
                .build()?
                .into(),
        ]);
        drop(model_arc);
        if let Some(t) = tool {
            let mut foa = FunctionObjectArgs::default();
            foa.name(t.name);
            if let Some(des) = &t.description {
                foa.description(des);
            }
            let fo = foa.parameters(t.input_schema.clone()).build()?;
            let foa = ChatCompletionToolArgs::default()
                .r#type(ChatCompletionToolType::Function)
                .function(fo)
                .build()?;
            request_arg.tools(vec![foa]);
        }
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.clone());
            }
        }
        Ok(datas.join(""))
    }
    pub async fn who_to_speak(
        &self,
        mut history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<String> {
        history.push(
            ChatCompletionRequestUserMessageArgs::default()
                .content(WHO_TO_SPEAK)
                .build()?
                .into(),
        );
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for who_to_speak"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg
            .max_tokens(32768u32)
            .model(&model)
            .messages(history);
        drop(model_arc);
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.to_lowercase().clone());
            }
            if let Some(tool_calls) = &chat_choice.message.tool_calls {
                if tool_calls.len() > 0 {
                    return Ok("model".to_owned());
                }
                // let id = response.id.as_str();
                // for tool_call in tool_calls {
                // let toolcall_id = tool_call.id.clone();
                // let name = tool_call.function.name.clone();
                // let args = tool_call.function.arguments.clone();
                // }
            }
            #[allow(deprecated)]
            if chat_choice.message.function_call.is_some() {
                return Ok("model".to_owned());
            }
        }
        let content = datas.join("");
        if content != "user" && content != "model" {
            let mut target = "user";
            if content.contains("model") {
                target = "model";
            }
            Ok(target.to_owned())
        } else {
            Ok(content)
        }
    }
    pub async fn unescape(&self, old_content: &str, new_content: &str) -> Result<String> {
        let prompt = get_unescape_prompt(old_content, new_content);
        let chat = ChatCompletionRequestUserMessageArgs::default()
            .content(prompt)
            .build()?
            .into();
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for unescape"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg
            .max_tokens(32768u32)
            .model(&model)
            .messages([chat]);
        drop(model_arc);
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.clone());
            }
        }
        Ok(datas.join(""))
    }
    pub async fn correct_param(&self, param: &str, schema: &str) -> Result<String> {
        // log::debug!(target:"debug", "requesting correct_param");
        let prompt = get_param_correction_prompt(param, schema);
        let chat = ChatCompletionRequestUserMessageArgs::default()
            .content(prompt)
            .build()?
            .into();
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for unescape"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg
            .max_tokens(32768u32)
            .model(&model)
            .messages([chat]);
        drop(model_arc);
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;
        let mut datas = vec![];
        for chat_choice in &response.choices {
            if let Some(content) = &chat_choice.message.content {
                datas.push(content.clone());
            }
        }
        let CorrectedParam { corrected_param } =
            serde_json::from_str::<CorrectedParam>(&datas.join(""))?;
        // log::debug!(target:"debug", "requesting correct_param end");
        Ok(corrected_param)
    }

    fn rebuild_client(&mut self, new_client_config: HashMap<String, String>) -> Result<()> {
        for (k, v) in new_client_config {
            self.client_config.insert(k, v);
        }
        let client = async_openai::Client::with_config(
            OpenAIConfig::new()
                .with_api_key(&*OPENAI_API_KEY)
                .with_api_base(&*OPENAI_BASE_URL),
        );
        let http_client_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(3600))
            .danger_accept_invalid_certs(true);
        let http_client = Self::build_client(http_client_builder, self.client_config.clone())?;
        self.client = client.with_http_client(http_client);
        Ok(())
    }
}

/// 简单消息管理器，和git消息管理器不同的是，它没有版本管理，并且不负责记录完整的对话历史，只保留当前会话的对话历史
#[derive(Clone)]
pub struct SimpleMessageManager {
    sid: Weak<RwLock<Uuid>>,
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
        sid: Weak<RwLock<Uuid>>,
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
            sid,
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
        let sid = self.sid;
        // memory_file.write(b"\n")?;
        for item in items {
            let mut memories = match item {
                ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
                    content: ChatCompletionRequestUserMessageContent::Text(text),
                    ..
                }) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::UserInput(text)),
                }],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        content: Some(ChatCompletionRequestAssistantMessageContent::Text(text)),
                        ..
                    },
                ) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::AssistOutput(text)),
                }],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        tool_calls: Some(tool_calls),
                        ..
                    },
                ) => tool_calls
                    .into_iter()
                    .map(|v| MemoryItem {
                        sid: self.sid,
                        tid,
                        tool_id: Some(v.id),
                        commit: None,
                        content: Some(MemoryItemContent::ToolInput {
                            name: v.function.name,
                            param: v.function.arguments,
                        }),
                    })
                    .collect(),
                #[allow(deprecated)]
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        function_call: Some(function_call),
                        ..
                    },
                ) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::ToolInput {
                        name: function_call.name,
                        param: function_call.arguments,
                    }),
                }],
                ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                    content: ChatCompletionRequestToolMessageContent::Text(text),
                    tool_call_id,
                    commit,
                }) => {
                    vec![MemoryItem {
                        sid: self.sid,
                        tid,
                        tool_id: Some(tool_call_id),
                        commit: commit.clone(),
                        content: Some(MemoryItemContent::ToolOutput(text)),
                    }]
                }
                _ => vec![],
            };
            // cache_memories.append(&mut memories);
            self.live_history.append(&mut memories);
        }
        let summary_memory = MemoryItem {
            sid: self.sid,
            tid,
            tool_id: None,
            commit: None,
            content: summary.map(|v| MemoryItemContent::Summary(v)),
        };
        // cache_memories.push(summary_memory);
        self.live_history.push(summary_memory);
        Ok(())
    }
}

#[async_trait]
impl MessageOwner for SimpleMessageManager {
    async fn reconfig(
        &mut self,
        sid: Option<Uuid>,
        workspace: &Option<String>,
        lang: &Option<String>,
        reset: bool,
    ) -> Result<()> {
        let mut reset1 = reset || ();
        if let Some(sid1) = sid {
            self.sid = sid1;
            reset1 = true;
        }
        if workspace {
            reset1 = true;
            // let mut w2 = tokio_write_lock!(self.workspace, 10000)?;
            // if *w2 != *workspace1 {
            //     *w2 = workspace1.to_owned();
            //     reset1 = true;
            // }
        }
        // if let Some(lang1) = lang {
        //     let mut l2 = tokio_write_lock!(self.lang, 10000)?;
        //     if l2.as_ref().map(|v| *v != *lang1).unwrap_or(true) {
        //         l2.replace(lang1.to_owned());
        //     }
        // }
        // if let Some(m) = memory_file {
        //     self.memory_file.replace(m.to_owned());
        // }
        if reset1 {
            self.memory.clear();
            self.live_history.clear();
            self.assist_followup.take();
            self.cache_context.clear();
            self.predefined_prompts.clear();
        }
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

        if let Some(followup) = self.assist_followup.take() {
            real_context.push(followup.clone());
            self.cache_context.push(followup);
        }

        Ok(real_context)
    }

    // 只有在memorize方法中才能清空cache_context
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        mut chat_history: Vec<ChatCompletionRequestMessage>,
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
                        self.assist_followup = chat_history.pop();
                    }
                }
            }
            log::debug!(target:"debug", "chat_history {chat_history:#?}");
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
#[derive(Clone)]
pub struct ActionManager {
    workspace: Arc<RwLock<String>>,
    mirror_workspace: Arc<RwLock<String>>,
    lang: Arc<RwLock<Option<String>>>,
    model: Weak<RwLock<String>>,

    evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
    messager: Weak<RwLock<dyn MessageOwner>>,
    llm: Weak<WorkLLMManager>,
    tools: Weak<WorkToolManager>,

    // states: HashMap<Uuid, ActionState>,
    states: Arc<RwLock<HashMap<Uuid, ActionState>>>,
}
impl ActionManager {
    pub fn new(
        workspace: &Arc<RwLock<String>>,
        mirror_workspace: &Arc<RwLock<String>>,
        lang: &Arc<RwLock<Option<String>>>,
        messager: &Arc<RwLock<dyn MessageOwner>>,
        llm: &Arc<WorkLLMManager>,
        tools: &Arc<WorkToolManager>,
        evt_sender: &tokio::sync::broadcast::Sender<WorkEvent>,
    ) -> Self {
        let messager = Arc::downgrade(messager);
        let model = llm.model.clone();
        let llm = Arc::downgrade(llm);
        let tools = Arc::downgrade(tools);
        let evt_sender = evt_sender.downgrade();
        // let states = HashMap::new();

        // 状态位看门狗
        let states: Arc<RwLock<HashMap<Uuid, ActionState>>> = Arc::new(RwLock::new(HashMap::new()));
        let states1 = states.clone();
        let evt_sender1 = evt_sender.clone();
        tokio::spawn(async move {
            let mut ticker: tokio::time::Interval = tokio::time::interval(Duration::from_secs(10));
            loop {
                if evt_sender1.upgrade().is_none() {
                    break;
                }
                if let Ok(mut map) = states1.try_write() {
                    map.retain(|_, v| v.id.upgrade().is_some() && *v.notifier.borrow() != 0);
                    // log::debug!(target:"debug","states {:?} {:?}", map.keys(), map.values().map(|v|*v.notifier.borrow()).collect::<Vec<i32>>());
                }
                ticker.tick().await;
            }
            log::debug!("Quitting ActionManager state watchdog");
        });

        Self {
            workspace: workspace.clone(),
            mirror_workspace: mirror_workspace.clone(),
            lang: lang.clone(),
            model,
            messager,
            llm,
            tools,
            evt_sender,
            states,
        }
    }
    pub async fn start(&self, task_id: &Weak<Uuid>, input: &str) -> Result<()> {
        let task_id1 = *task_id.upgrade().ok_or(anyhow!("task end"))?.as_ref();
        let init_messages = {
            let strong_messager = self
                .messager
                .upgrade()
                .ok_or(anyhow!("messager weak ptr upgrade failed for start"))?;
            let mut messager = tokio_write_lock!(strong_messager, 10000)?;
            messager.generate_context_message().await?
        };
        let (tools, auto_approved) = self
            .tools
            .upgrade()
            .ok_or(anyhow!("messager weak ptr upgrade failed for start"))?
            .list_enabled_tools(true)
            .await?;
        let chat_tools = tools
            .into_iter()
            .map(|(name, at)| {
                let mut foa = FunctionObjectArgs::default();
                foa.name(name);
                if let Some(des) = &at.description {
                    foa.description(des);
                }
                foa.parameters(at.input_schema.clone()).build()
            })
            .filter(|v| v.is_ok())
            .map(|v| {
                let fo = v.unwrap();
                ChatCompletionToolArgs::default()
                    .r#type(ChatCompletionToolType::Function)
                    .function(fo)
                    .build()
            })
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .collect::<Vec<ChatCompletionTool>>();
        let mut input_messages = vec![
            ChatCompletionRequestUserMessageArgs::default()
                .content(input)
                .build()?
                .into(),
        ];

        let _ = elogger!(self.set_target_state(task_id, 1).await);
        let state_notifier = self.get_target_state_notifier(&task_id1).await?;
        let mut patiences = 10;
        let reason = loop {
            // log::debug!(target:"debug", "chaining work");
            if patiences == 0 {
                break "no patience".to_owned();
            }
            if task_id.upgrade().is_none() {
                break "task force end".to_owned();
            }
            match self
                .chain_work(
                    task_id.clone(),
                    &init_messages,
                    &input_messages,
                    &auto_approved,
                    &chat_tools,
                )
                .await
            {
                Ok((list, flag)) => {
                    input_messages = list;
                    if FinishReason::Stop == flag {
                        break "stop".to_owned();
                    }
                }
                Err(e) => {
                    let error = e.to_string();
                    log::debug!("error running work {error}");
                    let err_message = ChatCompletionRequestUserMessageArgs::default()
                        .content(get_error_prompt(&error))
                        .build()?
                        .into();
                    input_messages.push(err_message);
                    patiences -= 1;
                    log::debug!("Trying to rescue");
                }
            }
        };
        let evt_sender = self
            .evt_sender
            .upgrade()
            .ok_or(anyhow!("evt_sender weak ptr upgrade failed for start"))?;
        if reason != "stop" {
            let _ = evt_sender.send(WorkEvent::Error {
                tid: task_id1,
                reason: reason.clone(),
                retrying: None,
            });
        }

        // log::debug!(target:"debug", "chaining work done from {reason}, summarizing");
        // 总结流程开始
        let strong_messager = self.messager.upgrade().ok_or(anyhow!(
            "messager weak ptr upgrade failed for start summary"
        ))?;
        let _ = elogger!(self.set_target_state(task_id, -1).await);
        let state_notifier1 = state_notifier.clone();
        let evt_sender1 = evt_sender.clone();
        tokio::task::spawn(async move {
            let messager_rst = elogger!(tokio_write_lock!(strong_messager, 10000));
            if messager_rst.is_err() {
                return;
            }
            let mut messager = messager_rst.unwrap();
            let _ = evt_sender1.send(WorkEvent::progress(
                task_id1,
                "Assistat summarizing current chat history",
            ));
            if let Ok(Some(usage)) = elogger!(
                messager
                    .memorize_task(task_id1, input_messages.clone())
                    .await
            ) {
                let _ = evt_sender1.send(WorkEvent::usage(task_id1, usage));
            }
            let _ = state_notifier1.send(0);
        });
        // 总结流程结束
        let _ = evt_sender.send(WorkEvent::stop(task_id1));
        log::debug!("Quitting start_task {task_id1} from {reason}");

        Ok(())
    }

    pub async fn chain_work(
        &self,
        task_id: Weak<Uuid>,
        init_messages: &Vec<ChatCompletionRequestMessage>,
        input_messages: &Vec<ChatCompletionRequestMessage>,
        auto_approved: &Vec<String>,
        tools: &Vec<ChatCompletionTool>,
    ) -> Result<(Vec<ChatCompletionRequestMessage>, FinishReason)> {
        let task_idv = *task_id
            .upgrade()
            .ok_or(anyhow!("task already quitted"))?
            .as_ref();
        let model_arc = self
            .model
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for chain_work"))?;
        let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let request = CreateChatCompletionRequestArgs::default()
            .model(model)
            .max_tokens(*MAX_TOKEN as u32)
            .messages(
                [init_messages, input_messages]
                    .into_iter()
                    .flatten()
                    .map(|v| v.clone())
                    .collect::<Vec<ChatCompletionRequestMessage>>(),
            )
            .tools(tools.clone())
            .build()?;
        drop(model_arc);

        let (toolcall_job_sender, toolcall_job_rcv) =
            tokio::sync::mpsc::unbounded_channel::<WorkRunnerEvent>();
        // let workspace1 = self.workspace.to_owned();
        // let lang1 = self.lang.clone();

        let handle = self.chain_work_runner(task_id.clone(), auto_approved, toolcall_job_rcv);
        // let finish_reason = self
        // .chain_http_work(task_id.clone(), task_idv, &toolcall_job_sender, &request)
        // .await?;
        let evt_sender = self
            .evt_sender
            .upgrade()
            .ok_or(anyhow!("evt_sender weak ptr upgrade failed for chain_work"))?;
        let _ = evt_sender.send(WorkEvent::Progress {
            tid: task_idv,
            progress: format!("Assistant thinking",),
        });
        let (mut finish_reason, assist_input) = self
            .chain_stream_work(
                task_id.clone(),
                toolcall_job_sender,
                &request,
                auto_approved,
            )
            .await?;
        // log::warn!("finish_reason {finish_reason:?}");
        let mut should_user_interact = false;
        if finish_reason.is_none() {
            // TODO 有必要的化添加
            // finish_reason = self
            //     .chain_http_work(task_id.clone(), &toolcall_job_sender, &request)
            //     .await?;
            if let Some(llm1) = self.llm.upgrade() {
                if let Ok(target) = llm1.who_to_speak(input_messages.clone()).await {
                    let _ = evt_sender.send(WorkEvent::Progress {
                        tid: task_idv,
                        progress: format!("Assistant halt, deciding whotospeak",),
                    });
                    should_user_interact = target != "model";
                }
            }
        }
        // drop(toolcall_job_sender);
        // 一次对话得到的toolcall不能超过5分钟
        let (type_, _reason, runner_responses) = tokio_any_lock!(handle, 300000)??;
        let mut my_messages = input_messages.clone();

        my_messages.extend(assist_input);
        my_messages.extend(runner_responses);

        if type_ < 0 || should_user_interact {
            finish_reason.replace(FinishReason::Stop);
        }
        Ok((
            my_messages,
            finish_reason.ok_or(anyhow!("Task finish reason not assigned"))?,
        ))
        // if let Some(FinishReason::ToolCalls) = finish_reason {
        // let tool_calls: Vec<ChatCompletionMessageToolCall> =
        //     toolcall_responses.iter().map(|tc| tc.0.clone()).collect();

        // let assistant_messages: ChatCompletionRequestMessage =
        //     ChatCompletionRequestAssistantMessageArgs::default()
        //         .tool_calls(tool_calls)
        //         .build()
        //         .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
        //         .unwrap()
        //         .into();

        // let tool_messages: Vec<ChatCompletionRequestMessage> = toolcall_responses
        //     .iter()
        //     .map(|tc| {
        //         ChatCompletionRequestToolMessageArgs::default()
        //             .content(tc.1.to_string())
        //             .tool_call_id(tc.0.id.clone())
        //             .build()
        //             .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
        //             .unwrap()
        //             .into()
        //     })
        //     .collect();

        // my_messages.push(assistant_messages);
        // my_messages.extend(tool_messages);
        // }
        // let messenger = self.messenger.clone();
        // let mut stream = OPENAI_CLIENT.chat().create_stream(request).await?;
        // Ok((
        //     my_messages,
        //     finish_reason.ok_or(anyhow!("Task finish reason not assigned"))?,
        // ))
    }

    pub fn chain_work_runner(
        &self,
        task_id: Weak<Uuid>,
        auto_approved: &Vec<String>,
        mut toolcall_job_rcv: tokio::sync::mpsc::UnboundedReceiver<WorkRunnerEvent>,
    ) -> tokio::task::JoinHandle<(i32, String, Vec<ChatCompletionRequestMessage>)> {
        let weak_evt_sndr = self.evt_sender.clone();
        let llm = self.llm.clone();
        let workspace0 = self.workspace.clone();
        let mirror_workspace0 = self.mirror_workspace.clone();
        let lang0 = self.lang.clone();
        let tools = self.tools.clone();
        let auto_approved = auto_approved.clone();
        tokio::task::spawn(async move {
            let mut tool_req_msg: Vec<ChatCompletionMessageToolCall> = vec![];
            let mut tool_res_msg: Vec<ChatCompletionRequestMessage> = vec![];
            let mut result_msg: Vec<ChatCompletionRequestMessage> = vec![];
            let mut followup_msg = vec![];
            let mut task_idv: Uuid = Uuid::nil();
            let (code, reason) = loop {
                {
                    let Some(tid) = task_id.upgrade() else {
                        break (-1, "Taskend".to_owned());
                    };
                    let task_id_inner = *tid.as_ref();
                    if task_id_inner != task_idv {
                        task_idv = task_id_inner;
                    }
                }
                let evt_sndr = if let Some(evt_sndr) = weak_evt_sndr.upgrade() {
                    evt_sndr
                } else {
                    break (-2, "EvtChannel disconnetec".to_owned());
                };
                let workspace = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                    w.clone()
                } else {
                    break (-2, "Preference dropped".to_owned());
                };
                let mirror_workspace = if let Ok(w) = tokio_read_lock!(mirror_workspace0, 10000) {
                    w.clone()
                } else {
                    break (-2, "Preference dropped".to_owned());
                };
                let lang = if let Ok(w) = tokio_read_lock!(lang0, 10000) {
                    w.clone()
                } else {
                    break (-2, "Preference dropped".to_owned());
                };
                // if task_id.upgrade().is_none() {
                //     break (-1, "Taskend".to_owned());
                // }
                match tokio_rcv_lock!(toolcall_job_rcv, *TOOKCALL_TIMEOUT) {
                    Ok(Some(WorkRunnerEvent::ToolCall(WorkRunnerToolCallEvent {
                        id,
                        tool_id,
                        tool_name,
                        tool_arg,
                        toolcall,
                        mut confirm,
                    }))) => {
                        // log::debug!("running {tool_name}");
                        if !auto_approved.contains(&tool_name) {
                            let _ = evt_sndr.send(WorkEvent::Progress {
                                tid: task_idv,
                                progress: format!(
                                    "Assistant plan to invoke <{tool_name}>, waiting for approval",
                                ),
                            });
                            if let Ok(Some(Some((type_, feedback)))) =
                                tokio_rcv_lock!(confirm, *CONFIRM_TIMEOUT)
                            {
                                tool_req_msg.push(toolcall.clone());
                                if type_ < 0 {
                                    if let Ok(s) = ChatCompletionRequestUserMessageArgs::default()
                                        .content(format!(
                                            "User dont allow tool with this reason: '{feedback}'"
                                        ))
                                        .build()
                                    {
                                        result_msg.push(s.into());
                                    }
                                    break (type_, feedback);
                                } else {
                                    let fb = feedback.trim();
                                    if fb != "" {
                                        if let Ok(s) =
                                            ChatCompletionRequestUserMessageArgs::default()
                                                .content(fb)
                                                .build()
                                        {
                                            followup_msg.push(s.into());
                                            break (type_, feedback);
                                        }
                                    }
                                }
                                // TODO type_ > 0 的时候，如何将type_注入到方法里
                            }
                        }
                        let _ = evt_sndr.send(WorkEvent::Progress {
                            tid: task_idv,
                            progress: format!("Assistant invoking <{tool_name}>",),
                        });
                        // 如果以mcp_开头，则为mcp工具
                        let tool_result = if tool_name.starts_with("mcp_") {
                            if let Some(tools) = tools.upgrade() {
                                tools
                                    .call_mcp_tool(Some(&tool_id), &tool_name, &tool_arg)
                                    .await
                                    .map(|v| serde_json::to_string(&v).unwrap_or("".to_owned()))
                                    .map(|v| ToolOutput::new(v, None))
                            } else {
                                Err(anyhow!("mcp model released"))
                            }
                        } else {
                            tokio_any_lock!(
                                call_fn(
                                    &task_id,
                                    &id,
                                    &tool_id,
                                    tool_name.as_str(),
                                    tool_arg.as_str(),
                                    &workspace,
                                    &mirror_workspace,
                                    &lang,
                                    &llm,
                                    &evt_sndr
                                ),
                                *TOOKCALL_TIMEOUT
                            )
                        };
                        match tool_result {
                            Ok(ToolOutput { output, commit }) => {
                                // log::debug!("running {tool_name} result {v}");
                                let mut builder = ChatCompletionRequestToolMessageArgs::default();
                                builder.content(output).tool_call_id(toolcall.id.clone());
                                if let Some(oid) = commit {
                                    builder.commit(oid);
                                }
                                if let Ok(s) = builder.build() {
                                    tool_res_msg.push(s.into());
                                }
                                tool_req_msg.push(toolcall);
                            }
                            Err(e) => {
                                let err = e.to_string();
                                break (-2, format!("Executing tool error {err}"));
                            }
                        }
                    }
                    Ok(Some(WorkRunnerEvent::AssistText(v))) => {
                        // 如果是执行工具中插入助手描述，则需要将积累的工具打包
                        if !tool_req_msg.is_empty() || !tool_res_msg.is_empty() {
                            let assistant_messages: ChatCompletionRequestMessage =
                                ChatCompletionRequestAssistantMessageArgs::default()
                                    .tool_calls(tool_req_msg.split_off(0))
                                    .build()
                                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
                                    .unwrap()
                                    .into();
                            result_msg.push(assistant_messages);
                            result_msg.append(&mut tool_res_msg);
                        }
                        if let Ok(s) = ChatCompletionRequestAssistantMessageArgs::default()
                            .content(v)
                            .build()
                        {
                            result_msg.push(s.into());
                        }
                    }
                    Ok(Some(_)) => {
                        break (-999, "system err".to_owned());
                    }
                    Ok(None) => {
                        break (0, "No more jobs to receive".to_owned());
                    }
                    Err(_) => {
                        break (-3, format!("Timeout routing tool"));
                    }
                }
            };
            if !tool_req_msg.is_empty() || !tool_res_msg.is_empty() {
                let assistant_messages: ChatCompletionRequestMessage =
                    ChatCompletionRequestAssistantMessageArgs::default()
                        .tool_calls(tool_req_msg.split_off(0))
                        .build()
                        .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
                        .unwrap()
                        .into();
                result_msg.push(assistant_messages);
                result_msg.append(&mut tool_res_msg);
            }
            if !followup_msg.is_empty() {
                result_msg.append(&mut followup_msg);
            }
            log::debug!("Quitting chain_work_pool {task_idv} from {reason:?}",);
            (code, reason, result_msg)
        })
    }

    pub async fn chain_stream_work(
        &self,
        task_id: Weak<Uuid>,
        toolcall_job_sender: tokio::sync::mpsc::UnboundedSender<WorkRunnerEvent>,
        request: &CreateChatCompletionRequest,
        auto_approved: &Vec<String>,
    ) -> Result<(Option<FinishReason>, Vec<ChatCompletionRequestMessage>)> {
        let mut stream = self
            .llm
            .upgrade()
            .ok_or(anyhow!("llm weak ptr upgrade failed for chain_stream_work"))?
            .chat_stream(request.clone())
            .await?;
        // let mut mark_timeout: Option<Instant> = None;
        let mut finish_reason = None;
        let mut stream_patience = 3;
        let mut assist_res_cache = String::new();
        let mut assist_inputs = vec![];
        let mut toolcall_cache: HashMap<(String, u32, u32), ChatCompletionMessageToolCall> =
            HashMap::new();
        let task_idv = *task_id
            .upgrade()
            .ok_or(anyhow!("Task not exist quitting chain_stream_work"))?
            .as_ref();
        'outer: loop {
            if task_id.upgrade().is_none() {
                return Err(anyhow!("Task {task_idv} abnormally end"));
            }
            if toolcall_job_sender.is_closed() {
                return Err(anyhow!("Task {task_idv} runner shutdown"));
            }
            let evt_sender = self.evt_sender.upgrade().ok_or(anyhow!(
                "evt_sender weak ptr upgrade failed for chain_stream_work"
            ))?;
            if let Some(result) = stream.next().await {
                if let Err(e) = &result {
                    let _ = evt_sender.send(WorkEvent::Error {
                        tid: task_idv,
                        reason: format!("{}", e.to_string()),
                        retrying: Some(true),
                    });
                    if stream_patience == 0 {
                        return Ok((None, assist_inputs));
                    }
                    stream = self
                        .llm
                        .upgrade()
                        .ok_or(anyhow!("llm weak ptr upgrade failed for chain_stream_work"))?
                        .chat_stream(request.clone())
                        .await?;
                    toolcall_cache.clear();
                    stream_patience -= 1;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                let response = result?;
                let id = response.id;
                // print_color(&format!("{response:?}"), THEME_MID);
                for chat_choice in response.choices {
                    if let Some(content_piece) = &chat_choice.delta.content {
                        if !content_piece.is_empty() {
                            assist_res_cache.push_str(content_piece);
                            // log::debug!(target:"debug", "assist_res_cache {assist_res_cache:?}");
                            let _ =
                                evt_sender.send(WorkEvent::content(task_idv, &id, content_piece));
                        }
                    }
                    if let Some(tool_calls) = chat_choice.delta.tool_calls {
                        for tool_call_chunk in tool_calls.into_iter() {
                            let key = (id.clone(), chat_choice.index, tool_call_chunk.index);
                            let tool_call_data = tool_call_chunk.clone();

                            let states_lock = &mut toolcall_cache;
                            //tokio_mutex_lock!(self.toolcall_cache, 10000)?;
                            let state = states_lock.entry(key.clone()).or_insert_with(|| {
                                ChatCompletionMessageToolCall {
                                    id: tool_call_data.id.clone().unwrap_or_default(),
                                    r#type: ChatCompletionToolType::Function,
                                    function: FunctionCall {
                                        name: tool_call_data
                                            .function
                                            .as_ref()
                                            .and_then(|f| f.name.clone())
                                            .unwrap_or_default(),
                                        arguments: tool_call_data
                                            .function
                                            .as_ref()
                                            .and_then(|f| f.arguments.clone())
                                            .unwrap_or_default(),
                                    },
                                }
                            });
                            if let Some(arguments) = tool_call_chunk
                                .function
                                .as_ref()
                                .and_then(|f| f.arguments.as_ref())
                            {
                                let _ = evt_sender.send(WorkEvent::toolcall(
                                    task_idv,
                                    &id,
                                    &state.id,
                                    &state.function.name,
                                    &arguments,
                                ));
                                state.function.arguments.push_str(arguments);
                            }
                            if states_lock.len() > 1 {
                                // if assist_res_cache.len() > 0 {
                                //     let _ = toolcall_job_sender.send(WorkRunnerEvent::AssistText(
                                //         assist_res_cache.split_off(0),
                                //     ));
                                // }
                                if !assist_res_cache.is_empty() {
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res_cache.split_off(0))
                                            .build()?
                                            .into(),
                                    );
                                }

                                if let Some(other_key) = states_lock
                                    .keys()
                                    .find(|v| v.0 != key.0 || v.1 != key.1 || v.2 != key.2)
                                    .map(|v| (v.0.clone(), v.1, v.2))
                                {
                                    if let Some(tool_call) = states_lock.remove(&other_key) {
                                        let id = other_key.0.as_str();
                                        let toolcall_id = tool_call.id.clone();
                                        let name = tool_call.function.name.clone();
                                        let args = tool_call.function.arguments.clone();
                                        let (confirm_sndr, confirm_rcvr) =
                                            tokio::sync::mpsc::channel(1);
                                        if !auto_approved.contains(&name) {
                                            let _ = evt_sender.send(WorkEvent::toolcall_confirm(
                                                task_idv,
                                                id,
                                                &toolcall_id,
                                                &name,
                                                &args,
                                                confirm_sndr,
                                            ));
                                        }

                                        let _ =
                                            toolcall_job_sender.send(WorkRunnerEvent::ToolCall(
                                                WorkRunnerToolCallEvent::new(
                                                    id.to_owned(),
                                                    toolcall_id,
                                                    name,
                                                    args,
                                                    tool_call,
                                                    confirm_rcvr,
                                                ),
                                            ));
                                    }
                                }
                            }
                        }
                    }
                    if let Some(finish_reason1) = &chat_choice.finish_reason {
                        finish_reason.replace(*finish_reason1);
                        // log::debug!("setting finish_reason {finish_reason:?}");
                        match finish_reason1 {
                            FinishReason::ToolCalls => {
                                // if assist_res_cache.len() > 0 {
                                //     let _ = toolcall_job_sender.send(WorkRunnerEvent::AssistText(
                                //         assist_res_cache.split_off(0),
                                //     ));
                                // }
                                if !assist_res_cache.is_empty() {
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res_cache.split_off(0))
                                            .build()?
                                            .into(),
                                    );
                                }
                                let states_lock = &mut toolcall_cache;
                                // tokio_mutex_lock!(self.toolcall_cache, 10000)?;
                                for k in states_lock
                                    .keys()
                                    .map(|v| (v.0.clone(), v.1, v.2))
                                    .collect::<Vec<(String, u32, u32)>>()
                                {
                                    if let Some(tool_call) = states_lock.remove(&k) {
                                        let id = k.0.as_str();
                                        let toolcall_id = tool_call.id.clone();
                                        let name = tool_call.function.name.clone();
                                        let args = tool_call.function.arguments.clone();
                                        let (confirm_sndr, confirm_rcvr) =
                                            tokio::sync::mpsc::channel(1);
                                        if !auto_approved.contains(&name) {
                                            let _ = evt_sender.send(WorkEvent::toolcall_confirm(
                                                task_idv,
                                                id,
                                                &toolcall_id,
                                                &name,
                                                &args,
                                                confirm_sndr,
                                            ));
                                        }
                                        let _ =
                                            toolcall_job_sender.send(WorkRunnerEvent::ToolCall(
                                                WorkRunnerToolCallEvent::new(
                                                    id.to_owned(),
                                                    toolcall_id,
                                                    name,
                                                    args,
                                                    tool_call,
                                                    confirm_rcvr,
                                                ),
                                            ));
                                        // let _ = toolcall_job_sender.send(None);
                                    }
                                }
                            }
                            FinishReason::Stop => {
                                if !assist_res_cache.is_empty() {
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res_cache.clone())
                                            .build()?
                                            .into(),
                                    );
                                    let _ = toolcall_job_sender.send(WorkRunnerEvent::AssistText(
                                        assist_res_cache.split_off(0),
                                    ));
                                }
                            }
                            _ => {}
                        }
                        break 'outer;
                    }
                }
            } else {
                break;
            }
        }
        Ok((finish_reason, assist_inputs))
    }

    pub async fn chain_http_work(
        &self,
        task_id: Weak<Uuid>,
        toolcall_job_sender: &tokio::sync::mpsc::UnboundedSender<WorkRunnerEvent>,
        request: &CreateChatCompletionRequest,
    ) -> Result<Option<FinishReason>> {
        let mut finish_reason = None;
        // let mut assist_res_cache = String::new();
        let task_idv = *task_id
            .upgrade()
            .ok_or(anyhow!("Task not exist quitting chain_http_work"))?
            .as_ref();
        for _ in 0..3 {
            if task_id.upgrade().is_none() {
                return Err(anyhow!("Task {task_idv} abnormally end"));
            }
            let evt_sender = self.evt_sender.upgrade().ok_or(anyhow!(
                "evt_sender weak ptr upgrade failed for chain_http_work"
            ))?;
            let response = match self
                .llm
                .upgrade()
                .ok_or(anyhow!("llm weak ptr upgrade failed for chain_http_work"))?
                .chat_request(request.clone())
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    let _ = evt_sender.send(WorkEvent::Error {
                        tid: task_idv,
                        reason: format!("{}", e.to_string()),
                        retrying: Some(true),
                    });
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            for choice in response.choices {
                if let Some(tool_calls) = &choice.message.tool_calls {
                    let id = response.id.as_str();
                    for tool_call in tool_calls {
                        let toolcall_id = tool_call.id.clone();
                        let name = tool_call.function.name.clone();
                        let args = tool_call.function.arguments.clone();
                        let _ = evt_sender.send(WorkEvent::toolcall(
                            task_idv,
                            &id,
                            &toolcall_id,
                            &name,
                            &args,
                        ));

                        let (confirm_sndr, confirm_rcvr) = tokio::sync::mpsc::channel(1);
                        // 一个通道的生产者和消费者分发给了前端后后端
                        let _ = evt_sender.send(WorkEvent::toolcall_confirm(
                            task_idv,
                            id,
                            &toolcall_id,
                            &name,
                            &args,
                            confirm_sndr,
                        ));
                        let _ = toolcall_job_sender.send(WorkRunnerEvent::ToolCall(
                            WorkRunnerToolCallEvent::new(
                                id.to_owned(),
                                toolcall_id,
                                name,
                                args,
                                tool_call.clone(),
                                confirm_rcvr,
                            ),
                        ));
                    }
                }
                if let Some(content) = &choice.message.content {
                    if !content.is_empty() {
                        let _ =
                            toolcall_job_sender.send(WorkRunnerEvent::AssistText(content.clone()));
                        let _ =
                            evt_sender.send(WorkEvent::content(task_idv, &response.id, content));
                    }
                }

                finish_reason = choice.finish_reason;
            }
            if let Some(_fin) = finish_reason {
                // if matches!(fin, FinishReason::Stop) {
                //     let _ = toolcall_job_sender
                //         .send(WorkRunnerEvent::AssistText(assist_res_cache.split_off(0)));
                // }
                return Ok(finish_reason);
            }
        }
        Err(anyhow!("task {task_idv} all retries failed"))
    }

    pub async fn set_target_state(&self, target: &Weak<Uuid>, state: i32) -> Result<()> {
        let targetv = target
            .upgrade()
            .map(|v| *v.as_ref())
            .ok_or(anyhow!("target dropped"))?;
        let mut states = tokio_write_lock!(self.states, 10000)?;
        match states.get_mut(&targetv) {
            Some(action_state) => {
                action_state.set_state(state).await?;
            }
            None => {
                let action_state = ActionState::new(target.clone());
                action_state.set_state(state).await?;
                states.insert(targetv, action_state);
            }
        }
        Ok(())
    }
    pub async fn get_target_state_notifier(&self, target: &Uuid) -> Result<watch::Sender<i32>> {
        let states = tokio_read_lock!(self.states, 10000)?;
        Ok(states
            .get(&target)
            .ok_or(anyhow!("no such target"))?
            .notifier
            .clone())
    }
    pub async fn flushing_memory(&self, target: Option<Uuid>) -> Result<()> {
        let states = tokio_write_lock!(self.states, 10000)?;
        match target {
            Some(t) => {
                let state = states.get(&t).unwrap();
                let statev = *state.notifier.borrow();
                let mut watcher = None;
                if statev != 0 {
                    watcher.replace(state.notifier.subscribe());
                }
                drop(states);
                if let Some(mut w) = watcher {
                    let _ = elogger!(tokio_any_lock!(w.changed(), 10000));
                }
            }
            None => {
                let mut watchers = vec![];
                for k in states.keys().into_iter().map(|v| *v) {
                    let state = states.get(&k).unwrap();
                    let statev = *state.notifier.borrow();
                    if statev != 0 {
                        let mut watcher = state.notifier.subscribe();
                        watcher.mark_unchanged();
                        watchers.push(watcher);
                    }
                }
                drop(states);
                let _ = elogger!(tokio_any_lock!(
                    join_all(watchers.iter_mut().map(|v| v.changed())),
                    10000
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ActionState {
    id: Weak<Uuid>,
    // state: Arc<Mutex<(i32, Instant)>>,
    // watcher: watch::Receiver<i32>,
    notifier: watch::Sender<i32>,
}
impl ActionState {
    pub fn new(id: Weak<Uuid>) -> Self {
        let init_state = -1;
        let (notifier, _watcher) = watch::channel(init_state);
        Self { id, notifier }
    }
    pub async fn set_state(&self, new_state: i32) -> Result<()> {
        let _ = self.notifier.send(new_state);
        Ok(())
    }
    pub fn get_notifier(&self) -> watch::Sender<i32> {
        self.notifier.clone()
    }
    pub fn get_watcher(&self) -> watch::Receiver<i32> {
        self.notifier.subscribe()
    }
}

#[derive(Debug)]
pub enum WorkRunnerEvent {
    ToolCall(WorkRunnerToolCallEvent),
    AssistText(String),
    ToolCallResponse(Vec<ChatCompletionRequestMessage>),
}

#[derive(Debug)]
pub struct WorkRunnerToolCallEvent {
    id: String,
    tool_id: String,
    tool_name: String,
    tool_arg: String,
    toolcall: ChatCompletionMessageToolCall,
    confirm: tokio::sync::mpsc::Receiver<Option<(i32, String)>>,
}

impl WorkRunnerToolCallEvent {
    pub fn new(
        id: String,
        tool_id: String,
        tool_name: String,
        tool_arg: String,
        toolcall: ChatCompletionMessageToolCall,
        confirm: tokio::sync::mpsc::Receiver<Option<(i32, String)>>,
    ) -> Self {
        Self {
            id,
            tool_id,
            tool_name,
            tool_arg,
            toolcall,
            confirm,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct MetaConfig {
    pub extra_body: MetaConfigExtraBody,
}

#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct MetaConfigExtraBody {
    #[serde(rename = "sessionId")]
    pub session_id: Option<String>,
    pub from: Option<String>,
    #[serde(rename = "projectName")]
    pub project_name: Option<String>,
    pub memorize: Option<bool>,
}

#[derive(Clone, Serialize, Debug)]
pub struct AgentTool {
    /// The name of the tool
    pub name: String,
    pub description: Option<String>,
    pub input_schema: serde_json::Value,
    pub output_schema: Option<serde_json::Value>,
    // auto_approve: bool,
    // disabled: bool,
}

impl AgentTool {
    pub fn new(
        name: &str,
        description: Option<String>,
        input_schema: serde_json::Value,
        output_schema: Option<serde_json::Value>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            description,
            input_schema,
            output_schema,
            // auto_approve: true,
            // disabled: false,
        }
    }
}

impl From<rmcp::model::Tool> for AgentTool {
    fn from(tool: rmcp::model::Tool) -> Self {
        let rmcp::model::Tool {
            name,
            description,
            input_schema,
            output_schema,
            ..
        } = tool;
        Self {
            name: name.to_string(),
            description: description.map(|v| v.to_string()),
            input_schema: serde_json::Value::Object(input_schema.as_ref().clone()),
            output_schema: output_schema.map(|v| serde_json::Value::Object(v.as_ref().clone())),
            // auto_approve: true,
            // disabled: false,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ToolState {
    name: String,
    auto_approve: Option<bool>,
    disabled: Option<bool>,
}
impl ToolState {
    pub fn new(name: &str, auto_approve: Option<bool>, disabled: Option<bool>) -> Self {
        Self {
            name: name.to_owned(),
            auto_approve,
            disabled,
        }
    }
}
impl PartialEq for ToolState {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
    fn ne(&self, other: &Self) -> bool {
        self.name != other.name
    }
}
impl Hash for ToolState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}
impl Eq for ToolState {}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct PredefinePrompt {
    pub role: String,
    pub prompt: String,
}

#[derive(Clone, Debug)]
pub struct AgentPreference {
    // pub model: String,
    // #[serde(skip)]
    // api_id实际上就是sid，但是不和sid的原子锁流程一致，所以这里用别名表示
    pub api_id: Arc<RwLock<Uuid>>,
    pub workspace: Arc<RwLock<String>>,
    pub mirror_workspace: Arc<RwLock<String>>,
    pub lang: Arc<RwLock<Option<String>>>,
    pub model: Arc<RwLock<String>>,
    pub prompts: Vec<PredefinePrompt>,
    pub disabled: HashMap<String, bool>,
    pub auto_approve: HashMap<String, bool>,
    // #[serde(skip)]
    preference: String,
}
impl AgentPreference {
    pub fn new(
        sid: Uuid,
        workspace: &str,
        language: &Option<String>,
        preference: &str,
    ) -> Result<Self> {
        let preference_buf = PathBuf::from(preference);
        if std::fs::exists(&preference).unwrap_or(false) {
            let mut f = std::fs::File::open(preference)?;
            let mut data = vec![];
            f.read_to_end(&mut data)?;
            if let Ok(me) = serde_yaml::from_slice::<Self>(&data) {
                return Ok(Self {
                    preference: preference.to_owned(),
                    ..me
                });
            }
        }
        // 判断目录
        if let Some(p) = preference_buf.parent() {
            if !p.exists() {
                std::fs::create_dir_all(p)?;
            }
        }
        std::fs::File::create(preference_buf)?;
        let model = Arc::new(RwLock::new(OPENAI_MODEL.clone()));
        let workspace1 = Arc::new(RwLock::new(workspace.to_owned()));
        let sid1 = Arc::new(RwLock::new(sid));
        Ok(Self {
            sid: sid1,
            workspace: workspace1.clone(),
            mirror_workspace: workspace1,
            lang: Arc::new(RwLock::new(language.as_ref().map(|v| v.to_owned()))),
            model,
            prompts: vec![],
            disabled: HashMap::new(),
            auto_approve: HashMap::new(),
            preference: preference.to_owned(),
        })
    }
    pub async fn setup_predefined_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        self.prompts = prompts.clone();
        let _ = elogger!(self.dump().await);
    }
    pub async fn toggle_auto_approval_tools(&mut self, approve: bool, tools: &Vec<String>) {
        for tool in tools {
            if let Some(v) = self.auto_approve.get_mut(tool) {
                *v = approve;
            } else {
                self.auto_approve.insert(tool.to_owned(), approve);
            }
        }
        let _ = elogger!(self.dump().await);
    }
    pub async fn toggle_disable_tools(&mut self, disable: bool, tools: &Vec<String>) {
        for tool in tools {
            if let Some(v) = self.disabled.get_mut(tool) {
                *v = disable;
            } else {
                self.disabled.insert(tool.to_owned(), disable);
            }
        }
        let _ = elogger!(self.dump().await);
    }
    pub async fn set_sid(&self, sid: Uuid) {
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.sid, 10000)) {
            *m = sid;
        }
        let _ = elogger!(self.dump().await);
    }
    pub async fn set_model(&self, model: &str) {
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.model, 10000)) {
            *m = model.to_owned();
        }
        let _ = elogger!(self.dump().await);
    }
    /// 将对方的字符串原子锁设置到preference上
    pub async fn set_mirror(&mut self, mirror_workspace: Arc<RwLock<String>>) {
        self.mirror_workspace = mirror_workspace;
        // if let Ok(mut m) = elogger!(tokio_write_lock!(self.mirror_workspace, 10000)) {
        //     if *m != *mirror_workspace {
        //         *m = mirror_workspace.to_owned();
        //     }
        // }
        let _ = elogger!(self.dump().await);
    }
    pub async fn dump(&self) -> Result<()> {
        // if self.preference.is_none() {
        //     return Err(anyhow!("preference file is not initialized"));
        // }
        let data = serde_yaml::to_string(&self)?;
        let preference = self.preference.clone();
        // dump io操作异步，防止状态锁死锁
        tokio::task::spawn(async move {
            let preference_buf = std::path::Path::new(&preference);
            if !std::fs::exists(&preference).unwrap_or(false) {
                // 判断目录
                if let Some(p) = preference_buf.parent() {
                    if !p.exists() {
                        let _ = std::fs::create_dir_all(p);
                    }
                }
            }
            if let Ok(mut f) = std::fs::File::create(&preference) {
                let _ = f.write_all(data.as_bytes());
            }
        });
        Ok(())
    }
}
impl Serialize for AgentPreference {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("AgentPreference", 7)?;
        s.serialize_field(
            "workspace",
            &self
                .workspace
                .try_read()
                .map(|v| v.clone())
                .unwrap_or("".to_owned()),
        )?;
        s.serialize_field(
            "mirror_workspace",
            &self
                .mirror_workspace
                .try_read()
                .map(|v| v.clone())
                .unwrap_or("".to_owned()),
        )?;
        s.serialize_field(
            "lang",
            &self.lang.try_read().map(|v| v.clone()).unwrap_or(None),
        )?;
        s.serialize_field(
            "model",
            &self
                .model
                .try_read()
                .map(|v| v.clone())
                .unwrap_or("".to_owned()),
        )?;
        s.serialize_field("prompts", &self.prompts)?;
        s.serialize_field("disabled", &self.disabled)?;
        s.serialize_field("auto_approve", &self.auto_approve)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for AgentPreference {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct AgentPreferenceVisitor;

        impl<'de> Visitor<'de> for AgentPreferenceVisitor {
            type Value = AgentPreference;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a map representing a AgentPreference")
            }
            // 处理 Map 类型的反序列化
            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut workspace = None;
                let mut mirror_workspace = None;
                let mut lang = None;
                let mut model = None;
                let mut prompts = None;
                let mut disabled = None;
                let mut auto_approve = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "workspace" => {
                            if let Ok(v) = map.next_value::<String>() {
                                workspace.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        "mirror_workspace" => {
                            if let Ok(v) = map.next_value::<String>() {
                                mirror_workspace.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        "lang" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                lang.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        "model" => {
                            if let Ok(v) = map.next_value::<String>() {
                                model.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        "prompts" => {
                            if let Ok(v) = map.next_value::<Vec<PredefinePrompt>>() {
                                prompts.replace(v);
                            }
                        }
                        "disabled" => {
                            if let Ok(v) = map.next_value::<HashMap<String, bool>>() {
                                disabled.replace(v);
                            }
                        }
                        "auto_approve" => {
                            if let Ok(v) = map.next_value::<HashMap<String, bool>>() {
                                auto_approve.replace(v);
                            }
                        }
                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &[
                                    "workspace",
                                    "mirror_workspace",
                                    "lang",
                                    "model",
                                    "prompts",
                                    "disabled",
                                    "auto_approve",
                                ],
                            ));
                        }
                    };
                }
                Ok(AgentPreference {
                    workspace: workspace.ok_or(serde::de::Error::missing_field("workspace"))?,
                    mirror_workspace: mirror_workspace
                        .ok_or(serde::de::Error::missing_field("mirror_workspace"))?,
                    lang: lang.ok_or(serde::de::Error::missing_field("lang"))?,
                    model: model.ok_or(serde::de::Error::missing_field("model"))?,
                    prompts: prompts.ok_or(serde::de::Error::missing_field("prompts"))?,
                    disabled: disabled.ok_or(serde::de::Error::missing_field("disabled"))?,
                    auto_approve: auto_approve
                        .ok_or(serde::de::Error::missing_field("auto_approve"))?,
                    preference: String::new(),
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(AgentPreferenceVisitor)
    }
}

/// 记忆库中的条目
#[derive(Clone)]
pub struct MemoryItem {
    pub sid: Uuid,
    pub tid: Uuid,
    pub tool_id: Option<String>,
    pub commit: Option<String>,
    pub content: Option<MemoryItemContent>,
}
impl Serialize for MemoryItem {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("MemoryItem", 6)?;
        s.serialize_field("sid", &self.sid.to_string())?;
        s.serialize_field("tid", &self.tid.to_string())?;
        s.serialize_field("tool_id", &self.tool_id)?;
        // s.serialize_field("rid", &self.rid.as_ref().map(|v| v.to_string()))?;
        // s.serialize_field("tlid", &self.tool_id.as_ref().map(|v| v.to_string()))?;
        s.serialize_field("commit", &self.commit)?;
        s.serialize_field("content", &self.content)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for MemoryItem {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct MemoryItemVisitor;

        impl<'de> Visitor<'de> for MemoryItemVisitor {
            type Value = MemoryItem;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a map representing a MemoryItem")
            }
            // 处理 Map 类型的反序列化
            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut sid = None;
                let mut tid = None;
                // let mut rid = None;
                let mut tool_id = None;
                let mut commit = None;
                let mut content = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "sid" => {
                            if let Ok(v) = map.next_value::<String>() {
                                sid = Uuid::from_str(&v).ok();
                            }
                        }
                        "tid" => {
                            if let Ok(v) = map.next_value::<String>() {
                                tid = Uuid::from_str(&v).ok();
                            }
                        }
                        "tool_id" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                tool_id = v;
                            }
                        }
                        "commit" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                commit = v;
                            }
                        }
                        "content" => {
                            if let Ok(v) = map.next_value::<Option<MemoryItemContent>>() {
                                content = v;
                            }
                        }
                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["sid", "tid", "rid", "tlid", "commit", "content"],
                            ));
                        }
                    };
                }
                Ok(MemoryItem {
                    sid: sid.ok_or(serde::de::Error::missing_field("sid"))?,
                    tid: tid.ok_or(serde::de::Error::missing_field("tid"))?,
                    // rid,
                    tool_id,
                    commit,
                    content,
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(MemoryItemVisitor)
    }
}

/// 记忆库中的条目内容
#[derive(Serialize, Deserialize, Clone)]
pub enum MemoryItemContent {
    UserInput(String),
    UserMerge(String),
    AssistOutput(String),
    ToolInput { name: String, param: String },
    ToolOutput(String),
    Summary(String),
}

#[async_trait]
pub trait MessageOwner: Sync + Send {
    async fn reconfig(
        &mut self,
        sid: Option<Uuid>,
        workspace: &Option<String>,
        lang: &Option<String>,
        reset: bool,
    ) -> Result<()>;
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>);
    fn get_prompts(&self) -> Vec<PredefinePrompt>;
    // fn get_workspace(&self) -> Arc<RwLock<String>>;
    fn get_mirror_workspace(&self) -> Arc<RwLock<String>>;
    async fn get_workspace(&self) -> Result<String>;
    async fn generate_context_message(&mut self) -> Result<Vec<ChatCompletionRequestMessage>>;
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        mut chat_history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<Option<CompletionUsage>>;
    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>>;
    // async fn relocate_memory(&mut self, tid: Uuid, commit: String, text: String) -> Result<()>;
}
#[test]
fn test_option_str() {
    let a = Some("1".to_owned()) != None;
    println!("a {a}");
}
