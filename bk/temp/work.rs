//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    messager::{simple::SimpleMessageManager, strict::GitMessageManager},
    prompt::{
        CorrectedParam, SUMMARY_PROMPT, SYSTEM_PROMPT, WHO_TO_SPEAK, get_error_prompt,
        get_param_correction_prompt, get_summary_prompt, get_unescape_prompt,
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
    utils::{
        ICON_ASSITANT, ICON_ERROR, ICON_TOOLCALL, UserAgentWorkspace, UserFilePart, UserFiles,
    },
};
use anyhow::{Result, anyhow};
use async_openai::{
    config::OpenAIConfig,
    types::{
        ChatCompletionMessageToolCall, ChatCompletionRequestAssistantMessage,
        ChatCompletionRequestAssistantMessageArgs, ChatCompletionRequestAssistantMessageContent,
        ChatCompletionRequestDeveloperMessageArgs, ChatCompletionRequestMessage,
        ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestToolMessageArgs,
        ChatCompletionRequestUserMessageArgs, ChatCompletionResponseStream, ChatCompletionTool,
        ChatCompletionToolArgs, ChatCompletionToolType, CompletionUsage,
        CreateChatCompletionRequest, CreateChatCompletionRequestArgs, CreateChatCompletionResponse,
        FinishReason, FunctionCall, FunctionObjectArgs,
    },
};
use async_trait::async_trait;
use chrono::{Local, NaiveDateTime};
use common::{
    elogger, tokio_any_lock, tokio_rcv_lock, tokio_read_lock, tokio_write_lock,
    utils::{
        CONFIRM_TIMEOUT, GITSTORE, LLM_CONTINUATION, MAX_TOKEN, MCP_CONFIG, MEMSTORE,
        OPENAI_API_KEY, OPENAI_BASE_URL, OPENAI_MODEL, PLAN_MODEL, PREFERENCE, ROAMING,
        TOOKCALL_TIMEOUT,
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
use std::{any::Any, str::FromStr};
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
    /// 停止事件
    Stop(Uuid), // tid
    /// 内容事件
    Content {
        tid: Uuid,
        id: String,
        content: String,
    },
    /// 工具链事件
    Toolcall {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        toolcall_name: String,
        toolcall_arg: String,
        eof: Option<bool>,
    },
    /// 工具链确认事件
    ToolcallConfirm {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        toolcall_name: String,
        toolcall_arg: String,
        // #[serde(skip)]
        toolcall_response: tokio::sync::mpsc::Sender<Option<(i32, String)>>,
    },
    /// 工具链输出事件
    ToolcallOutput {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        output: String,
    },
    /// 工具链系统输出
    ToolcallProcess {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        process: String,
    },
    /// 工具链结束事件
    ToolcallEnd {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        output: String,
        commit: Option<String>,
    },
    /// 工具链错误事件
    ToolcallError {
        tid: Uuid,
        id: String,
        toolcall_id: String,
        error: String,
    },
    /// llm 的 usage
    Usage { tid: Uuid, usage: CompletionUsage },
    /// 系统错误
    Error {
        tid: Uuid,
        reason: String,
        retrying: Option<bool>,
    },
    /// 进度
    Progress { tid: Uuid, progress: String },
    /// 上传
    Uploaded {
        sid: Option<Uuid>,
        user_files: UserFiles,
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
        eof: Option<bool>,
    ) -> Self {
        Self::Toolcall {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            toolcall_name: toolcall_name.to_owned(),
            toolcall_arg: toolcall_arg.to_owned(),
            eof,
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
    pub fn toolcall_process(tid: Uuid, id: &str, toolcall_id: &str, output: &str) -> Self {
        Self::ToolcallProcess {
            tid,
            id: id.to_owned(),
            toolcall_id: toolcall_id.to_owned(),
            process: output.to_owned(),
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
    pub fn uploaded(sid: Option<Uuid>, user_files: UserFiles) -> Self {
        Self::Uploaded { sid, user_files }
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
    pub preference: AgentPreference,
    // 智能体多对多广播模式消息通道
    pub evt_sender: tokio::sync::broadcast::Sender<WorkEvent>,
    // 用户输入历史记录，最多10条
    // user_inputs: Vec<String>,
    // user_inputs_store: String,
}

impl WorkManager {
    pub async fn new(
        sid: &Option<Uuid>,
        workspace: &str,
        language: &Option<String>,
        mode: i32,
        client_config: &HashMap<String, String>,
        mut metadata: Option<MetaConfig>,
        mcp_config: &Option<String>,
    ) -> Result<(Self, Arc<Uuid>)> {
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
        let is_simple_mode = mode == 0;
        let user_agent_workspace = UserAgentWorkspace::new(&workspace, !is_simple_mode)?;
        // 大模型服务一侧meta需要sid，所以这里预先注入一个指针
        let meta_session_id = if let Some(m) = &mut metadata {
            let meta_session_id = Arc::new(RwLock::new(None));
            m.extra_body.sid.replace(meta_session_id.clone());
            meta_session_id
        } else {
            let (meta, meta_session_id) = MetaConfig::default();
            metadata.replace(meta);
            meta_session_id
        };
        // 生成agent工作管理器消息通道
        let (evt_sender, _) = tokio::sync::broadcast::channel(100);
        // 生成配置寄存器
        let preference = AgentPreference::new(
            user_agent_workspace,
            language,
            preference_path.to_str().unwrap_or(""),
        )
        .await?;
        // 生成工具链管理器
        let tool = Arc::new(WorkToolManager::new(mcp_config));
        // 生成大模型管理器
        let llm =
            Arc::new(WorkLLMManager::new(&preference.model, client_config, metadata, &tool).await?);
        // 根据不同模式生成消息管理器
        let (messager, sid_strong): (Arc<RwLock<dyn MessageOwner>>, _) = if is_simple_mode {
            let (owner, sid_strong) =
                SimpleMessageManager::new(sid, &preference.workspace, &preference.lang, &llm)
                    .await?;
            (Arc::new(RwLock::new(owner)), sid_strong)
        } else {
            let (owner, sid_strong) =
                GitMessageManager::new(sid, &preference.workspace, &preference.lang, &llm).await?;
            (Arc::new(RwLock::new(owner)), sid_strong)
        };
        // 定位到preference上，将一个弱指针替换掉原来的sid
        tokio_write_lock!(meta_session_id, 10000)?.replace(Arc::downgrade(&sid_strong));
        // 生成工作流管理器
        let action = ActionManager::new(
            &preference.workspace,
            &preference.lang,
            &messager,
            &llm,
            &tool,
            &evt_sender,
        );
        // 生成agent实例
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
        // 将preference上的数据load到agent实例中
        me.sync_preference().await;
        Ok((me, sid_strong))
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
        // sid: &Option<String>,
        workspace: &Option<String>,
        lang: &Option<String>,
        model: &Option<String>,
        reset: bool,
    ) -> Result<()> {
        // let sid_uuid = sid.as_ref().map(|v| Uuid::from_str(v).ok()).unwrap_or(None);
        if workspace.is_some() || reset {
            if let Ok(mut m) = tokio_write_lock!(self.messager, 10000) {
                m.reset().await?;
                // if workspace.is_some() {
                //     // 假如是gitmessager则需要替换
                //     self.preference.set_mirror(m.get_mirror_workspace()).await;
                // }
            }
        }
        if let Some(m) = workspace {
            self.preference.set_workspace(m).await;
        }
        self.preference.set_lang(lang).await;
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
    pub async fn get_user_workspace(&self) -> Option<String> {
        let mut result = None;
        if let Ok(m) = tokio_read_lock!(self.preference.workspace, 10000) {
            result.replace(m.get_user_workspace());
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
    pub async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles> {
        tokio_read_lock!(self.messager, 10000)?
            .sync_file_to_workspace(files)
            .await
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
    pub fn get_inner_tool(&self, tool_name: &str) -> Option<AgentTool> {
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
    pub model: Weak<RwLock<String>>,
    pub stream_client: async_openai::Client<OpenAIConfig>,
    pub client: async_openai::Client<OpenAIConfig>,
    // 最初的client_config，不会随着reconfig变化而变化
    pub client_config: HashMap<String, String>,
    pub metadata: Option<MetaConfig>,
    tools: Weak<WorkToolManager>,
}
impl WorkLLMManager {
    pub async fn new(
        // sid: &Arc<RwLock<Uuid>>,
        model: &Arc<RwLock<String>>,
        client_config: &HashMap<String, String>,
        metadata: Option<MetaConfig>,
        tools: &Arc<WorkToolManager>,
    ) -> Result<Self> {
        let mut client = async_openai::Client::with_config(
            OpenAIConfig::new()
                .with_api_key(&*OPENAI_API_KEY)
                .with_api_base(&*OPENAI_BASE_URL),
        );
        let mut stream_client = client.clone();
        // let aid = tokio_read_lock!(sid, 10000)?.to_string();
        // 远程llm需要添加的agent标识
        // client_config.insert("sessionId".to_owned(), format!("mcp-{aid}"));
        let http_client = Self::build_client(client_config, false)?;
        let stream_http_client = Self::build_client(client_config, true)?;
        client = client.with_http_client(http_client);
        stream_client = stream_client.with_http_client(stream_http_client);
        Ok(Self {
            model: Arc::downgrade(model),
            client_config: client_config.clone(),
            client,
            stream_client,
            metadata,
            tools: Arc::downgrade(tools),
        })
    }

    pub fn build_client(
        http_header: &HashMap<String, String>,
        stream: bool,
    ) -> Result<reqwest::Client> {
        let http_client_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(3600))
            .danger_accept_invalid_certs(true);
        let mut headers = reqwest::header::HeaderMap::new();
        for (k, v) in http_header {
            let auth_value = reqwest::header::HeaderValue::from_bytes(v.as_bytes())?;
            let auth_key = reqwest::header::HeaderName::from_bytes(k.as_bytes())?;
            headers.insert(auth_key, auth_value);
        }
        if !stream {
            let accept_key = reqwest::header::HeaderName::from_str("accept")?;
            let accept_value = reqwest::header::HeaderValue::from_str("application/json")?;
            headers.insert(accept_key, accept_value);
        }
        let http_client = http_client_builder.default_headers(headers).build()?;
        // #[cfg(feature = "tracking")]
        // if stream {
        //     let http_client = reqwest_middleware::ClientBuilder::new(http_client)
        //         .with(LoggingMiddleware)
        //         .build();
        // } else {
        // }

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
        // tokio_read_lock!(self.client, 10000)?
        self.stream_client
            .chat()
            .create_stream(request)
            .await
            .map_err(anyhow::Error::from)
    }
    pub async fn chat_request(
        &self,
        request: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse> {
        // tokio_read_lock!(self.client, 10000)?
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
        // 关键字检查
        if let Some(ChatCompletionRequestMessage::Assistant(
            ChatCompletionRequestAssistantMessage {
                content: Some(ChatCompletionRequestAssistantMessageContent::Text(text)),
                ..
            },
        )) = history.last()
        {
            if should_model_continue(text) {
                return Ok("model".to_owned());
            }
        }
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
        // let model = tokio_read_lock!(model_arc, 10000)?.clone();
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        request_arg
            .max_tokens(32768u32)
            // .model(&model)
            // .model("BOE-Coder")
            // .model("/GLM4")
            .model(&*PLAN_MODEL)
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
    // pub async fn check_list(
    //     &self,
    //     // init_message: &Vec<ChatCompletionRequestMessage>,
    //     chat_message: &Vec<ChatCompletionRequestMessage>,
    // ) -> Result<Vec<TodoWriteParamItem>> {
    //     let mut history = chat_message.clone();
    //     // history.extend_from_slice(chat_message);
    //     history.push(
    //         ChatCompletionRequestUserMessageArgs::default()
    //             .content(CHECK_LIST)
    //             .build()?
    //             .into(),
    //     );
    //     let model_arc = self
    //         .model
    //         .upgrade()
    //         .ok_or(anyhow!("model weak ptr upgrade failed for who_to_speak"))?;

    //     let agent_tool = self
    //         .tools
    //         .upgrade()
    //         .ok_or(anyhow!("messager weak ptr upgrade failed for start"))?
    //         .get_inner_tool("todo_write")
    //         .ok_or(anyhow!("no todo_write tool"))?;
    //     let mut foa = FunctionObjectArgs::default();
    //     foa.name(agent_tool.name.clone());
    //     if let Some(des) = &agent_tool.description {
    //         foa.description(des);
    //     }
    //     let fo = foa.parameters(agent_tool.input_schema.clone()).build()?;
    //     let foa = ChatCompletionToolArgs::default()
    //         .r#type(ChatCompletionToolType::Function)
    //         .function(fo)
    //         .build()?;

    //     let mut request_arg = CreateChatCompletionRequestArgs::default();
    //     request_arg
    //         .max_tokens(32768u32)
    //         // .model(&model)
    //         // .model("BOE-Coder")
    //         // .model("/GLM4")
    //         .model(&*PLAN_MODEL)
    //         .tools(vec![foa])
    //         .messages(history);
    //     drop(model_arc);
    //     if let Some(m) = self.get_meta() {
    //         request_arg.metadata(m);
    //     }
    //     let request = request_arg.build()?;
    //     let response = self.chat_request(request).await?;
    //     for chat_choice in &response.choices {
    //         if let Some(tool_calls) = &chat_choice.message.tool_calls {
    //             if let Some(v) = tool_calls
    //                 .into_iter()
    //                 .find(|v| v.function.name == agent_tool.name)
    //             {
    //                 if let Ok(param) = json5::from_str::<TodoWriteParam>(&v.function.arguments) {
    //                     return Ok(param.todos);
    //                 }
    //             }
    //         } else {
    //             #[allow(deprecated)]
    //             if let Some(function_call) = &chat_choice.message.function_call {
    //                 if function_call.name == agent_tool.name {
    //                     if let Ok(param) =
    //                         json5::from_str::<TodoWriteParam>(&function_call.arguments)
    //                     {
    //                         return Ok(param.todos);
    //                     }
    //                 }
    //             }
    //         }
    //     }
    //     Ok(vec![])
    // }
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

    // async fn rebuild_client(&self) -> Result<()> {
    //     let client = async_openai::Client::with_config(
    //         OpenAIConfig::new()
    //             .with_api_key(&*OPENAI_API_KEY)
    //             .with_api_base(&*OPENAI_BASE_URL),
    //     );
    //     let http_client_builder = reqwest::Client::builder()
    //         .timeout(Duration::from_secs(3600))
    //         .danger_accept_invalid_certs(true);

    //     let aid = {
    //         let aid = self.aid.upgrade().ok_or(anyhow!("aid dropped"))?;
    //         tokio_read_lock!(aid, 10000)?.to_string()
    //     };
    //     // 远程llm需要添加的agent标识
    //     let mut client_config = self.client_config.clone();
    //     client_config.insert("sessionId".to_owned(), format!("mcp-{aid}"));
    //     let http_client = Self::build_client(http_client_builder, client_config)?;
    //     if let Ok(mut c) = tokio_write_lock!(self.client, 10000) {
    //         *c = client.with_http_client(http_client);
    //     }
    //     Ok(())
    // }
}

#[derive(Clone)]
pub struct ActionManager {
    // aid: Arc<RwLock<Uuid>>,
    workspace: Arc<RwLock<UserAgentWorkspace>>,
    lang: Arc<RwLock<Option<String>>>,
    model: Weak<RwLock<String>>,

    evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
    messager: Weak<RwLock<dyn MessageOwner>>,
    llm: Weak<WorkLLMManager>,
    tools: Weak<WorkToolManager>,

    // 工作流状态状态监视，用于异常比如强制关闭/插话/新建任务时，对memory磁盘文件的同步性保护
    states: Arc<RwLock<HashMap<Uuid, ActionState>>>,
}
impl ActionManager {
    pub fn new(
        // aid: &Arc<RwLock<Uuid>>,
        workspace: &Arc<RwLock<UserAgentWorkspace>>,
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
            // aid: aid.clone(),
            workspace: workspace.clone(),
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
                    } else if FinishReason::Length == flag {
                        break "stop".to_owned();
                        // let strong_messager = self.messager.upgrade().ok_or(anyhow!(
                        //     "messager weak ptr upgrade failed for start summary"
                        // ))?;
                        // let evt_sender = self
                        //     .evt_sender
                        //     .upgrade()
                        //     .ok_or(anyhow!("evt_sender weak ptr upgrade failed for start"))?;
                        // if let Ok(mut messager) = elogger!(tokio_write_lock!(strong_messager, 10000)) {
                        //     let _ = evt_sender.send(WorkEvent::progress(
                        //         task_id1,
                        //         "Assistat summarizing current chat history",
                        //     ));
                        //     if let Ok(Some(usage)) = elogger!(
                        //         messager
                        //             .memorize_task(task_id1, input_messages.clone())
                        //             .await
                        //     ) {
                        //         let _ = evt_sender.send(WorkEvent::usage(task_id1, usage));
                        //     }
                        // }
                    }
                }
                Err(e) => {
                    let error = e.to_string();
                    log::debug!(target:"debug","{ICON_ERROR} error: {error}, retrying");
                    // let err_message = ChatCompletionRequestUserMessageArgs::default()
                    //     .content(get_error_prompt(&error))
                    //     .build()?
                    //     .into();
                    let err_message = ChatCompletionRequestDeveloperMessageArgs::default()
                        .content(get_error_prompt(&error))
                        .build()?
                        .into();
                    // let err_message = developer_msg.build()?.into();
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
        // let state_notifier1 = state_notifier.clone();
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
            let _ = state_notifier.send(0);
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
        let mut default_request_arg = CreateChatCompletionRequestArgs::default();
        let request_arg = default_request_arg
            .model(model)
            .max_tokens(*MAX_TOKEN as u32)
            .messages(
                [init_messages, input_messages]
                    .into_iter()
                    .flatten()
                    .map(|v| v.clone())
                    .collect::<Vec<ChatCompletionRequestMessage>>(),
            )
            .tools(tools.clone());
        if let Some(llm1) = self.llm.upgrade() {
            if let Some(m) = llm1.get_meta() {
                request_arg.metadata(m);
            }
        }
        let request = request_arg.build()?;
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
        log::warn!("stream finish_reason {finish_reason:?} assist_input {assist_input:?}");
        // let mut should_user_interact = false;
        // drop(toolcall_job_sender);
        // 一次对话得到的toolcall不能超过5分钟
        let (type_, _reason, runner_responses) = tokio_any_lock!(handle, 300000)??;
        let mut my_messages = input_messages.clone();
        log::warn!("runner_responses {runner_responses:?} type_ {type_} ");
        my_messages.extend_from_slice(&assist_input);
        my_messages.extend_from_slice(&runner_responses);

        // 存疑的情况,如果stop但是没有任何工具调用,则视为存疑
        // let suspicious_stop = finish_reason
        //     .as_ref()
        //     .map(|v| {
        //         let mut result = false;
        //         if matches!(v, FinishReason::Stop) {
        //             result = assist_input
        //                 .iter()
        //                 .any(|s| matches!(s, ChatCompletionRequestMessage::Assistant(_)))
        //                 && runner_responses.is_empty();
        //         }
        //         result
        //     })
        //     .unwrap_or(true);

        // // {
        // //     if let Some(llm1) = self.llm.upgrade() {
        // //         if let Ok(todos) = llm1.check_list(&my_messages).await {
        // //             log::debug!("todos {:#?}", serde_json::to_string_pretty(&todos));
        // //         }
        // //     }
        // // }
        // // 如果是存疑状态，但task还存在，则尝试调用plan model检测whotospeak
        // if suspicious_stop && task_id.upgrade().is_some() {
        //     // TODO 有必要的化添加
        //     // finish_reason = self
        //     //     .chain_http_work(task_id.clone(), &toolcall_job_sender, &request)
        //     //     .await?;
        //     if let Some(llm1) = self.llm.upgrade() {
        //         if let Ok(target) = llm1.who_to_speak(my_messages.clone()).await {
        //             let _ = evt_sender.send(WorkEvent::Progress {
        //                 tid: task_idv,
        //                 progress: format!("Assistant halt, deciding whotospeak",),
        //             });
        //             should_user_interact = target != "model";
        //         }
        //     }
        // }
        // 如果有错误，或者whotospeak为非model(user)，则finishreason定死为停止
        // 如果没有错误，并且whotospeak为model，并且大模型返回的状态为stop，则强制改为toolcall，如此继续流程
        // 如果finish reason为length，则透传上层启动压缩token流程
        if type_ <= 0 {
            finish_reason.replace(FinishReason::Stop);
        } else if matches!(finish_reason, Some(FinishReason::Stop)) {
            finish_reason.replace(FinishReason::ToolCalls);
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
        // let workspace0 = self.workspace.clone();
        let workspace0 = self.workspace.clone();
        let lang0 = self.lang.clone();
        let tools = self.tools.clone();
        let auto_approved = auto_approved.clone();
        let messager = self.messager.clone();
        tokio::task::spawn(async move {
            let mut tool_req_msg: Vec<ChatCompletionMessageToolCall> = vec![];
            let mut tool_res_msg: Vec<ChatCompletionRequestMessage> = vec![];
            let mut result_msg: Vec<ChatCompletionRequestMessage> = vec![];
            let mut followup_msg = vec![];
            let mut task_idv: Uuid = Uuid::nil();
            let mut should_stop = false;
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
                    break (-2, "EvtChannel disconnected".to_owned());
                };
                // let workspace = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                //     w.clone()
                // } else {
                //     break (-2, "Preference dropped".to_owned());
                // };
                let workspace = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                    w.get_work_workspace()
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
                                log::debug!(target:"debug","{ICON_TOOLCALL} confirm {tool_name}: {type_}, {feedback}");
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
                        } else {
                            log::debug!(target:"debug","{ICON_TOOLCALL} auto approve {tool_name}");
                        }
                        let _ = evt_sndr.send(WorkEvent::Progress {
                            tid: task_idv,
                            progress: format!("Assistant invoking <{tool_name}>",),
                        });
                        log::debug!(target:"debug","{ICON_TOOLCALL} invoking {tool_name}");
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
                                    &lang,
                                    &llm,
                                    &messager,
                                    &evt_sndr
                                ),
                                *TOOKCALL_TIMEOUT
                            )
                        };
                        match tool_result {
                            Ok(ToolOutput { output, commit }) => {
                                if tool_name == "agent_stage" && output == "finished" {
                                    should_stop = true;
                                }
                                log::debug!(target:"debug","{ICON_TOOLCALL} tool {tool_name} result: {output}");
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
                                log::debug!(target:"debug","{ICON_TOOLCALL} tool {tool_name} error: {err}");
                                break (-2, format!("Executing tool error {err}"));
                            }
                        }
                    }
                    // 如果接收到了text消息，说明之前的tool req和res都应该结束了，所以runner应该尝试将tool消息发送出来，为了避免和streamer重复，不应该处理text消息
                    Ok(Some(WorkRunnerEvent::AssistText(_))) => {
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
                        // if let Ok(s) = ChatCompletionRequestAssistantMessageArgs::default()
                        //     .content(v)
                        //     .build()
                        // {
                        //     result_msg.push(s.into());
                        //     log::debug!(target:"debug", "result_msg check2 {result_msg:?}");
                        // }
                    }
                    Ok(Some(_)) => {
                        break (-999, "system err".to_owned());
                    }
                    Ok(None) => {
                        break (
                            if should_stop { 0 } else { 1 },
                            "No more jobs to receive".to_owned(),
                        );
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
                log::info!("Streamer task {task_idv} force end");
                return Ok((Some(FinishReason::Stop), assist_inputs));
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
                                        arguments: "".to_owned(), // tool_call_data
                                                                  //     .function
                                                                  //     .as_ref()
                                                                  //     .and_then(|f| f.arguments.clone())
                                                                  //     .unwrap_or_default(),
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
                                    None,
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
                                    let assist_res = assist_res_cache.split_off(0);
                                    log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res)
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
                                        let _ = evt_sender.send(WorkEvent::toolcall(
                                            task_idv,
                                            &id,
                                            &toolcall_id,
                                            &name,
                                            "",
                                            Some(true),
                                        ));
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
                                    let assist_res = assist_res_cache.split_off(0);
                                    log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res)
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
                                        let _ = evt_sender.send(WorkEvent::toolcall(
                                            task_idv,
                                            &id,
                                            &toolcall_id,
                                            &name,
                                            "",
                                            Some(true),
                                        ));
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
                                    let assist_res = assist_res_cache.split_off(0);
                                    log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
                                    assist_inputs.push(
                                        ChatCompletionRequestAssistantMessageArgs::default()
                                            .content(assist_res.clone())
                                            .build()?
                                            .into(),
                                    );
                                    let _ = toolcall_job_sender
                                        .send(WorkRunnerEvent::AssistText(assist_res));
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
                            Some(true),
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
        log::debug!("flushing_memory");
        let states = tokio_write_lock!(self.states, 10000)?;
        match target {
            Some(t) => {
                let mut watcher = None;
                if let Some(state) = states.get(&t) {
                    let statev = *state.notifier.borrow();
                    if statev != 0 {
                        watcher.replace(state.notifier.subscribe());
                    }
                }
                drop(states);
                if let Some(mut w) = watcher {
                    let _ = elogger!(tokio_any_lock!(w.changed(), 10000));
                }
            }
            None => {
                let mut watchers = vec![];
                for k in states.keys().into_iter().map(|v| *v) {
                    if let Some(state) = states.get(&k) {
                        let statev = *state.notifier.borrow();
                        if statev != 0 {
                            let mut watcher = state.notifier.subscribe();
                            watcher.mark_unchanged();
                            watchers.push(watcher);
                        }
                    }
                    // let state = states.get(&k).unwrap();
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

impl MetaConfig {
    pub fn default() -> (Self, Arc<RwLock<Option<Weak<Uuid>>>>) {
        let sid_strong = Arc::new(RwLock::new(None));
        (
            Self {
                extra_body: MetaConfigExtraBody {
                    sid: Some(sid_strong.clone()),
                    from: None,
                    project_name: None,
                    memorize: Some(false),
                },
            },
            sid_strong,
        )
    }
}

#[derive(Debug, Default, Clone)]
pub struct MetaConfigExtraBody {
    // #[serde(rename = "sessionId")]
    // pub session_id: Option<String>,
    pub sid: Option<Arc<RwLock<Option<Weak<Uuid>>>>>,
    pub from: Option<String>,
    // #[serde(rename = "projectName")]
    pub project_name: Option<String>,
    pub memorize: Option<bool>,
}

impl Serialize for MetaConfigExtraBody {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("MetaConfigExtraBody", 4)?;
        s.serialize_field(
            "sessionId",
            &self
                .sid
                .as_ref()
                .map(|v| v.try_read().ok())
                .unwrap_or(None)
                .map(|v| {
                    v.as_ref()
                        .map(|s| s.upgrade().map(|s| format!("mcp-{}", s.to_string())))
                }),
        )?;
        s.serialize_field("from", &self.from)?;
        s.serialize_field("projectName", &self.project_name)?;
        s.serialize_field("memorize", &self.memorize)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for MetaConfigExtraBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct MetaConfigExtraBodyVisitor;

        impl<'de> Visitor<'de> for MetaConfigExtraBodyVisitor {
            type Value = MetaConfigExtraBody;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a map representing a MetaConfigExtraBody")
            }
            // 处理 Map 类型的反序列化
            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut from = None;
                let mut project_name = None;
                let mut memorize = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        // "sessionId" => {
                        //     if let Ok(Some(v)) = map.next_value::<Option<String>>() {
                        //         aid.replace(Arc::new(RwLock::new(
                        //             v.map(|s| Uuid::from_str(&s).ok())
                        //                 .unwrap_or(None)
                        //                 .unwrap_or(Uuid::new_v4()),
                        //         )));
                        //     }
                        // }
                        "from" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                from = v;
                            }
                        }
                        "projectName" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                project_name = v;
                            }
                        }
                        "memorize" => {
                            if let Ok(v) = map.next_value::<Option<bool>>() {
                                memorize = v;
                            }
                        }
                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["sessionId", "from", "projectName", "memorize"],
                            ));
                        }
                    };
                }
                Ok(MetaConfigExtraBody {
                    sid: None,
                    from,
                    project_name,
                    memorize,
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(MetaConfigExtraBodyVisitor)
    }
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
    // aid实际上就是sid，它的作用是保证工作时各模块的数据一致性，和sid的生命周期管控作用不同，aid不会销毁，不干涉流程
    // pub aid: Arc<RwLock<Uuid>>,
    pub workspace: Arc<RwLock<UserAgentWorkspace>>,
    pub lang: Arc<RwLock<Option<String>>>,
    pub model: Arc<RwLock<String>>,
    pub prompts: Vec<PredefinePrompt>,
    pub disabled: HashMap<String, bool>,
    pub auto_approve: HashMap<String, bool>,
    // #[serde(skip)]
    preference: String,
}
impl AgentPreference {
    /// 返回的sid是为了流程管控，而
    pub async fn new(
        // sid: &Option<Uuid>,
        workspace: UserAgentWorkspace,
        language: &Option<String>,
        preference: &str,
    ) -> Result<Self> {
        let preference_buf = PathBuf::from(preference);
        // let mut aid = sid.clone();
        // let sid_strong = Arc::new(sid.unwrap_or(Uuid::new_v4()));
        if std::fs::exists(&preference).unwrap_or(false) {
            let mut f = std::fs::File::open(preference)?;
            let mut data = vec![];
            f.read_to_end(&mut data)?;
            if let Ok(me) = serde_yaml::from_slice::<Self>(&data) {
                // let mut old_aid = tokio_write_lock!(me.aid, 10000)?;
                // if let Some(sid1) = sid {
                //     if *old_aid != *sid1 {
                //         *old_aid = *sid1;
                //     }
                // } else {
                //     aid.replace(*old_aid);
                // }
                // drop(old_aid);
                let mut old_workspace = tokio_write_lock!(me.workspace, 10000)?;
                if *old_workspace != workspace {
                    *old_workspace = workspace.to_owned();
                }
                drop(old_workspace);
                let mut old_lang = tokio_write_lock!(me.lang, 10000)?;
                *old_lang = language.clone();
                drop(old_lang);

                return Ok(
                    Self {
                        preference: preference.to_owned(),
                        ..me
                    },
                    // sid_strong,
                );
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
        // let aid = Arc::new(RwLock::new(aid.unwrap_or(Uuid::new_v4())));
        Ok(Self {
            // aid,
            workspace: Arc::new(RwLock::new(workspace.to_owned())),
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
    // pub async fn set_aid(&self, aid: Uuid) {
    //     if let Ok(mut m) = elogger!(tokio_write_lock!(self.aid, 10000)) {
    //         *m = aid;
    //     }
    //     let _ = elogger!(self.dump().await);
    // }
    pub async fn set_model(&self, model: &str) {
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.model, 10000)) {
            *m = model.to_owned();
        }
        let _ = elogger!(self.dump().await);
    }
    pub async fn set_workspace(&self, workspace: &str) {
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.workspace, 10000)) {
            m.set_workspace(workspace);
        }
        let _ = elogger!(self.dump().await);
    }
    pub async fn set_lang(&self, lang: &Option<String>) {
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.lang, 10000)) {
            *m = lang.clone();
        }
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
        let mut s = serializer.serialize_struct("AgentPreference", 6)?;
        s.serialize_field(
            "workspace",
            &self.workspace.try_read().map(|v| v.clone()).ok(),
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
                // let mut aid = None;
                let mut workspace = None;
                // let mut mirror_workspace = None;
                let mut lang = None;
                let mut model = None;
                let mut prompts = None;
                let mut disabled = None;
                let mut auto_approve = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        // "aid" => {
                        //     if let Ok(v) = map.next_value::<String>() {
                        //         aid.replace(Arc::new(RwLock::new(
                        //             Uuid::from_str(&v).unwrap_or(Uuid::new_v4()),
                        //         )));
                        //     }
                        // }
                        "workspace" => {
                            if let Ok(v) = map.next_value::<UserAgentWorkspace>() {
                                workspace.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        // "mirror_workspace" => {
                        //     if let Ok(v) = map.next_value::<String>() {
                        //         mirror_workspace.replace(Arc::new(RwLock::new(v)));
                        //     }
                        // }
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
                                    // "aid",
                                    "workspace",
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
                    // aid: aid.unwrap_or(Arc::new(RwLock::new(Uuid::new_v4()))),
                    workspace: workspace.ok_or(serde::de::Error::missing_field("workspace"))?,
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
#[derive(Clone, Debug)]
pub struct MemoryItem {
    pub sid: Uuid,
    pub tid: Uuid,
    pub tool_id: Option<String>,
    pub commit: Option<String>,
    pub content: Option<MemoryItemContent>,
    pub timestamp: NaiveDateTime,
}
impl MemoryItem {
    pub fn new(
        sid: Uuid,
        tid: Uuid,
        tool_id: Option<String>,
        commit: Option<String>,
        content: Option<MemoryItemContent>,
    ) -> Self {
        Self {
            sid,
            tid,
            tool_id,
            commit,
            content,
            timestamp: Local::now().naive_local(),
        }
    }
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
        s.serialize_field(
            "timestamp",
            &self.timestamp.format("%Y-%m-%d %H:%M:%S").to_string(),
        )?;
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
                let mut timestamp = None;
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
                        "timestamp" => {
                            if let Ok(v) = map.next_value::<String>() {
                                timestamp =
                                    NaiveDateTime::parse_from_str(v.as_str(), "%Y-%m-%d %H:%M:%S")
                                        .ok();
                            }
                        }

                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &[
                                    "sid",
                                    "tid",
                                    "rid",
                                    "tlid",
                                    "commit",
                                    "content",
                                    "timestamp",
                                ],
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
                    timestamp: timestamp.ok_or(serde::de::Error::missing_field("timestamp"))?,
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(MemoryItemVisitor)
    }
}

/// 记忆库中的条目内容
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum MemoryItemContent {
    UserInput(String),
    UserMerge(String),
    AssistOutput(String),
    ToolInput { name: String, param: String },
    ToolOutput(String),
    Summary(String),
    Developer(String),
}

#[async_trait]
pub trait MessageOwner: Sync + Send + Any {
    /// 重置所有配置，并清空历史记录
    async fn reset(&mut self) -> Result<()>;
    /// 设置提示词
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>);
    /// 获取提示词
    fn get_prompts(&self) -> Vec<PredefinePrompt>;
    // /// 获取agent工作区
    // fn get_mirror_workspace(&self) -> Arc<RwLock<String>>;
    // /// 获取用户工作区
    // async fn get_workspace(&self) -> Result<String>;
    /// 生成上下文=系统提示词+用户扫描提示词+连接文本
    async fn generate_context_message(&mut self) -> Result<Vec<ChatCompletionRequestMessage>>;
    /// 历史记录落盘
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        mut chat_history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<Option<CompletionUsage>>;
    /// 获取历史记录
    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>>;
    /// 上传文件时，同步到agent工作区
    async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles>;
    /// 提交变更
    async fn commit_all_changes(&self, message: &str) -> Option<String>;
}

/// 补丁，用于手动判断whotospeak流程
fn should_model_continue(text: &str) -> bool {
    let mut triggers = LLM_CONTINUATION.clone();
    let default_triggers = [
        "let's",
        "now i'll",
        "next, i will",
        "next step",
        "moving on",
        "let me create",
        "let me check",
        "i will now",
        "next, i'll",
        "proceed to",
    ]
    .into_iter()
    .map(|v| v.to_owned())
    .collect::<Vec<String>>();
    triggers.extend_from_slice(&default_triggers);
    triggers.sort();
    triggers.dedup();

    let lower = text.to_lowercase();
    triggers.iter().any(|t| lower.contains(t))
}
#[test]
fn test_option_str() {
    let a = Some("1".to_owned()) != None;
    println!("a {a}");
}
