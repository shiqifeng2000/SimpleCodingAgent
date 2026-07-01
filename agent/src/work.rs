//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    llm::manager::WorkLLMManager,
    messager::{simple::SimpleMessageManager, strict::GitMessageManager},
    tools::manager::{AgentTool, INNER_TOOLS, ToolState, WorkToolManager},
    utils::{UserCodingInfo, UserFilePart, UserFiles},
    workflow::manager::WorkflowManager,
};
use anyhow::{Result, anyhow};
use async_openai::types::{ChatCompletionRequestMessage, CompletionUsage};
use async_trait::async_trait;
use chrono::{Local, NaiveDateTime};
use common::{
    elogger, tokio_read_lock, tokio_write_lock,
    utils::{GITSTORE, LLM_CONTINURATION, MEMSTORE, OPENAI_MODEL, PREFERENCE, ROAMING},
};
use rmcp::model::{GetPromptResult, Prompt};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
    ser::SerializeStruct,
};
use std::{any::Any, str::FromStr};
use std::{
    collections::{HashMap, HashSet},
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::RwLock;
use uuid::Uuid;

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
    /// Stage
    Stage {
        tid: Uuid,
        stage: String,
        state: String,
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
    pub fn stage(tid: Uuid, stage: &str, state: &str) -> Self {
        Self::Stage {
            tid,
            stage: stage.to_owned(),
            state: state.to_owned(),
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
    action: WorkflowManager,

    // 用户配置信息
    pub preference: AgentPreference,
    // 智能体多对多广播模式消息通道
    pub evt_sender: tokio::sync::broadcast::Sender<WorkEvent>,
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
        let user_agent_workspace = UserCodingInfo::new(&workspace, language, !is_simple_mode)?;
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
        let preference =
            AgentPreference::new(user_agent_workspace, preference_path.to_str().unwrap_or(""))
                .await?;
        // 生成工具链管理器
        let tool = Arc::new(WorkToolManager::new(mcp_config));
        // 生成大模型管理器
        let llm =
            Arc::new(WorkLLMManager::new(&preference.model, client_config, metadata, &tool).await?);
        // 根据不同模式生成消息管理器
        let (messager, sid_strong): (Arc<RwLock<dyn MessageOwner>>, _) = if is_simple_mode {
            let (owner, sid_strong) =
                SimpleMessageManager::new(sid, &preference.workspace, &llm).await?;
            (Arc::new(RwLock::new(owner)), sid_strong)
        } else {
            let (owner, sid_strong) =
                GitMessageManager::new(sid, &preference.workspace, &llm).await?;
            (Arc::new(RwLock::new(owner)), sid_strong)
        };
        // 定位到preference上，将一个弱指针替换掉原来的sid
        tokio_write_lock!(meta_session_id, 10000)?.replace(Arc::downgrade(&sid_strong));
        // 生成工作流管理器
        let action =
            WorkflowManager::new(&preference.workspace, &messager, &llm, &tool, &evt_sender)?;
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
    // pub async fn flushing_memory(&self, target: Option<Uuid>) {
    //     let _ = elogger!(self.action.flushing_memory(target).await);
    // }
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
    pub workspace: Arc<RwLock<UserCodingInfo>>,
    // pub lang: Arc<RwLock<Option<String>>>,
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
        workspace: UserCodingInfo,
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
        let auto_approve = {
            let mut auto_approve = HashMap::new();
            for tool in INNER_TOOLS.keys() {
                auto_approve.insert(tool.clone(), true);
            }
            auto_approve
        };
        let disabled = {
            let disabled = HashMap::new();
            disabled
        };
        let me = Self {
            workspace: Arc::new(RwLock::new(workspace.to_owned())),
            // lang: Arc::new(RwLock::new(language.as_ref().map(|v| v.to_owned()))),
            model,
            prompts: vec![],
            disabled,
            auto_approve,
            preference: preference.to_owned(),
        };
        let _ = elogger!(me.dump().await);
        Ok(me)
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
        if let Ok(mut m) = elogger!(tokio_write_lock!(self.workspace, 10000)) {
            m.set_lang(lang);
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
                // let mut lang = None;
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
                            if let Ok(v) = map.next_value::<UserCodingInfo>() {
                                workspace.replace(Arc::new(RwLock::new(v)));
                            }
                        }
                        // "mirror_workspace" => {
                        //     if let Ok(v) = map.next_value::<String>() {
                        //         mirror_workspace.replace(Arc::new(RwLock::new(v)));
                        //     }
                        // }
                        // "lang" => {
                        //     if let Ok(v) = map.next_value::<Option<String>>() {
                        //         lang.replace(Arc::new(RwLock::new(v)));
                        //     }
                        // }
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
                                    // "lang",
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
                    // lang: lang.ok_or(serde::de::Error::missing_field("lang"))?,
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
    async fn generate_context_message(
        &mut self,
    ) -> Result<(Vec<ChatCompletionRequestMessage>, Option<String>)>;
    /// 历史记录落盘
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        mut chat_history: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()>;
    /// 获取历史记录
    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>>;
    /// 上传文件时，同步到agent工作区
    async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles>;
    /// 提交变更
    async fn commit_all_changes(&self, message: &str) -> Option<String>;
}

/// 补丁，用于手动判断whotospeak流程
fn should_model_continue(text: &str) -> bool {
    let mut triggers = LLM_CONTINURATION.clone();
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
