//! `ws` 为websocket模块，负责websocket适配器对worker的对接
use crate::messager::get_memory;
use crate::prompt::get_text_files;
use crate::tools::manager::{AgentTool, ToolState};
use crate::utils::{ICON_WEBSOCKET, UserCodingInfo, UserFilePart, UserFiles};
use crate::work::{MemoryItem, MetaConfig, PredefinePrompt, WorkArgs, WorkEvent, WorkManager};
use actix_web::{HttpRequest, HttpResponse, rt, web};
use actix_ws::{AggregatedMessage, Session};
use anyhow::{Result, anyhow};
use async_openai::types::CompletionUsage;
use common::utils::CONFIRM_TIMEOUT;
use common::{eerr, errors::JError};
use common::{elogger, to_text, tokio_any_lock, tokio_rcv_lock, tokio_read_lock, tokio_write_lock};
use futures::StreamExt;
use rmcp::model::{GetPromptResult, Prompt};
use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Weak;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{RwLock, broadcast};
use uuid::Uuid;

// : rand::random::<u32>()

// #[derive(Clone, Default)]
// pub struct JTaskManager {
//     pub tasks: Vec<JTask>,
// }
/// ws会话管理器，对于同时多个会话的管理，健康检查，清理僵尸连接等
#[derive(Clone)]
pub struct JSessions {
    pub version: String,
    pub sessions: Arc<RwLock<HashMap<Uuid, WsSession>>>,
}
impl JSessions {
    /// 新建ws会话，内部含有僵尸会话检查器
    pub fn new(version: String) -> Self {
        let sessions = Arc::new(RwLock::new(HashMap::new()));
        let session1: Arc<RwLock<HashMap<Uuid, WsSession>>> = sessions.clone();
        tokio::spawn(async move {
            let mut ticker: tokio::time::Interval = tokio::time::interval(Duration::from_secs(10));
            loop {
                if let Ok(mut s) = session1.try_write() {
                    s.retain(|k, v| {
                        let should_keep = v.sid.upgrade().is_some();
                        if !should_keep {
                            log::warn!("Force removing session {}", k.to_string())
                        }
                        should_keep
                    });
                }
                ticker.tick().await;
            }
            // log::debug!("Quitting session watchdog green thread");
        });
        Self { version, sessions }
    }
    /// 检查是否有别的会话使用了同一个工作区
    pub async fn is_workspace_locked(&self, workspace: &str) -> (bool, Option<Uuid>) {
        let Ok(sessions) = tokio_read_lock!(self.sessions, 10000) else {
            return (true, None);
        };
        for s in sessions.values() {
            if s.worker
                .get_user_workspace()
                .await
                .map(|v| v == *workspace)
                .unwrap_or(false)
            {
                // 假如sid这时被清除了，但session还没有被删除，则优先保证lock的正确性，uuid不保证会不会有
                return (true, s.sid.upgrade().map(|v| *v.as_ref()));
            }
        }
        return (false, None);
    }
    /// 获取历史，条件有 sid, tid，如果都不提供至少需要提供workspace
    pub async fn get_history(
        &self,
        workspace: Option<String>,
        sid: Option<Uuid>,
        tid: Option<Uuid>,
    ) -> Vec<MemoryItem> {
        let mut result = vec![];
        if let Some(w) = workspace {
            result = get_memory(&w, sid, tid).unwrap_or(vec![])
        } else if let Ok(sessions) = tokio_read_lock!(self.sessions, 10000) {
            if let Some(sid1) = &sid {
                if let Some(s) = sessions.get(sid1) {
                    result.append(
                        &mut s
                            .worker
                            .get_history(Some(*sid1), tid)
                            .await
                            .unwrap_or(vec![]),
                    );
                }
            } else {
                for s in sessions.values() {
                    if let Ok(mut history) = s.worker.get_history(sid, tid).await {
                        result.append(&mut history);
                    }
                }
            }
        }
        result
    }
}

// #[derive(Clone)]
// pub struct XTask {
//     pub id: u32,
//     pub starter: WeakAddr<WsSession>,
//     pub manager: WorkManager,
// }

/// ws会话消息，是 [`WorkEvent`] 的封装体
#[derive(Debug, Clone)]
pub struct SessionMessage {
    pub id: Option<Uuid>,
    // pub session_id: Option<Uuid>,
    pub type_: String,
    pub content: Option<SessionMessageContent>,
}

impl Serialize for SessionMessage {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("SessionMessage", 6)?;
        s.serialize_field("id", &self.id.map(|v| v.to_string()))?;
        s.serialize_field("type", &self.type_)?;
        s.serialize_field("content", &self.content)?;
        s.end()
    }
}

/// ws会话消息 [`SessionMessage`] 的具体枚举类型消息
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum SessionMessageContent {
    /// 开始任务
    StartTask {
        tid: Option<String>,
        request: String,
        text_files: Option<Vec<UserFilePart>>,
    },
    /// 结束任务
    EndTask { tid: String, reason: Option<String> },
    /// 补充/插话
    FollowUpRequest { followup: String },
    /// 配置更新
    Reconfig {
        workspace: Option<String>,
        lang: Option<String>,
        model: Option<String>,
        reset: bool,
    },
    /// GitMerge行为
    GitMerge {
        tid: String,
        commit: String,
        comments: Option<String>,
    },
    /// 配置同意/不同意执行某些工具
    ToolApproval {
        tools: Vec<String>,
        approved: bool,
        remember: bool,
        feedback: Option<String>,
    },
    /// 配置启动/停用某些工具
    ToolEnable { tools: Vec<String>, enabled: bool },
    /// 批量配置工具状态，包含是否同意，是否启用
    ToolSetState { states: Vec<ToolState> },
    /// 批量预设提示词
    PredefinePrompts { prompts: Vec<PredefinePrompt> },
    /// 获取MCP提示词
    McpGetPrompt { mcp_args: String },
}

impl<'de> Deserialize<'de> for SessionMessage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        // 定义访问者
        struct UserVisitor;

        impl<'de> Visitor<'de> for UserVisitor {
            type Value = SessionMessage;
            // 预期解析的数据结构类型（YAML 的 Map）
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a YAML map representing a User")
            }
            // 处理 Map 类型的反序列化
            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // 初始化字段（可设置默认值）
                let mut id = None;
                // let mut session_id = None;
                let mut type_ = None;
                let mut content = None;
                // 遍历 YAML 的键值对
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "id" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                id = v;
                            }
                        }
                        // "sessionId" => {
                        //     if let Ok(v) = map.next_value::<Option<String>>() {
                        //         session_id = v;
                        //     }
                        // }
                        "type" => {
                            if let Ok(v) = map.next_value::<String>() {
                                type_.replace(v);
                            }
                        }
                        "content" => {
                            if let Ok(v) = map.next_value::<SessionMessageContent>() {
                                content.replace(v);
                            }
                        }
                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["id", "sessionId", "type", "content"],
                            ));
                        }
                    };
                }
                Ok(SessionMessage {
                    id: id.map(|v| Uuid::parse_str(&v).ok()).unwrap_or(None),
                    // session_id: session_id.map(|v| Uuid::parse_str(&v).ok()).unwrap_or(None),
                    type_: type_.ok_or(serde::de::Error::missing_field("type"))?,
                    content,
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(UserVisitor)
    }
}

/// 处理client端的ws连接流程的入口函数，包含 [`WsSession`] 生命周期管理，心跳，和消息/错误接受/发送等一系列功能
pub async fn handle_ws(
    req: HttpRequest,
    stream: web::Payload,
    query: web::Query<WorkArgs>,
    sessions_data: web::Data<JSessions>,
) -> Result<HttpResponse, JError> {
    let ip = req
        .peer_addr()
        .as_ref()
        .map(|v| v.ip().to_string())
        .unwrap_or("".to_owned());
    let (res, mut context, stream) = actix_ws::handle(&req, stream)?;

    let mut stream = stream
        .aggregate_continuations()
        // aggregate continuation frames up to 1MiB
        .max_continuation_size(2_usize.pow(20));

    let mut client_config = HashMap::new();
    if let Some(t) = &query.token {
        client_config.insert("token".to_owned(), t.clone());
    }
    if let Some(header) = &query.custom_header {
        for (k, v) in header
            .split(",")
            .map(|v| v.split(":").collect::<Vec<&str>>())
            .filter(|v| v.len() >= 2)
            .map(|v| (v[0].to_owned(), v[1].to_owned()))
        {
            client_config.insert(k, v);
        }
    }
    let (workspace_duplicate, old_uuid) = sessions_data.is_workspace_locked(&query.workspace).await;
    if workspace_duplicate {
        return Err(eerr!(
            "dupliate workspace {} is detected",
            old_uuid.map(|v| v.to_string()).unwrap_or("".to_owned())
        ));
    }
    let workspace_path =
        PathBuf::from_str(&query.workspace).unwrap_or(PathBuf::from_str("./").unwrap());
    let (ws_session, sid) = elogger!(
        WsSession::new(
            query
                .id
                .as_ref()
                .map(|v| Uuid::parse_str(v).ok())
                .unwrap_or(None),
            &ip,
            workspace_path.to_str().unwrap_or("./"),
            &query.lang,
            &query.mode,
            &client_config,
            query
                .client_meta
                .as_ref()
                .map(|v| serde_json::from_str::<MetaConfig>(v).ok())
                .unwrap_or(None),
            &query.mcp_config,
            &context,
        )
        .await
    )?;
    // ) {
    //     Ok(v) => v,
    //     Err(_) => elogger!(
    //         WsSession::new(
    //             query
    //                 .id
    //                 .as_ref()
    //                 .map(|v| Uuid::parse_str(v).ok())
    //                 .unwrap_or(None),
    //             &ip,
    //             workspace_path.to_str().unwrap_or("./"),
    //             &query.lang,
    //             &None,
    //             &client_config,
    //             query
    //                 .client_meta
    //                 .as_ref()
    //                 .map(|v| serde_json::from_str::<MetaConfig>(v).ok())
    //                 .unwrap_or(None),
    //             &query.mcp_config,
    //             &context,
    //         )
    //         .await
    //     )?,
    // };
    let sid1 = *sid.as_ref();
    let sessions = sessions_data.sessions.clone();
    let mut context_arc = context.clone();
    let mut ws_session1 = ws_session.clone();
    rt::spawn(async move {
        // 以stream loop为准，如果去掉sid则drop
        let sid2 = *sid.as_ref();
        let mut hb = Instant::now();
        // while let Some(msg) = stream.next().await {
        let reason = loop {
            // 保活机制,如果10秒钟没有任何心跳,则强制退出
            let msg = match tokio_any_lock!(stream.next(), 10000) {
                Ok(Some(msg)) => {
                    if let Ok(AggregatedMessage::Close(_)) = &msg {
                        break "user_close";
                    }
                    msg
                }
                Ok(None) => {
                    break "eof";
                }
                Err(_) => {
                    if hb.elapsed().as_millis() > 10000 {
                        break "timeout";
                    } else {
                        continue;
                    }
                }
            };
            match msg {
                Ok(AggregatedMessage::Text(text)) => {
                    log::debug!(target:"debug","{ICON_WEBSOCKET} ws received: {text}");
                    hb = Instant::now();
                    match serde_json::from_str::<SessionMessage>(&text) {
                        Ok(SessionMessage { id, type_, content }) => {
                            let rid = Some(id.unwrap_or(sid1));
                            let res_text =
                                match process_request(&type_, content, &mut ws_session1).await {
                                    Ok(Some(v)) => Some(to_text!(SessionEvent::message_response(
                                        rid, &type_, v
                                    ))),
                                    Ok(None) => None,
                                    Err(e) => Some(to_text!(SessionEvent::error(
                                        rid,
                                        None,
                                        e.to_string(),
                                        None
                                    ))),
                                };
                            if let Some(t) = res_text {
                                log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {text}");
                                let _ = context_arc.text(t).await;
                            }
                        }
                        Err(_) => {
                            let _ = context_arc.text("SessionMessage parse error").await;
                        }
                    }
                }

                Ok(AggregatedMessage::Binary(bin)) => {
                    hb = Instant::now();
                    let _ = context_arc.binary(bin).await;
                }

                Ok(AggregatedMessage::Ping(msg)) => {
                    // respond to PING frame with PONG frame
                    hb = Instant::now();
                    let _ = context_arc.pong(&msg).await;
                }
                _ => {}
            }
        };
        if let Ok(mut ss) = tokio_write_lock!(sessions, 10000) {
            ss.remove(&sid2);
        }
        log::debug!("Quitting websocket session {sid2} from {reason}");
    });

    {
        let mut ss = tokio_write_lock!(sessions_data.sessions, 10000)?;
        ss.insert(sid1, ws_session);
    }

    let _ = context
        .text(to_text!(SessionEvent::ready(
            Some(sid1),
            sid1,
            Some(sessions_data.version.clone())
        )))
        .await;
    // respond immediately with response connected to WS session
    Ok(res)
}

/// 路由/处理客户端发送的消息
async fn process_request(
    msg_type: &str,
    content: Option<SessionMessageContent>,
    ws_session: &mut WsSession,
) -> Result<Option<SessionEventContent>> {
    // let session = tokio_mutex_lock!(session_arc, 1000)?;
    // let session_message = serde_json::from_str::<SessionMessage>(text)?;
    // let msg_type = session_message.type_.as_str();
    match msg_type {
        "start_task" => {
            handle_start_task(content, ws_session).await?;
            return Ok(None);
        }
        "toggle_tool_approval" => {
            handle_approve_tool(content, ws_session).await?;
            return Ok(None);
        }
        "toggle_tool_enable" => {
            handle_enable_tool(content, ws_session).await?;
            return Ok(None);
        }
        "end_task" => {
            handle_end_task(content, ws_session).await?;
            return Ok(None);
        }
        "followup" => {
            handle_followup_task(content, ws_session).await?;
            return Ok(None);
        }
        "setup_predefined_prompts" => {
            handle_setup_predefined_prompts(content, ws_session).await?;
            return Ok(None);
        }
        "reconfig" => {
            handle_reconfig(content, ws_session).await?;
            return Ok(None);
        }
        // "git_merge" => {
        //     handle_git_merge(content, ws_session).await?;
        //     return Ok(None);
        // }
        "list_inner_tools" => {
            let content = handle_list_inner_tools(ws_session).await;
            return Ok(Some(content));
        }
        "mcp_list_tools" => {
            let content = handle_list_mcp_tools(ws_session).await;
            return Ok(Some(content));
        }
        "mcp_list_prompts" => {
            let content = handle_list_mcp_prompts(ws_session).await;
            return Ok(Some(content));
        }
        "mcp_get_prompts" => {
            let content = handle_get_mcp_prompt(content, ws_session).await?;
            return Ok(Some(content));
        }
        "list_tool_states" => {
            let content = handle_list_tool_states(ws_session).await;
            return Ok(Some(content));
        }
        "list_predefined_prompts" => {
            let content = handle_list_predefined_prompts(ws_session).await;
            return Ok(Some(content));
        }
        _ => {}
    }
    Err(anyhow!("No such upstream message type:<{msg_type}> ",))
}

/// 处理toggle_tool_approval消息
async fn handle_approve_tool(
    content: Option<SessionMessageContent>,
    ws_session: &mut WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    let (tools, approved, remember, feedback) = if let Some(SessionMessageContent::ToolApproval {
        tools,
        approved,
        remember,
        feedback,
    }) = content
    {
        (tools, approved, remember, feedback)
    } else {
        return Err(anyhow!("handle_approve_tool content mismatch"));
    };
    let _ = ws_session
        .approval_notifier
        .send((tools.clone(), approved, feedback));
    if remember {
        ws_session
            .worker
            .toggle_auto_approval_tools(approved, &tools)
            .await;
    }
    Ok(())
}
/// 处理toggle_tool_enable消息
async fn handle_enable_tool(
    content: Option<SessionMessageContent>,
    ws_session: &mut WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    let (tools, enabled) =
        if let Some(SessionMessageContent::ToolEnable { tools, enabled }) = content {
            (tools, enabled)
        } else {
            log::debug!("{content:?}");
            return Err(anyhow!("handle_enable_tool content mismatch"));
        };
    ws_session
        .worker
        .toggle_disable_tools(!enabled, &tools)
        .await;
    Ok(())
}

/// 处理start_task消息，开启任务意味着结束上一个任务，如果上一个任务未结束，可能造成异常，请谨慎使用
///
/// 如果有附件文件，会有同步处理:
/// - 简单模式，不处理文件路径
/// - 严格模式，文件如果不在用户工作区
async fn handle_start_task(
    content: Option<SessionMessageContent>,
    ws_session: &WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    let (request, tid) = if let Some(SessionMessageContent::StartTask {
        tid,
        request,
        text_files,
    }) = content
    {
        // 假如有上传文件，先检查
        let mut new_files = text_files.clone();
        if let Some(files) = &text_files {
            if let Ok(user_files) = elogger!(ws_session.worker.sync_file_to_workspace(files).await)
            {
                let my_files = user_files.files.clone();
                if user_files.commit.is_some() {
                    let _ = ws_session.worker.evt_sender.send(WorkEvent::uploaded(
                        ws_session.sid.upgrade().map(|v| *v),
                        user_files,
                    ));
                }
                new_files.replace(my_files);
            }
        };
        (
            get_text_files(&new_files)
                .map(|v| format!("{request}{v}"))
                .unwrap_or(request),
            tid,
        )
    } else {
        return Err(anyhow!("start_task content mismatch"));
    };
    // 删除原有原子id，如果有的话
    {
        let mut tid = tokio_write_lock!(ws_session.tid, 10000)?;
        tid.take().as_ref().map(|v| *v.as_ref())
    };
    // // 等待工作线程释放
    // let _ = ws_session.worker.flushing_memory(old_tid).await;
    // 释放后替换为新的原子id，session的tid应该这时是唯一的强指针
    // 创建新原子id
    let id: Arc<Uuid> = Arc::new(
        tid.map(|v| Uuid::from_str(v.as_str()).unwrap_or(Uuid::new_v4()))
            .unwrap_or(Uuid::new_v4()),
    );
    // 创建原子id弱指针，用于工作流控制
    let weak_id = Arc::downgrade(&id);
    {
        let mut tid = tokio_write_lock!(ws_session.tid, 10000)?;
        tid.replace(id);
    }
    let tid1 = ws_session.tid.clone();
    let mut worker = ws_session.worker.clone();
    tokio::task::spawn(async move {
        let _ = elogger!(worker.start_task(&weak_id, &request).await);
        if let Ok(mut tid) = tokio_write_lock!(tid1, 10000) {
            tid.take();
        }
    });
    Ok(())
}
async fn handle_end_task(
    content: Option<SessionMessageContent>,
    ws_session: &WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    if let Some(SessionMessageContent::EndTask { tid, .. }) = content {
        let mut tid1 = tokio_write_lock!(ws_session.tid, 10000)?;
        if tid1.as_ref().map(|v| v.to_string() == tid).unwrap_or(false) {
            tid1.take();
        }
    } else {
        return Err(anyhow!("end_task content mismatch"));
    };
    Ok(())
}
async fn handle_followup_task(
    content: Option<SessionMessageContent>,
    ws_session: &WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    let followup = if let Some(SessionMessageContent::FollowUpRequest { followup }) = content {
        followup
    } else {
        return Err(anyhow!("handle_followup_task content mismatch"));
    };
    {
        let mut tid = tokio_write_lock!(ws_session.tid, 10000)?;
        tid.take().as_ref().map(|v| *v.as_ref())
    };
    // let _ = ws_session.worker.flushing_memory(old_tid).await;
    let id: Arc<Uuid> = Arc::new(Uuid::new_v4());
    {
        let mut tid = tokio_write_lock!(ws_session.tid, 10000)?;
        tid.replace(id.clone());
    }
    let mut worker = ws_session.worker.clone();
    let tid1 = ws_session.tid.clone();
    tokio::task::spawn(async move {
        let weak_id = Arc::downgrade(&id);
        // session的tid应该这时是唯一的强指针
        drop(id);
        let _ = elogger!(worker.start_task(&weak_id, &followup).await);
        if let Ok(mut tid2) = tokio_write_lock!(tid1, 10000) {
            tid2.take();
        }
    });
    Ok(())
}
async fn handle_reconfig(
    content: Option<SessionMessageContent>,
    ws_session: &mut WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = &upstream;
    if let Some(SessionMessageContent::Reconfig {
        workspace,
        lang,
        model,
        reset,
    }) = &content
    {
        ws_session
            .worker
            .reconfig(workspace, lang, model, *reset)
            .await?;
    } else {
        return Err(anyhow!("handle_reconfig content mismatch"));
    };
    Ok(())
    // handle_start_task(content, ws_session).await
}
async fn handle_list_inner_tools(ws_session: &WsSession) -> SessionEventContent {
    SessionEventContent::InnerAgentTools(ws_session.worker.list_inner_tools())
}
async fn handle_list_mcp_tools(ws_session: &WsSession) -> SessionEventContent {
    SessionEventContent::McpAgentTools(ws_session.worker.list_mcp_tools().await)
}
async fn handle_list_mcp_prompts(ws_session: &WsSession) -> SessionEventContent {
    SessionEventContent::McpPrompts(ws_session.worker.list_mcp_prompts().await)
}
async fn handle_get_mcp_prompt(
    content: Option<SessionMessageContent>,
    ws_session: &WsSession,
) -> Result<SessionEventContent> {
    // let SessionMessage { content, .. } = upstream;
    let mcp_args = if let Some(SessionMessageContent::McpGetPrompt { mcp_args, .. }) = content {
        mcp_args
    } else {
        return Err(anyhow!("handle_get_mcp_prompt content mismatch"));
    };

    ws_session
        .worker
        .get_mcp_prompt(&None, &mcp_args)
        .await
        .map(|v| SessionEventContent::McpPromptGot(v))
        .ok_or(anyhow!("No such mcp prompt"))
}
async fn handle_list_tool_states(ws_session: &WsSession) -> SessionEventContent {
    SessionEventContent::ToolStates(ws_session.worker.list_tool_states().await)
}
async fn handle_list_predefined_prompts(ws_session: &WsSession) -> SessionEventContent {
    SessionEventContent::PredefinedPrompts(ws_session.worker.list_predefined_prompts().await)
}
async fn handle_setup_predefined_prompts(
    content: Option<SessionMessageContent>,
    ws_session: &mut WsSession,
) -> Result<()> {
    // let SessionMessage { content, .. } = upstream;
    if let Some(SessionMessageContent::PredefinePrompts { prompts }) = content {
        ws_session.worker.setup_predefined_prompts(&prompts).await;
    } else {
        return Err(anyhow!("handle_set_tool_states content mismatch"));
    };
    Ok(())
}
// async fn handle_git_merge(
//     content: Option<SessionMessageContent>,
//     ws_session: &WsSession,
// ) -> Result<()> {
//     // let SessionMessage { content, .. } = &upstream;
//     if let Some(SessionMessageContent::GitMerge {
//         commit,
//         tid,
//         comments,
//     }) = content
//     {
//         ws_session
//             .worker
//             .git_merge(
//                 Uuid::from_str(&tid)?,
//                 commit,
//                 comments.unwrap_or("(None)".to_owned()),
//             )
//             .await
//     } else {
//         return Err(anyhow!("handle_git_merge content mismatch"));
//     }
// }

#[derive(Clone)]
pub struct WsSession {
    pub sid: Weak<Uuid>,
    pub ip: String,
    pub mode: i32,
    pub workspace: Weak<RwLock<UserCodingInfo>>,

    pub worker: WorkManager,
    pub context: Session,
    pub approval_notifier: broadcast::Sender<(Vec<String>, bool, Option<String>)>,

    pub tid: Arc<RwLock<Option<Arc<Uuid>>>>,
    pub hb: Instant,
}

impl WsSession {
    async fn new(
        sid: Option<Uuid>,
        ip: &str,
        workspace: &str,
        lang: &Option<String>,
        mode: &Option<i32>,
        client_config: &HashMap<String, String>,
        metadata: Option<MetaConfig>,
        mcp_config: &Option<String>,
        context: &Session,
    ) -> Result<(Self, Arc<Uuid>)> {
        let (approval_notifier, mut approval_rcv) =
            broadcast::channel::<(Vec<String>, bool, Option<String>)>(100);
        let auto_approve_tools = Arc::new(RwLock::new(vec![]));
        let mode = mode.as_ref().map(|v| *v).unwrap_or(0);
        let (worker, sid_strong) = WorkManager::new(
            &sid,
            workspace,
            lang,
            mode,
            client_config,
            metadata,
            mcp_config,
        )
        .await?;
        let workspace = Arc::downgrade(&worker.preference.workspace);
        let weak_sid = Arc::downgrade(&sid_strong);
        let weak_sid1 = weak_sid.clone();
        let sid1 = *sid_strong.as_ref();

        let mut evt_rcv = worker.evt_sender.subscribe();

        let auto_approve_tools1 = auto_approve_tools.clone();
        let mut context1 = context.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(Ok(evt)) = tokio_rcv_lock!(evt_rcv, 10000) {
                    match evt {
                        WorkEvent::Stop(tid) => {
                            let msg = to_text!(SessionEvent::stop(Some(sid1), tid));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Content { tid, id, content } => {
                            let msg = to_text!(SessionEvent::stream_content(
                                Some(sid1),
                                tid,
                                id,
                                content
                            ));
                            // #[cfg(feature = "tracking")]
                            // log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Toolcall {
                            tid,
                            id,
                            toolcall_id,
                            toolcall_name,
                            toolcall_arg,
                            eof,
                        } => {
                            let msg = to_text!(SessionEvent::stream_toolcall(
                                Some(sid1),
                                tid,
                                id,
                                toolcall_id,
                                toolcall_name,
                                toolcall_arg,
                                eof
                            ));
                            // #[cfg(feature = "tracking")]
                            // log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::ToolcallConfirm {
                            tid,
                            id,
                            toolcall_id,
                            toolcall_name,
                            toolcall_arg: _,
                            toolcall_response,
                        } => {
                            let mut approval = false;
                            if let Ok(list) = tokio_read_lock!(auto_approve_tools1, 10000) {
                                approval = list.contains(&toolcall_name);
                            }
                            // 告知业务端toolcall流结束
                            // let _ = context1
                            //     .text(to_text!(SessionEvent::toolcall_stream_end(
                            //         Some(sid1),
                            //         tid,
                            //         id.clone(),
                            //         toolcall_id.clone(),
                            //     )))
                            //     .await;
                            if approval {
                                let _ = toolcall_response.send(None).await;
                            } else {
                                // 告知业务端toolcall需点击同意
                                let msg = to_text!(SessionEvent::toolcall_confirm(
                                    Some(sid1),
                                    tid,
                                    id,
                                    toolcall_id,
                                    toolcall_name.clone(),
                                ));
                                #[cfg(feature = "tracking")]
                                log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                                let _ = context1.text(msg).await;
                                if let Ok(Ok((confirmed_list, is_approve, _))) =
                                    tokio_rcv_lock!(approval_rcv, *CONFIRM_TIMEOUT)
                                {
                                    if is_approve {
                                        if confirmed_list.contains(&toolcall_name) {
                                            let _ = toolcall_response.send(None).await;
                                        } else {
                                            let _ = toolcall_response
                                                .send(Some((-1, "User forbids".to_owned())))
                                                .await;
                                        }
                                    }
                                }
                            }
                        }
                        WorkEvent::ToolcallOutput {
                            tid,
                            id,
                            toolcall_id,
                            output,
                        } => {
                            let msg = to_text!(SessionEvent::stream_toolcall_output(
                                Some(sid1),
                                tid,
                                id,
                                toolcall_id,
                                output
                            ));
                            // #[cfg(feature = "tracking")]
                            // log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::ToolcallEnd {
                            tid,
                            id,
                            toolcall_id,
                            output,
                            commit,
                        } => {
                            let msg = to_text!(SessionEvent::toolcall_end(
                                Some(sid1),
                                tid,
                                id,
                                toolcall_id,
                                output,
                                commit
                            ));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::ToolcallError {
                            tid,
                            id,
                            toolcall_id,
                            error,
                            ..
                        } => {
                            let msg = to_text!(SessionEvent::stream_toolcall_output(
                                Some(sid1),
                                tid,
                                id,
                                toolcall_id,
                                error
                            ));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::ToolcallProcess {
                            tid,
                            id,
                            toolcall_id,
                            process,
                        } => {
                            let msg = to_text!(SessionEvent::toolcall_process(
                                Some(sid1),
                                tid,
                                id,
                                toolcall_id,
                                process,
                            ));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Usage { tid, usage } => {
                            let msg = to_text!(SessionEvent::usage(Some(sid1), tid, usage));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Error {
                            tid,
                            reason,
                            retrying,
                        } => {
                            let msg = to_text!(SessionEvent::error(
                                Some(sid1),
                                Some(tid),
                                reason,
                                retrying
                            ));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Progress { tid, progress } => {
                            let msg = to_text!(SessionEvent::progress(Some(sid1), tid, progress));
                            // #[cfg(feature = "tracking")]
                            // log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Uploaded { sid, user_files } => {
                            let msg = to_text!(SessionEvent::uploaded(sid, user_files));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        }
                        WorkEvent::Stage { tid, stage, state } => {
                            let msg = to_text!(SessionEvent::stage(Some(sid1), tid, stage, state));
                            #[cfg(feature = "tracking")]
                            log::debug!(target:"debug","{ICON_WEBSOCKET} ws sending: {msg}");
                            let _ = context1.text(msg).await;
                        } // _ => {}
                    }
                } else if weak_sid1.upgrade().is_none() {
                    break;
                }
            }
            // while let Ok(evt) = evt_rcv.recv().await {}
            log::info!("Quitting session {sid1} listening green thread");
        });
        Ok((
            Self {
                ip: ip.to_owned(),
                sid: weak_sid,
                mode,
                workspace,
                worker,
                context: context.clone(),
                // auto_approve_tools: Arc::new(RwLock::new(vec![])),
                approval_notifier,
                hb: Instant::now(),
                tid: Arc::new(RwLock::new(None)),
            },
            sid_strong,
        ))
    }
}
impl Serialize for WsSession {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("WsSession", 6)?;
        s.serialize_field("sid", &self.sid.upgrade().map(|v| v.to_string()))?;
        s.serialize_field("mode", &self.mode)?;
        s.serialize_field(
            "workspace",
            &self
                .workspace
                .upgrade()
                .map(|v| v.try_read().ok().map(|v| v.clone()))
                .unwrap_or(None),
        )?;
        s.serialize_field(
            "tid",
            &self
                .tid
                .try_read()
                .ok()
                .map(|v| v.as_ref().map(|s| *s.as_ref()))
                .unwrap_or(None)
                .map(|v| v.to_string()),
        )?;
        s.serialize_field("ip", &self.ip)?;
        s.serialize_field("hb", &self.hb.elapsed().as_secs())?;
        s.end()
    }
}

#[derive(Debug, Clone)]
pub struct SessionEvent {
    pub id: Option<Uuid>,
    // pub tid: Option<Uuid>,
    pub type_: String,
    pub content: SessionEventContent,
}
impl Serialize for SessionEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("SessionEvent", 3)?;
        // s.serialize_field("session_id", &self.session_id.to_string())?;
        s.serialize_field("id", &self.id.map(|v| v.to_string()))?;
        // s.serialize_field("tid", &self.tid.map(|v| v.to_string()))?;
        s.serialize_field("type", &self.type_)?;
        s.serialize_field("content", &self.content)?;
        s.end()
    }
}
#[derive(Serialize, Debug, Clone)]
#[serde(untagged)]
pub enum SessionEventContent {
    SessionReady {
        sid: String,
        version: Option<String>,
    }, // session_id
    Error {
        tid: Option<String>,
        reason: String,
        retrying: Option<bool>,
    },
    StreamContent {
        id: String,
        tid: String,
        text: String,
    },
    StreamTool {
        id: String,
        tid: String,
        tool_id: String,
        name: String,
        args: String,
        eof: Option<bool>,
    },
    StreamToolEnd {
        id: String,
        tid: String,
        tool_id: String,
    },
    StreamToolConfirm {
        id: String,
        tid: String,
        tool_id: String,
        name: String,
    },
    StreamToolOutput {
        id: String,
        tid: String,
        tool_id: String,
        text: String,
        commit: Option<String>,
    },
    ToolcallProcess {
        id: String,
        tid: String,
        tool_id: String,
        process: String,
    },
    StreamToolError {
        id: String,
        tid: String,
        tool_id: String,
        error: String,
    },
    Usage {
        tid: String,
        usage: CompletionUsage,
    },
    Progress {
        tid: String,
        hint: String,
    },
    Upload(UserFiles),
    Stage {
        tid: String,
        stage: String,
        state: String,
    },
    Stop(String), // tid

    InnerAgentTools(Vec<AgentTool>),
    McpAgentTools(HashMap<String, Vec<AgentTool>>),
    McpPrompts(HashMap<String, Vec<Prompt>>),
    McpPromptGot(GetPromptResult),
    ToolStates(HashSet<ToolState>),
    PredefinedPrompts(Vec<PredefinePrompt>),
}

impl SessionEvent {
    pub fn ready(id: Option<Uuid>, sid: Uuid, version: Option<String>) -> Self {
        Self {
            id: id,
            type_: "ready".to_owned(),
            content: SessionEventContent::SessionReady {
                sid: sid.to_string(),
                version,
            },
        }
    }
    pub fn error(
        id: Option<Uuid>,
        tid: Option<Uuid>,
        reason: String,
        retrying: Option<bool>,
    ) -> Self {
        Self {
            id,
            type_: "error".to_owned(),
            content: SessionEventContent::Error {
                reason,
                retrying,
                tid: tid.map(|v| v.to_string()),
            },
        }
    }
    pub fn stop(id: Option<Uuid>, tid: Uuid) -> Self {
        Self {
            id,
            type_: "task_stop".to_owned(),
            content: SessionEventContent::Stop(tid.to_string()),
        }
    }
    pub fn stream_content(id: Option<Uuid>, tid: Uuid, chat_id: String, text: String) -> Self {
        Self {
            id,
            type_: "task_stream_content".to_owned(),
            content: SessionEventContent::StreamContent {
                text,
                id: chat_id,
                tid: tid.to_string(),
            },
        }
    }
    pub fn stream_toolcall(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        name: String,
        args: String,
        eof: Option<bool>,
    ) -> Self {
        Self {
            id,
            type_: "task_stream_toolcall".to_owned(),
            content: SessionEventContent::StreamTool {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                name,
                args,
                eof,
            },
        }
    }

    // pub fn toolcall_stream_end(
    //     id: Option<Uuid>,
    //     tid: Uuid,
    //     chat_id: String,
    //     tool_id: String,
    // ) -> Self {
    //     Self {
    //         id,
    //         type_: "task_toolcall_stream_end".to_owned(),
    //         content: SessionEventContent::StreamToolEnd {
    //             id: chat_id,
    //             tid: tid.to_string(),
    //             tool_id,
    //         },
    //     }
    // }

    pub fn toolcall_confirm(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        name: String,
    ) -> Self {
        Self {
            id,
            type_: "task_toolcall_confirm".to_owned(),
            content: SessionEventContent::StreamToolConfirm {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                name,
            },
        }
    }

    pub fn stream_toolcall_output(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        text: String,
    ) -> Self {
        Self {
            id,
            type_: "stream_toolcall_output".to_owned(),
            content: SessionEventContent::StreamToolOutput {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                text,
                commit: None,
            },
        }
    }

    pub fn toolcall_process(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        process: String,
    ) -> Self {
        Self {
            id,
            type_: "toolcall_process".to_owned(),
            content: SessionEventContent::ToolcallProcess {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                process,
            },
        }
    }

    pub fn toolcall_end(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        text: String,
        commit: Option<String>,
    ) -> Self {
        Self {
            id,
            type_: "toolcall_end".to_owned(),
            content: SessionEventContent::StreamToolOutput {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                text,
                commit,
            },
        }
    }

    pub fn stream_toolcall_error(
        id: Option<Uuid>,
        tid: Uuid,
        chat_id: String,
        tool_id: String,
        error: String,
    ) -> Self {
        Self {
            id,
            type_: "stream_toolcall_error".to_owned(),
            content: SessionEventContent::StreamToolError {
                id: chat_id,
                tid: tid.to_string(),
                tool_id,
                error,
            },
        }
    }
    pub fn usage(id: Option<Uuid>, tid: Uuid, usage: CompletionUsage) -> Self {
        Self {
            id,
            type_: "usage".to_owned(),
            content: SessionEventContent::Usage {
                tid: tid.to_string(),
                usage,
            },
        }
    }
    pub fn progress(id: Option<Uuid>, tid: Uuid, hint: String) -> Self {
        Self {
            id,
            type_: "progress".to_owned(),
            content: SessionEventContent::Progress {
                tid: tid.to_string(),
                hint,
            },
        }
    }
    pub fn message_response(id: Option<Uuid>, type_: &str, content: SessionEventContent) -> Self {
        Self {
            id: id.clone(),
            type_: format!("msg_{type_}"),
            content,
        }
    }
    pub fn uploaded(id: Option<Uuid>, user_files: UserFiles) -> Self {
        Self {
            id,
            type_: "uploaded".to_owned(),
            content: SessionEventContent::Upload(user_files),
        }
    }
    pub fn stage(id: Option<Uuid>, tid: Uuid, stage: String, state: String) -> Self {
        Self {
            id,
            type_: "stage".to_owned(),
            content: SessionEventContent::Stage {
                tid: tid.to_string(),
                stage,
                state,
            },
        }
    }
}

#[test]
fn test_parse1() {
    let aa = r#"{"type":"toggle_tool_enable","content":{"tools":["mcp_boe-mcp-server_android_builder"], "enabled": true}}"#;
    let b = serde_json::from_str::<SessionMessage>(aa);
    println!("{b:?}")
}
