//! `git` 为基于libgit的模块，负责对agent工作输出的版本做管理
use crate::{
    llm::manager::WorkLLMManager,
    prompt::{SYSTEM_PROMPT, get_system_context},
    utils::{UserCodingInfo, UserFilePart, UserFiles},
    work::{MemoryItem, MessageOwner, PredefinePrompt},
};
use anyhow::{Result, anyhow};
use async_openai::types::{ChatCompletionRequestMessage, CompletionUsage};
use async_trait::async_trait;
use common::tokio_read_lock;

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

/// 平衡模式封装器，有内部指针和异步通信模块
#[derive(Clone)]
pub struct BalanceMessageManager {
    /// 外部实现
    inner: *mut std::os::raw::c_void,

    /// 消息通道，和c代码的对接，用于外部同步和内部异步运行时的转换
    #[allow(dead_code)]
    message_port: Box<
        std::sync::mpsc::Sender<(
            MessagePortRequest,
            std::sync::mpsc::Sender<MessagePortResponse>,
        )>,
    >,
}

impl BalanceMessageManager {
    /// 初始化消息管理器，包含了对用户区的初始化操作
    pub async fn new(
        user_sid: &Option<Uuid>,
        workspace: &Arc<RwLock<UserCodingInfo>>,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<(Self, Arc<Uuid>)> {
        let sid_opt = user_sid.map(|v| v.to_string().as_bytes().to_vec());
        let mut sid_vec: Vec<i8> = sid_opt
            .unwrap_or(vec![0u8; 50])
            .into_iter()
            .map(|v| v as i8)
            .collect();
        let sid_ptr = sid_vec.as_mut_ptr();

        let default_system_prompt = common::utils::str_to_c_str(&SYSTEM_PROMPT);
        let default_system_prompt_ptr = default_system_prompt.as_ptr();

        let (message_port_sndr, message_port_rcvr) = std::sync::mpsc::channel::<(
            MessagePortRequest,
            std::sync::mpsc::Sender<MessagePortResponse>,
        )>();

        let boxed_message_port = Box::new(message_port_sndr);
        let inner_messager = unsafe {
            new_messager(
                sid_ptr,
                default_system_prompt_ptr,
                Box::into_raw(boxed_message_port.clone()) as *mut std::ffi::c_void,
                get_sid,
                get_user_workspace,
                get_agent_workspace,
                get_language,
                get_user_context_prompt,
                memorize_task,
            )
        };
        let mut sid = user_sid.clone();
        if user_sid.is_none()
            && let Ok(v) = common::utils::c_str_to_string(sid_ptr)
        {
            sid.replace(Uuid::parse_str(&v)?);
        }
        let sid = sid.ok_or(anyhow!("sid failed to generate"))?;
        let sid_strong = Arc::new(sid);

        let sid_weak = Arc::downgrade(&sid_strong);

        // TODO 拷贝了很多arc，可能需要改成weak
        let workspace1 = workspace.clone();
        let assistant1 = Arc::downgrade(&assistant);
        let sid1 = sid_weak.clone();
        tokio::task::spawn(async move {
            while let Ok((request, responser)) =
                message_port_rcvr.recv_timeout(Duration::from_secs(30))
            {
                let result = match request {
                    MessagePortRequest::GetSid => sid1
                        .upgrade()
                        .map(|v| v.to_string())
                        .map(|v| MessagePortResponse::Text(v))
                        .unwrap_or(MessagePortResponse::None),
                    MessagePortRequest::UserWorkspace => tokio_read_lock!(workspace1, 10000)
                        .ok()
                        .map(|v| MessagePortResponse::Text(v.get_user_workspace()))
                        .unwrap_or(MessagePortResponse::None),
                    MessagePortRequest::AgentWorkspace => tokio_read_lock!(workspace1, 10000)
                        .ok()
                        .map(|v| v.get_agent_workspace())
                        .unwrap_or(None)
                        .map(|v| MessagePortResponse::Text(v))
                        .unwrap_or(MessagePortResponse::None),
                    MessagePortRequest::Language => tokio_read_lock!(workspace1, 10000)
                        .ok()
                        .map(|v| v.get_lang())
                        .unwrap_or(None)
                        .map(|v| MessagePortResponse::Text(v))
                        .unwrap_or(MessagePortResponse::None),
                    MessagePortRequest::UserContextPrompt => {
                        let workspace2 = tokio_read_lock!(workspace1, 10000)
                            .ok()
                            .map(|v| (v.get_user_workspace(), v.get_lang()));
                        workspace2
                            .map(|(v, lang2)| {
                                get_system_context(&v, lang2.as_ref().map(|v| v.as_str()))
                            })
                            .map(|v| MessagePortResponse::Text(v))
                            .unwrap_or(MessagePortResponse::None)
                    }
                    MessagePortRequest::Summary(history) => match assistant1.upgrade() {
                        Some(v) => v.summary_history(history).await.ok(),
                        None => None,
                    }
                    .map(|(summary, usage)| MessagePortResponse::Summaried { summary, usage })
                    .unwrap_or(MessagePortResponse::None),
                    // _ => MessagePortResponse::None,
                };
                let _ = responser.send(result);
            }
            log::debug!("Quitting balance message port");
        });
        Ok((
            Self {
                inner: inner_messager,
                message_port: boxed_message_port,
            },
            sid_strong,
        ))
    }
}

impl Drop for BalanceMessageManager {
    fn drop(&mut self) {
        unsafe {
            let code = drop_messager(self.inner);
            log::debug!("Dropping balance messager {code}");
        }
    }
}

unsafe impl Sync for BalanceMessageManager {}
unsafe impl Send for BalanceMessageManager {}

// TODO 实现我
#[async_trait]
impl MessageOwner for BalanceMessageManager {
    async fn reset(&mut self) -> Result<()> {
        unsafe {
            let code = reset_messager(self.inner);
            log::debug!("balance messager <reset_messager>={code}")
        }
        Ok(())
    }
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        if let Ok(v) = json5::to_string(prompts) {
            let cstr = common::utils::str_to_c_str(&v);
            unsafe {
                let code = set_prompt_messager(cstr.as_ptr(), self.inner);
                log::debug!("balance messager <set_prompts>={code}");
            }
        }
    }
    fn get_prompts(&self) -> Vec<PredefinePrompt> {
        let mut prompt_vec = vec![0i8; 128 * 1024];
        let mut prompt_len = 0;
        let prmpt_ptr = prompt_vec.as_mut_ptr();
        unsafe {
            let code = get_prompt_messager(prmpt_ptr, &mut prompt_len, self.inner);
            log::debug!("balance messager <get_prompts>={code}");
        }
        if prompt_len == 0 {
            return vec![];
        }
        let Ok(prompt) = common::utils::c_str_to_string(prmpt_ptr) else {
            return vec![];
        };
        json5::from_str(&prompt).unwrap_or(vec![])
    }
    /// 生成上下文消息，该git管理器增加了git A->B并B->的工作流
    async fn generate_context_message(
        &mut self,
    ) -> Result<(Vec<ChatCompletionRequestMessage>, Option<String>)> {
        let mut openai_messages_json_vec = vec![0i8; 128 * 1024];
        let mut openai_messages_json_len = 0;
        let openai_messages_json_ptr = openai_messages_json_vec.as_mut_ptr();
        unsafe {
            let code = generate_context_messager(
                openai_messages_json_ptr,
                &mut openai_messages_json_len,
                self.inner,
            );
            log::debug!("balance messager <generate_context_messager>={code}");
        }
        if openai_messages_json_len == 0 {
            return Ok((vec![], None));
        }
        let openai_messages =
            json5::from_str(&common::utils::c_str_to_string(openai_messages_json_ptr)?)?;
        Ok((openai_messages, None))
    }

    /// 将对话记录落盘
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        chat_history: Vec<ChatCompletionRequestMessage>,
        _summary: Option<String>,
    ) -> Result<()> {
        let tid_cstr = common::utils::str_to_c_str(&tid.to_string());
        let openai_history_string = json5::to_string(&chat_history)?;
        let openai_history_cstr = common::utils::str_to_c_str(&openai_history_string);

        let mut usage_json_vec = vec![0i8; 32 * 1024];
        let mut usage_json_len = 0;
        let usage_json_ptr = usage_json_vec.as_mut_ptr();
        unsafe {
            let code = memorize_task_messager(
                tid_cstr.as_ptr(),
                openai_history_cstr.as_ptr(),
                usage_json_ptr,
                &mut usage_json_len,
                self.inner,
            );
            log::debug!("balance messager <memorize_task_messager>={code}");
        }
        // if usage_json_len == 0 {
        //     return Ok(());
        // }
        // let usage =
        //     json5::from_str(&common::utils::c_str_to_string(usage_json_ptr)?).unwrap_or(None);
        Ok(())
    }

    async fn get_history(&self, sid: Option<Uuid>, tid: Option<Uuid>) -> Result<Vec<MemoryItem>> {
        let sid_cstr = sid.map(|v| common::utils::str_to_c_str(&v.to_string()));
        let tid_cstr = tid.map(|v| common::utils::str_to_c_str(&v.to_string()));

        let mut memory_items_json_vec = vec![0i8; 32 * 1024];
        let mut memory_items_json_len = 0;
        let memory_items_json_ptr = memory_items_json_vec.as_mut_ptr();
        unsafe {
            get_history_messager(
                sid_cstr.map(|v| v.as_ptr()).unwrap_or(std::ptr::null()),
                tid_cstr.map(|v| v.as_ptr()).unwrap_or(std::ptr::null()),
                memory_items_json_ptr,
                &mut memory_items_json_len,
                self.inner,
            );
        }
        if memory_items_json_len == 0 {
            return Ok(vec![]);
        }
        let memory_items = json5::from_str(&common::utils::c_str_to_string(memory_items_json_ptr)?)
            .unwrap_or(vec![]);
        Ok(memory_items)
    }
    // async fn get_workspace(&self) -> Result<String> {
    //     Ok(tokio_read_lock!(self.workspace, 10000)?.clone())
    // }
    // fn get_mirror_workspace(&self) -> Arc<RwLock<String>> {
    //     self.mirror_workspace.clone()
    // }
    async fn sync_file_to_workspace(&self, files: &Vec<UserFilePart>) -> Result<UserFiles> {
        let files_json = json5::to_string(files)?;
        let files_cstr = common::utils::str_to_c_str(&files_json);

        let mut user_files_json_vec = vec![0i8; 128 * 1024];
        let mut user_files_json_len = 0;
        let user_files_json_ptr = user_files_json_vec.as_mut_ptr();
        unsafe {
            let code = sync_file_to_workspace_messager(
                files_cstr.as_ptr(),
                user_files_json_ptr,
                &mut user_files_json_len,
                self.inner,
            );
            log::debug!("balance messager <sync_file_to_workspace>={code}");
        }
        let user_files = json5::from_str(&common::utils::c_str_to_string(user_files_json_ptr)?)?;
        Ok(user_files)
    }
    async fn commit_all_changes(&self, message: &str) -> Option<String> {
        let message_cstr = common::utils::str_to_c_str(message);

        let mut commit_id_vec = vec![0i8; 50];
        let mut commit_id_len = 0;
        let commit_id_ptr = commit_id_vec.as_mut_ptr();
        unsafe {
            let code = commit_all_changes_messager(
                message_cstr.as_ptr(),
                commit_id_ptr,
                &mut commit_id_len,
                self.inner,
            );
            log::debug!("balance messager <commit_all_changes>={code}");
        }
        if commit_id_len == 0 {
            return None;
        }
        common::utils::c_str_to_string(commit_id_ptr).ok()
    }
}

#[derive(Clone)]
enum MessagePortRequest {
    GetSid,
    // SetSid,
    UserWorkspace,
    AgentWorkspace,
    Language,
    UserContextPrompt,
    Summary(Vec<ChatCompletionRequestMessage>), // MemorizeTasks(Vec<ChatCompletionRequestMessage>),
}

#[derive(Clone)]
enum MessagePortResponse {
    Text(String),
    None,
    Summaried {
        summary: String,
        usage: Option<CompletionUsage>,
    },
}

#[unsafe(no_mangle)]
pub extern "C" fn get_sid(
    sid: *mut std::os::raw::c_char,
    sid_len: *mut std::os::raw::c_int,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::GetSid, sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Text(uuid) => {
                    let uuid_len = uuid.len();
                    let cstr = common::utils::str_to_c_str(&uuid);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(cstr.into_raw(), sid, uuid_len + 1);
                    *sid_len = uuid_len as i32;
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

#[unsafe(no_mangle)]
pub extern "C" fn get_user_workspace(
    user_workspace: *mut std::os::raw::c_char,
    user_workspace_len: *mut std::os::raw::c_int,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::UserWorkspace, sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Text(protected_user_workspace) => {
                    let protected_user_workspace_len = protected_user_workspace.len();
                    let cstr = common::utils::str_to_c_str(&protected_user_workspace);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(
                        cstr.into_raw(),
                        user_workspace,
                        protected_user_workspace_len + 1,
                    );
                    *user_workspace_len = protected_user_workspace_len as i32;
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

#[unsafe(no_mangle)]
pub extern "C" fn get_agent_workspace(
    agent_workspace: *mut std::os::raw::c_char,
    agent_workspace_len: *mut std::os::raw::c_int,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::AgentWorkspace, sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Text(protected_agent_workspace) => {
                    let protected_agent_workspace_len = protected_agent_workspace.len();
                    let cstr = common::utils::str_to_c_str(&protected_agent_workspace);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(
                        cstr.into_raw(),
                        agent_workspace,
                        protected_agent_workspace_len + 1,
                    );
                    *agent_workspace_len = protected_agent_workspace_len as i32;
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

#[unsafe(no_mangle)]
pub extern "C" fn get_language(
    language: *mut std::os::raw::c_char,
    language_len: *mut std::os::raw::c_int,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::Language, sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Text(protected_language) => {
                    let protected_language_len = protected_language.len();
                    let cstr = common::utils::str_to_c_str(&protected_language);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(
                        cstr.into_raw(),
                        language,
                        protected_language_len + 1,
                    );
                    *language_len = protected_language_len as i32;
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

#[unsafe(no_mangle)]
pub extern "C" fn get_user_context_prompt(
    user_context_prompt: *mut std::os::raw::c_char,
    user_context_prompt_len: *mut std::os::raw::c_ulonglong,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::UserContextPrompt, sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Text(protected_user_context_prompt) => {
                    let protected_user_context_prompt_len = protected_user_context_prompt.len();
                    let cstr = common::utils::str_to_c_str(&protected_user_context_prompt);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(
                        cstr.into_raw(),
                        user_context_prompt,
                        protected_user_context_prompt_len + 1,
                    );
                    *user_context_prompt_len = protected_user_context_prompt_len as u64;
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

#[unsafe(no_mangle)]
pub extern "C" fn memorize_task(
    summary: *mut std::os::raw::c_char,
    summary_len: *mut std::os::raw::c_int,
    usage: *mut std::os::raw::c_char,
    usage_len: *mut std::os::raw::c_int,
    history_json_ptr: *const std::os::raw::c_char,
    message_port: *const std::ffi::c_void,
    timeout: std::os::raw::c_int,
) -> std::os::raw::c_int {
    let Ok(history_json) = common::utils::c_str_to_string(history_json_ptr) else {
        return -9;
    };
    let Ok(history) = json5::from_str::<Vec<ChatCompletionRequestMessage>>(&history_json) else {
        return -10;
    };

    let (sndr, rcvr) = std::sync::mpsc::channel();
    let mut code = 0;
    unsafe {
        let message_port1 = &*(message_port
            as *mut std::sync::mpsc::Sender<(
                MessagePortRequest,
                std::sync::mpsc::Sender<MessagePortResponse>,
            )>);
        let _ = message_port1.send((MessagePortRequest::Summary(history), sndr));
        let timeout = if timeout > 0 {
            Duration::from_secs(timeout as u64)
        } else {
            Duration::from_secs(10)
        };
        if let Ok(response) = rcvr.recv_timeout(timeout) {
            match response {
                MessagePortResponse::Summaried {
                    summary: protected_summary,
                    usage: protected_usage,
                } => {
                    let protected_summary_len = protected_summary.len();
                    let cstr = common::utils::str_to_c_str(&protected_summary);
                    // c风格字符串结尾为null
                    std::ptr::copy_nonoverlapping(
                        cstr.into_raw(),
                        summary,
                        protected_summary_len + 1,
                    );
                    *summary_len = protected_summary_len as i32;

                    if let Some(protected_usage1) = protected_usage {
                        if let Ok(protected_usage_str) = json5::to_string(&protected_usage1) {
                            let protected_usage_len = protected_usage_str.len();
                            let cstr = common::utils::str_to_c_str(&protected_usage_str);
                            // c风格字符串结尾为null
                            std::ptr::copy_nonoverlapping(
                                cstr.into_raw(),
                                usage,
                                protected_usage_len + 1,
                            );
                            *usage_len = protected_usage_len as i32;
                        }
                    }
                }
                MessagePortResponse::None => {
                    code = -1;
                }
                _ => {}
            }
        }
    };
    code
}

unsafe extern "C" {
    // is_worktree_locked 需实现
    pub fn new_messager(
        sid: *mut std::os::raw::c_char,
        default_system_prompt: *const std::os::raw::c_char,
        message_port: *const std::ffi::c_void,
        get_sid: unsafe extern "C" fn(
            sid: *mut std::os::raw::c_char,
            sid_len: *mut std::os::raw::c_int,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
        get_user_workspace: unsafe extern "C" fn(
            user_workspace: *mut std::os::raw::c_char,
            user_workspace_len: *mut std::os::raw::c_int,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
        get_agent_workspace: unsafe extern "C" fn(
            agent_workspace: *mut std::os::raw::c_char,
            agent_workspace_len: *mut std::os::raw::c_int,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
        get_language: extern "C" fn(
            language: *mut std::os::raw::c_char,
            language_len: *mut std::os::raw::c_int,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
        get_user_context_prompt: extern "C" fn(
            user_context_prompt: *mut std::os::raw::c_char,
            user_context_prompt_len: *mut std::os::raw::c_ulonglong,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
        memorize_task: extern "C" fn(
            summary: *mut std::os::raw::c_char,
            summary_len: *mut std::os::raw::c_int,
            usage: *mut std::os::raw::c_char,
            usage_len: *mut std::os::raw::c_int,
            history_json_ptr: *const std::os::raw::c_char,
            message_port: *const std::ffi::c_void,
            timeout: std::os::raw::c_int,
        ) -> std::os::raw::c_int,
    ) -> *mut std::os::raw::c_void;
    pub fn drop_messager(messager: *mut std::os::raw::c_void) -> std::os::raw::c_int;
    pub fn reset_messager(messager: *mut std::os::raw::c_void) -> std::os::raw::c_int;
    pub fn set_prompt_messager(
        prompts_json: *const std::os::raw::c_char,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;
    pub fn get_prompt_messager(
        prompts_json: *mut std::os::raw::c_char,
        prompts_json_len: *mut std::os::raw::c_ulonglong,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;
    pub fn generate_context_messager(
        openai_messages_json: *mut std::os::raw::c_char,
        openai_messages_json_len: *mut std::os::raw::c_ulonglong,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;
    pub fn memorize_task_messager(
        tid: *const std::os::raw::c_char,
        openai_history: *const std::os::raw::c_char,
        usage_json: *mut std::os::raw::c_char,
        usage_json_len: *mut std::os::raw::c_int,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;
    pub fn get_history_messager(
        sid: *const std::os::raw::c_char,
        tid: *const std::os::raw::c_char,
        memory_items_json: *mut std::os::raw::c_char,
        memory_items_json_len: *mut std::os::raw::c_ulonglong,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;

    pub fn sync_file_to_workspace_messager(
        files_json: *const std::os::raw::c_char,
        user_files_json: *mut std::os::raw::c_char,
        user_files_json_len: *mut std::os::raw::c_ulonglong,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;

    pub fn commit_all_changes_messager(
        message: *const std::os::raw::c_char,
        commid_id: *mut std::os::raw::c_char,
        commid_id_len: *mut std::os::raw::c_int,
        messager: *mut std::os::raw::c_void,
    ) -> std::os::raw::c_int;

    // pub fn guess_sid(
    //     workspace: std::os::raw::c_char,
    //     messager: *const std::ffi::c_void,
    //     timeout: *const std::os::raw::c_int,
    // ) -> std::os::raw::c_int;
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
