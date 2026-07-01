//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    llm::manager::WorkLLMManager,
    prompt::get_error_prompt,
    tools::{
        AgentStageParam, ToolOutput, agent_stage_toolchain_name, call_fn,
        manager::{AgentTool, WorkToolManager},
    },
    utils::{ICON_ERROR, ICON_TOOLCALL, UserCodingInfo},
    work::{MessageOwner, WorkEvent},
};
use anyhow::{Result, anyhow};
use async_openai::types::{
    ChatCompletionMessageToolCall, ChatCompletionRequestAssistantMessageArgs,
    ChatCompletionRequestDeveloperMessageArgs, ChatCompletionRequestMessage,
    ChatCompletionRequestToolMessageArgs, ChatCompletionRequestUserMessageArgs, ChatCompletionTool,
    ChatCompletionToolArgs, ChatCompletionToolType, CreateChatCompletionRequest, FinishReason,
    FunctionObjectArgs,
};
use common::{
    elogger, tokio_any_lock, tokio_rcv_lock, tokio_read_lock, tokio_write_lock,
    utils::{CONFIRM_TIMEOUT, MAX_TOKEN, TOOKCALL_TIMEOUT},
};
use futures::future::join_all;
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{RwLock, watch};
use uuid::Uuid;

#[derive(Clone)]
pub struct WorkflowManager {
    // aid: Arc<RwLock<Uuid>>,
    // workspace: Arc<RwLock<UserCodingInfo>>,
    // model: Weak<RwLock<String>>,

    // evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
    // messager: Weak<RwLock<dyn MessageOwner>>,
    // llm: Weak<WorkLLMManager>,
    // tools: Weak<WorkToolManager>,
    // // 工作流状态状态监视，用于异常比如强制关闭/插话/新建任务时，对memory磁盘文件的同步性保护
    // states: Arc<RwLock<HashMap<Uuid, ActionState>>>,
}
impl WorkflowManager {
    pub fn new(
         coding_info: &Arc<RwLock<UserCodingInfo>>,
        model: &Weak<RwLock<String>>,

        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
        messager: &Weak<RwLock<dyn MessageOwner>>,
        llm: &Weak<WorkLLMManager>,
        tools: &Weak<WorkToolManager>,
    ) -> Self {

        WorkflowEngine::new()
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
            log::debug!("Quitting WorkflowManager state watchdog");
        });

        Self {
            // aid: aid.clone(),
            workspace: workspace.clone(),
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
        // let mut default_request_arg = CreateChatCompletionRequestArgs::default();
        // let request_arg = default_request_arg
        //     .model(model)
        //     .max_tokens(*MAX_TOKEN as u32)
        //     .messages(
        //         [init_messages, input_messages]
        //             .into_iter()
        //             .flatten()
        //             .map(|v| v.clone())
        //             .collect::<Vec<ChatCompletionRequestMessage>>(),
        //     )
        //     .tools(tools.clone());
        // if let Some(llm1) = self.llm.upgrade() {
        //     if let Some(m) = llm1.get_meta() {
        //         request_arg.metadata(m);
        //     }
        // }
        // let request = request_arg.build()?;
        // drop(model_arc);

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
        let (mut finish_reason, assist_input) = {
            let model_arc = self
                .model
                .upgrade()
                .ok_or(anyhow!("model weak ptr upgrade failed for chain_work"))?;
            let model = tokio_read_lock!(model_arc, 10000)?.clone();
            let llm = self
                .llm
                .upgrade()
                .ok_or(anyhow!("model weak ptr upgrade failed for chain_work"))?;
            llm.stream_workflow(
                [init_messages, input_messages]
                    .into_iter()
                    .flatten()
                    .map(|v| v.clone())
                    .collect::<Vec<ChatCompletionRequestMessage>>(),
                task_id.clone(),
                toolcall_job_sender,
                &self.evt_sender,
                tools,
                auto_approved,
                Some(model),
                Some(*MAX_TOKEN as u32),
            )
            .await?
        };
        // let (mut finish_reason, assist_input) = self
        //     .chain_stream_work(
        //         task_id.clone(),
        //         toolcall_job_sender,
        //         &request,
        //         auto_approved,
        //     )
        //     .await?;
        log::warn!("stream finish_reason {finish_reason:?} assist_input {assist_input:?}");
        let mut should_user_interact = false;
        // drop(toolcall_job_sender);
        // 一次对话得到的toolcall不能超过5分钟
        let (type_, _reason, runner_responses) = tokio_any_lock!(handle, 300000)??;
        let mut my_messages = input_messages.clone();
        log::warn!("runner_responses {runner_responses:?} type_ {type_} ");
        my_messages.extend_from_slice(&assist_input);
        my_messages.extend_from_slice(&runner_responses);

        // 存疑的情况,如果stop但是没有任何工具调用,则视为存疑
        let suspicious_stop = finish_reason
            .as_ref()
            .map(|v| {
                let mut result = false;
                if matches!(v, FinishReason::Stop) {
                    result = assist_input
                        .iter()
                        .any(|s| matches!(s, ChatCompletionRequestMessage::Assistant(_)))
                        && runner_responses.is_empty();
                }
                result
            })
            .unwrap_or(true);

        // {
        //     if let Some(llm1) = self.llm.upgrade() {
        //         if let Ok(todos) = llm1.check_list(&my_messages).await {
        //             log::debug!("todos {:#?}", serde_json::to_string_pretty(&todos));
        //         }
        //     }
        // }
        // 如果是存疑状态，但task还存在，则尝试调用plan model检测whotospeak
        if suspicious_stop && task_id.upgrade().is_some() {
            // TODO 有必要的化添加
            // finish_reason = self
            //     .chain_http_work(task_id.clone(), &toolcall_job_sender, &request)
            //     .await?;
            if let Some(llm1) = self.llm.upgrade() {
                if let Ok(target) = llm1.who_to_speak(my_messages.clone()).await {
                    let _ = evt_sender.send(WorkEvent::Progress {
                        tid: task_idv,
                        progress: format!("Assistant halt, deciding whotospeak",),
                    });
                    should_user_interact = target != "model";
                }
            }
        }
        // 如果有错误，或者whotospeak为非model(user)，则finishreason定死为停止
        // 如果没有错误，并且whotospeak为model，并且大模型返回的状态为stop，则强制改为toolcall，如此继续流程
        // 如果finish reason为length，则透传上层启动压缩token流程
        if type_ < 0 || should_user_interact {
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
        let tools = self.tools.clone();
        let auto_approved = auto_approved.clone();
        let messager = self.messager.clone();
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
                    break (-2, "EvtChannel disconnected".to_owned());
                };
                // let workspace = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                //     w.clone()
                // } else {
                //     break (-2, "Preference dropped".to_owned());
                // };
                let (workspace, lang) = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                    (w.get_work_workspace(), w.get_lang())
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
                                // log::debug!("running {tool_name} result {v}");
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

    // pub async fn chain_stream_work(
    //     &self,
    //     task_id: Weak<Uuid>,
    //     toolcall_job_sender: tokio::sync::mpsc::UnboundedSender<WorkRunnerEvent>,
    //     request: &CreateChatCompletionRequest,
    //     auto_approved: &Vec<String>,
    // ) -> Result<(Option<FinishReason>, Vec<ChatCompletionRequestMessage>)> {
    //     let mut stream = self
    //         .llm
    //         .upgrade()
    //         .ok_or(anyhow!("llm weak ptr upgrade failed for chain_stream_work"))?
    //         .chat_stream(request.clone())
    //         .await?;
    //     // let mut mark_timeout: Option<Instant> = None;
    //     let mut finish_reason = None;
    //     let mut stream_patience = 3;
    //     let mut assist_res_cache = String::new();
    //     let mut assist_inputs = vec![];
    //     let mut toolcall_cache: HashMap<(String, u32, u32), ChatCompletionMessageToolCall> =
    //         HashMap::new();
    //     let task_idv = *task_id
    //         .upgrade()
    //         .ok_or(anyhow!("Task not exist quitting chain_stream_work"))?
    //         .as_ref();
    //     'outer: loop {
    //         if task_id.upgrade().is_none() {
    //             log::info!("Streamer task {task_idv} force end");
    //             return Ok((Some(FinishReason::Stop), assist_inputs));
    //         }
    //         if toolcall_job_sender.is_closed() {
    //             return Err(anyhow!("Task {task_idv} runner shutdown"));
    //         }
    //         let evt_sender = self.evt_sender.upgrade().ok_or(anyhow!(
    //             "evt_sender weak ptr upgrade failed for chain_stream_work"
    //         ))?;
    //         if let Some(result) = stream.next().await {
    //             if let Err(e) = &result {
    //                 let _ = evt_sender.send(WorkEvent::Error {
    //                     tid: task_idv,
    //                     reason: format!("{}", e.to_string()),
    //                     retrying: Some(true),
    //                 });
    //                 if stream_patience == 0 {
    //                     return Ok((None, assist_inputs));
    //                 }
    //                 stream = self
    //                     .llm
    //                     .upgrade()
    //                     .ok_or(anyhow!("llm weak ptr upgrade failed for chain_stream_work"))?
    //                     .chat_stream(request.clone())
    //                     .await?;
    //                 toolcall_cache.clear();
    //                 stream_patience -= 1;
    //                 tokio::time::sleep(Duration::from_secs(5)).await;
    //                 continue;
    //             }
    //             let response = result?;
    //             let id = response.id;
    //             // print_color(&format!("{response:?}"), THEME_MID);
    //             for chat_choice in response.choices {
    //                 if let Some(content_piece) = &chat_choice.delta.content {
    //                     if !content_piece.is_empty() {
    //                         assist_res_cache.push_str(content_piece);
    //                         // log::debug!(target:"debug", "assist_res_cache {assist_res_cache:?}");
    //                         let _ =
    //                             evt_sender.send(WorkEvent::content(task_idv, &id, content_piece));
    //                     }
    //                 }
    //                 if let Some(tool_calls) = chat_choice.delta.tool_calls {
    //                     for tool_call_chunk in tool_calls.into_iter() {
    //                         let key = (id.clone(), chat_choice.index, tool_call_chunk.index);
    //                         let tool_call_data = tool_call_chunk.clone();

    //                         let states_lock = &mut toolcall_cache;
    //                         //tokio_mutex_lock!(self.toolcall_cache, 10000)?;
    //                         let state = states_lock.entry(key.clone()).or_insert_with(|| {
    //                             ChatCompletionMessageToolCall {
    //                                 id: tool_call_data.id.clone().unwrap_or_default(),
    //                                 r#type: ChatCompletionToolType::Function,
    //                                 function: FunctionCall {
    //                                     name: tool_call_data
    //                                         .function
    //                                         .as_ref()
    //                                         .and_then(|f| f.name.clone())
    //                                         .unwrap_or_default(),
    //                                     arguments: "".to_owned(), // tool_call_data
    //                                                               //     .function
    //                                                               //     .as_ref()
    //                                                               //     .and_then(|f| f.arguments.clone())
    //                                                               //     .unwrap_or_default(),
    //                                 },
    //                             }
    //                         });
    //                         if let Some(arguments) = tool_call_chunk
    //                             .function
    //                             .as_ref()
    //                             .and_then(|f| f.arguments.as_ref())
    //                         {
    //                             let _ = evt_sender.send(WorkEvent::toolcall(
    //                                 task_idv,
    //                                 &id,
    //                                 &state.id,
    //                                 &state.function.name,
    //                                 &arguments,
    //                                 None,
    //                             ));
    //                             state.function.arguments.push_str(arguments);
    //                         }
    //                         if states_lock.len() > 1 {
    //                             // if assist_res_cache.len() > 0 {
    //                             //     let _ = toolcall_job_sender.send(WorkRunnerEvent::AssistText(
    //                             //         assist_res_cache.split_off(0),
    //                             //     ));
    //                             // }
    //                             if !assist_res_cache.is_empty() {
    //                                 let assist_res = assist_res_cache.split_off(0);
    //                                 log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
    //                                 assist_inputs.push(
    //                                     ChatCompletionRequestAssistantMessageArgs::default()
    //                                         .content(assist_res)
    //                                         .build()?
    //                                         .into(),
    //                                 );
    //                             }

    //                             if let Some(other_key) = states_lock
    //                                 .keys()
    //                                 .find(|v| v.0 != key.0 || v.1 != key.1 || v.2 != key.2)
    //                                 .map(|v| (v.0.clone(), v.1, v.2))
    //                             {
    //                                 if let Some(tool_call) = states_lock.remove(&other_key) {
    //                                     let id = other_key.0.as_str();
    //                                     let toolcall_id = tool_call.id.clone();
    //                                     let name = tool_call.function.name.clone();
    //                                     let args = tool_call.function.arguments.clone();
    //                                     let _ = evt_sender.send(WorkEvent::toolcall(
    //                                         task_idv,
    //                                         &id,
    //                                         &toolcall_id,
    //                                         &name,
    //                                         "",
    //                                         Some(true),
    //                                     ));
    //                                     let (confirm_sndr, confirm_rcvr) =
    //                                         tokio::sync::mpsc::channel(1);
    //                                     if !auto_approved.contains(&name) {
    //                                         let _ = evt_sender.send(WorkEvent::toolcall_confirm(
    //                                             task_idv,
    //                                             id,
    //                                             &toolcall_id,
    //                                             &name,
    //                                             &args,
    //                                             confirm_sndr,
    //                                         ));
    //                                     }

    //                                     let _ =
    //                                         toolcall_job_sender.send(WorkRunnerEvent::ToolCall(
    //                                             WorkRunnerToolCallEvent::new(
    //                                                 id.to_owned(),
    //                                                 toolcall_id,
    //                                                 name,
    //                                                 args,
    //                                                 tool_call,
    //                                                 confirm_rcvr,
    //                                             ),
    //                                         ));
    //                                 }
    //                             }
    //                         }
    //                     }
    //                 }
    //                 if let Some(finish_reason1) = &chat_choice.finish_reason {
    //                     finish_reason.replace(*finish_reason1);
    //                     // log::debug!("setting finish_reason {finish_reason:?}");
    //                     match finish_reason1 {
    //                         FinishReason::ToolCalls => {
    //                             // if assist_res_cache.len() > 0 {
    //                             //     let _ = toolcall_job_sender.send(WorkRunnerEvent::AssistText(
    //                             //         assist_res_cache.split_off(0),
    //                             //     ));
    //                             // }
    //                             if !assist_res_cache.is_empty() {
    //                                 let assist_res = assist_res_cache.split_off(0);
    //                                 log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
    //                                 assist_inputs.push(
    //                                     ChatCompletionRequestAssistantMessageArgs::default()
    //                                         .content(assist_res)
    //                                         .build()?
    //                                         .into(),
    //                                 );
    //                             }
    //                             let states_lock = &mut toolcall_cache;
    //                             // tokio_mutex_lock!(self.toolcall_cache, 10000)?;
    //                             for k in states_lock
    //                                 .keys()
    //                                 .map(|v| (v.0.clone(), v.1, v.2))
    //                                 .collect::<Vec<(String, u32, u32)>>()
    //                             {
    //                                 if let Some(tool_call) = states_lock.remove(&k) {
    //                                     let id = k.0.as_str();
    //                                     let toolcall_id = tool_call.id.clone();
    //                                     let name = tool_call.function.name.clone();
    //                                     let args = tool_call.function.arguments.clone();
    //                                     let _ = evt_sender.send(WorkEvent::toolcall(
    //                                         task_idv,
    //                                         &id,
    //                                         &toolcall_id,
    //                                         &name,
    //                                         "",
    //                                         Some(true),
    //                                     ));
    //                                     let (confirm_sndr, confirm_rcvr) =
    //                                         tokio::sync::mpsc::channel(1);
    //                                     if !auto_approved.contains(&name) {
    //                                         let _ = evt_sender.send(WorkEvent::toolcall_confirm(
    //                                             task_idv,
    //                                             id,
    //                                             &toolcall_id,
    //                                             &name,
    //                                             &args,
    //                                             confirm_sndr,
    //                                         ));
    //                                     }
    //                                     let _ =
    //                                         toolcall_job_sender.send(WorkRunnerEvent::ToolCall(
    //                                             WorkRunnerToolCallEvent::new(
    //                                                 id.to_owned(),
    //                                                 toolcall_id,
    //                                                 name,
    //                                                 args,
    //                                                 tool_call,
    //                                                 confirm_rcvr,
    //                                             ),
    //                                         ));
    //                                     // let _ = toolcall_job_sender.send(None);
    //                                 }
    //                             }
    //                         }
    //                         FinishReason::Stop => {
    //                             if !assist_res_cache.is_empty() {
    //                                 let assist_res = assist_res_cache.split_off(0);
    //                                 log::debug!(target:"debug","{ICON_ASSITANT} agent: {assist_res}");
    //                                 assist_inputs.push(
    //                                     ChatCompletionRequestAssistantMessageArgs::default()
    //                                         .content(assist_res.clone())
    //                                         .build()?
    //                                         .into(),
    //                                 );
    //                                 let _ = toolcall_job_sender
    //                                     .send(WorkRunnerEvent::AssistText(assist_res));
    //                             }
    //                         }
    //                         _ => {}
    //                     }
    //                     break 'outer;
    //                 }
    //             }
    //         } else {
    //             break;
    //         }
    //     }
    //     Ok((finish_reason, assist_inputs))
    // }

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
    pub id: String,
    pub tool_id: String,
    pub tool_name: String,
    pub tool_arg: String,
    pub toolcall: ChatCompletionMessageToolCall,
    pub confirm: tokio::sync::mpsc::Receiver<Option<(i32, String)>>,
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
/// 开始一个节点流程，该流程会启动2个线程，http stream 线程用于接收大模型的返回，另一个线程负责对工具执行，同时消息通道可以和用户进行交互
pub async fn node_execute(
    task_id: &Weak<Uuid>,
    input: &str,
    stage_name: &str,
    coding_info: &Arc<RwLock<UserCodingInfo>>,
    model: &String,
    restricted_tools: Option<Vec<String>>,
    llm: &Weak<WorkLLMManager>,
    tools: &Weak<WorkToolManager>,
    messager: &Weak<RwLock<dyn MessageOwner>>,
    evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
) -> Result<Vec<ChatCompletionRequestMessage>> {
    let task_id1 = *task_id.upgrade().ok_or(anyhow!("task end"))?.as_ref();
    let init_messages = {
        let strong_messager = messager
            .upgrade()
            .ok_or(anyhow!("messager weak ptr upgrade failed for start"))?;
        let mut messager = tokio_write_lock!(strong_messager, 10000)?;
        messager.generate_context_message().await?
    };

    let mut input_messages = vec![
        ChatCompletionRequestUserMessageArgs::default()
            .content(input)
            .build()?
            .into(),
    ];
    let strong_evt_sender = evt_sender
        .upgrade()
        .ok_or(anyhow!("evt_sender weak ptr upgrade failed for start"))?;

    let _ = strong_evt_sender.send(WorkEvent::stage(task_id1, stage_name, "start"));

    let mut patiences = 3;
    let reason = loop {
        if patiences == 0 {
            break "no patience".to_owned();
        }
        if task_id.upgrade().is_none() {
            break "task force end".to_owned();
        }
        match node_chain_work(
            task_id.clone(),
            stage_name,
            coding_info,
            &init_messages,
            &input_messages,
            model,
            &restricted_tools,
            llm,
            tools,
            messager,
            evt_sender,
        )
        .await
        {
            Ok((list, flag)) => {
                input_messages = list;
                if FinishReason::Stop == flag {
                    break "stop".to_owned();
                } else if FinishReason::Length == flag {
                    break "stop".to_owned();
                }
            }
            Err(e) => {
                let error = e.to_string();
                log::debug!(target:"debug","{stage_name} {ICON_ERROR} error: {error}, retrying");
                let err_message = ChatCompletionRequestDeveloperMessageArgs::default()
                    .content(get_error_prompt(&error))
                    .build()?
                    .into();
                input_messages.push(err_message);
                patiences -= 1;
                log::debug!("{stage_name} Trying to rescue");
            }
        }
    };

    if reason != "stop" {
        let _ = strong_evt_sender.send(WorkEvent::Error {
            tid: task_id1,
            reason: reason.clone(),
            retrying: None,
        });
        let _ = strong_evt_sender.send(WorkEvent::stage(task_id1, stage_name, "error"));
    }
    // 总结流程开始
    let strong_messager = messager.upgrade().ok_or(anyhow!(
        "messager weak ptr upgrade failed for start node_start"
    ))?;

    let evt_sender1 = strong_evt_sender.clone();
    let input_messages1 = input_messages.clone();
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
        if let Ok(Some(usage)) = elogger!(messager.memorize_task(task_id1, input_messages1).await) {
            let _ = evt_sender1.send(WorkEvent::usage(task_id1, usage));
        }
    });
    log::debug!("Quitting start_task {task_id1} from {reason}");

    let _ = strong_evt_sender.send(WorkEvent::stage(task_id1, stage_name, "stop"));
    Ok(input_messages)
}
pub async fn node_chain_work(
    task_id: Weak<Uuid>,
    stage_name: &str,
    coding_info: &Arc<RwLock<UserCodingInfo>>,
    init_messages: &Vec<ChatCompletionRequestMessage>,
    input_messages: &Vec<ChatCompletionRequestMessage>,

    model: &String,
    restricted_tools: &Option<Vec<String>>,

    llm: &Weak<WorkLLMManager>,
    tools_manager: &Weak<WorkToolManager>,
    messager: &Weak<RwLock<dyn MessageOwner>>,
    evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
) -> Result<(Vec<ChatCompletionRequestMessage>, FinishReason)> {
    let task_idv = *task_id
        .upgrade()
        .ok_or(anyhow!("task already quitted"))?
        .as_ref();
    // tool状态随时会变，所以选择在下一轮循环中更新
    let (tools, auto_approved) = tools_manager
        .upgrade()
        .ok_or(anyhow!("messager weak ptr upgrade failed for start"))?
        .list_enabled_tools(true)
        .await?;
    let chat_tools = tools
        .into_iter()
        .filter(|(k, _)| {
            restricted_tools
                .as_ref()
                .map(|v| v.contains(k))
                .unwrap_or(true)
        })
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

    let (toolcall_job_sender, toolcall_job_rcv) =
        tokio::sync::mpsc::unbounded_channel::<WorkRunnerEvent>();
    let handle = node_chain_work_runner(
        task_id.clone(),
        stage_name,
        &auto_approved,
        toolcall_job_rcv,
        coding_info,
        llm,
        tools_manager,
        messager,
        evt_sender,
    );
    let strong_evt_sender = evt_sender
        .upgrade()
        .ok_or(anyhow!("evt_sender weak ptr upgrade failed for chain_work"))?;
    let _ = strong_evt_sender.send(WorkEvent::Progress {
        tid: task_idv,
        progress: format!("{stage_name} Assistant thinking",),
    });
    let (mut finish_reason, assist_input) = {
        let llm = llm
            .upgrade()
            .ok_or(anyhow!("model weak ptr upgrade failed for chain_work"))?;
        llm.stream_workflow(
            [init_messages, input_messages]
                .into_iter()
                .flatten()
                .map(|v| v.clone())
                .collect::<Vec<ChatCompletionRequestMessage>>(),
            task_id.clone(),
            toolcall_job_sender,
            evt_sender,
            &chat_tools,
            &auto_approved,
            Some(model.clone()),
            Some(*MAX_TOKEN as u32),
        )
        .await?
    };
    log::warn!("{stage_name} stream finish_reason {finish_reason:?} assist_input {assist_input:?}");
    let mut should_user_interact = false;
    // drop(toolcall_job_sender);
    // 一次对话得到的toolcall不能超过5分钟
    let (type_, _reason, runner_responses) = tokio_any_lock!(handle, 300000)??;
    let mut my_messages = input_messages.clone();
    log::warn!("{stage_name} runner_responses {runner_responses:?} type_ {type_} ");
    my_messages.extend_from_slice(&assist_input);
    my_messages.extend_from_slice(&runner_responses);

    // 如果有错误或者llm判断停止，则直接停止
    if type_ < 0 || type_ == 1 {
        finish_reason.replace(FinishReason::Stop);
        return Ok((my_messages, finish_reason.unwrap()));
    }
    // 存疑的情况,如果stop但是没有任何工具调用,则视为存疑
    let suspicious_stop = finish_reason
        .as_ref()
        .map(|v| {
            let mut result = false;
            if matches!(v, FinishReason::Stop) {
                result = assist_input
                    .iter()
                    .any(|s| matches!(s, ChatCompletionRequestMessage::Assistant(_)))
                    && runner_responses.is_empty();
            }
            result
        })
        .unwrap_or(true);
    // 如果是存疑状态，但task还存在，则尝试调用plan model检测whotospeak
    if suspicious_stop && task_id.upgrade().is_some() {
        // TODO 有必要的化添加
        if let Some(llm1) = llm.upgrade() {
            if let Ok(target) = llm1.who_to_speak(my_messages.clone()).await {
                let _ = strong_evt_sender.send(WorkEvent::Progress {
                    tid: task_idv,
                    progress: format!("Assistant halt, deciding whotospeak",),
                });
                should_user_interact = target != "model";
            }
        }
    }
    // 如果有错误，或者whotospeak为非model(user)，则finishreason定死为停止
    // 如果没有错误，并且whotospeak为model，并且大模型返回的状态为stop，则强制改为toolcall，如此继续流程
    // 如果finish reason为length，则透传上层启动压缩token流程
    if type_ < 0 || should_user_interact {
        finish_reason.replace(FinishReason::Stop);
    } else if matches!(finish_reason, Some(FinishReason::Stop)) {
        finish_reason.replace(FinishReason::ToolCalls);
    }
    Ok((
        my_messages,
        finish_reason.ok_or(anyhow!("{stage_name} task finish reason not assigned"))?,
    ))
}

pub fn node_chain_work_runner(
    task_id: Weak<Uuid>,
    stage_name: &str,
    auto_approved: &Vec<String>,
    mut toolcall_job_rcv: tokio::sync::mpsc::UnboundedReceiver<WorkRunnerEvent>,

    coding_info: &Arc<RwLock<UserCodingInfo>>,
    llm: &Weak<WorkLLMManager>,
    tools: &Weak<WorkToolManager>,
    messager: &Weak<RwLock<dyn MessageOwner>>,
    evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
) -> tokio::task::JoinHandle<(i32, String, Vec<ChatCompletionRequestMessage>)> {
    let weak_evt_sndr = evt_sender.clone();
    let llm = llm.clone();
    let workspace0 = coding_info.clone();
    let tools = tools.clone();
    let auto_approved = auto_approved.clone();
    let messager = messager.clone();
    let stage_name0 = stage_name.to_owned();
    tokio::task::spawn(async move {
        let mut tool_req_msg: Vec<ChatCompletionMessageToolCall> = vec![];
        let mut tool_res_msg: Vec<ChatCompletionRequestMessage> = vec![];
        let mut result_msg: Vec<ChatCompletionRequestMessage> = vec![];
        let mut followup_msg = vec![];
        let mut task_idv: Uuid = Uuid::nil();
        let stage_quit_fn_name = agent_stage_toolchain_name();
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
            let (workspace, lang) = if let Ok(w) = tokio_read_lock!(workspace0, 10000) {
                (w.get_work_workspace(), w.get_lang())
            } else {
                break (-2, "Preference dropped".to_owned());
            };
            match tokio_rcv_lock!(toolcall_job_rcv, *TOOKCALL_TIMEOUT) {
                Ok(Some(WorkRunnerEvent::ToolCall(WorkRunnerToolCallEvent {
                    id,
                    tool_id,
                    tool_name,
                    tool_arg,
                    toolcall,
                    mut confirm,
                }))) => {
                    if !auto_approved.contains(&tool_name) && tool_name != stage_quit_fn_name {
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
                            log::debug!(target:"debug"," {stage_name0} {ICON_TOOLCALL} confirm {tool_name}: {type_}, {feedback}");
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
                                    if let Ok(s) = ChatCompletionRequestUserMessageArgs::default()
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
                        log::debug!(target:"debug","{stage_name0} {ICON_TOOLCALL} auto approve {tool_name}");
                    }
                    let _ = evt_sndr.send(WorkEvent::Progress {
                        tid: task_idv,
                        progress: format!("Assistant invoking <{tool_name}>",),
                    });
                    log::debug!(target:"debug","{stage_name0} {ICON_TOOLCALL} invoking {tool_name}");
                    let Some(strong_tools) = tools.upgrade() else {
                        break (-3, format!("tools released for node_chain_work_runner"));
                    };
                    // 如果以mcp_开头，则为mcp工具
                    let tool_result = if tool_name.starts_with("mcp_") {
                        strong_tools
                            .call_mcp_tool(Some(&tool_id), &tool_name, &tool_arg)
                            .await
                            .map(|v| serde_json::to_string(&v).unwrap_or("".to_owned()))
                            .map(|v| ToolOutput::new(v, None))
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
                                &strong_tools,
                                &messager,
                                &evt_sndr
                            ),
                            *TOOKCALL_TIMEOUT
                        )
                    };
                    drop(strong_tools);

                    match tool_result {
                        Ok(ToolOutput { output, commit }) => {
                            if tool_name == stage_quit_fn_name
                                && AgentStageParam::is_success(&output)
                            {
                                break (1, "llm mark to finish".to_owned());
                            }
                            // log::debug!("running {tool_name} result {v}");
                            log::debug!(target:"debug","{stage_name0} {ICON_TOOLCALL} tool {tool_name} result: {output}");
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
                            log::debug!(target:"debug","{stage_name0} {ICON_TOOLCALL} tool {tool_name} error: {err}");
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
        log::debug!("Quitting {stage_name0} chain_work_pool {task_idv} from {reason:?}",);
        (code, reason, result_msg)
    })
}
