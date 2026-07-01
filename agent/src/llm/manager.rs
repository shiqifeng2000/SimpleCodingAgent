//! `work` 为工作模块，负责agent的具体的工作流
//!
//! agent的worker基于标准的4大组件，消息管理模块，大模型管理模块，工作流控制模块和工具链管理模块
use crate::{
    prompt::{
        CorrectedParam, SUMMARY_CHAT_PROMPT, SYSTEM_PROMPT, WHOTOSPEAK_PROMPT,
        get_param_correction_prompt, get_summary_prompt, get_unescape_prompt,
    },
    tools::manager::{INNER_TOOLS, WorkToolManager},
    utils::ICON_ASSITANT,
    work::{MetaConfig, WorkEvent},
    workflow::manager::{WorkRunnerEvent, WorkRunnerToolCallEvent},
};
use anyhow::{Ok, Result, anyhow};
use async_openai::{
    config::OpenAIConfig,
    types::{
        ChatCompletionMessageToolCall, ChatCompletionRequestAssistantMessage,
        ChatCompletionRequestAssistantMessageArgs, ChatCompletionRequestAssistantMessageContent,
        ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
        ChatCompletionRequestUserMessageArgs, ChatCompletionResponseMessage,
        ChatCompletionResponseStream, ChatCompletionTool, ChatCompletionToolArgs,
        ChatCompletionToolType, CompletionUsage, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs, CreateChatCompletionResponse, FinishReason, FunctionCall,
        FunctionObjectArgs,
    },
};
use common::{
    tokio_read_lock,
    utils::{LLM_CONTINURATION, MAX_TOKEN, OPENAI_API_KEY, OPENAI_BASE_URL, PLAN_MODEL},
};
use futures::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};
use std::{str::FromStr, time::Instant};
use tokio::sync::RwLock;
use uuid::Uuid;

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
                .content(SUMMARY_CHAT_PROMPT.clone())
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
                .content(SYSTEM_PROMPT.clone())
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
                .content(WHOTOSPEAK_PROMPT.clone())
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

    pub async fn node_request(
        &self,
        messages: Vec<ChatCompletionRequestMessage>,
        model: Option<String>,
        tool_names: &Vec<String>,
    ) -> Result<Vec<ChatCompletionResponseMessage>> {
        let mut request_arg = CreateChatCompletionRequestArgs::default();
        let model = if let Some(v) = model {
            v
        } else {
            let model_arc = self.model.upgrade().ok_or(anyhow!(
                "model weak ptr upgrade failed for summary_tool_output"
            ))?;
            tokio_read_lock!(model_arc, 10000)?.clone()
        };
        request_arg
            .max_tokens(32768u32)
            .model(&model)
            .messages(messages);
        let mut tools = vec![];
        for name in tool_names {
            if let Some(inner_tool) = INNER_TOOLS.get(name) {
                let mut foa = FunctionObjectArgs::default();
                foa.name(inner_tool.name.clone());
                if let Some(des) = &inner_tool.description {
                    foa.description(des.clone());
                }
                let fo = foa.parameters(inner_tool.input_schema.clone()).build()?;
                let foa = ChatCompletionToolArgs::default()
                    .r#type(ChatCompletionToolType::Function)
                    .function(fo)
                    .build()?;
                tools.push(foa);
            }
        }
        if !tools.is_empty() {
            request_arg.tools(tools);
        }
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        let request = request_arg.build()?;
        let response = self.chat_request(request).await?;

        Ok(response.choices.into_iter().map(|v| v.message).collect())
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
    pub async fn build_openai_request(
        &self,
        messages: Vec<ChatCompletionRequestMessage>,
        tools: &Vec<ChatCompletionTool>,
        custom_model: Option<String>,
        max_token: Option<u32>,
    ) -> Result<CreateChatCompletionRequest> {
        let mut default_request_arg = CreateChatCompletionRequestArgs::default();
        let model = match custom_model {
            Some(v) => v,
            None => {
                let model_arc = self.model.upgrade().ok_or(anyhow!("model dropped"))?;
                tokio_read_lock!(model_arc, 10000)?.clone()
            }
        };

        let request_arg = default_request_arg
            .model(model)
            .max_tokens(max_token.unwrap_or(*MAX_TOKEN as u32))
            .messages(messages)
            .tools(tools.clone());
        if let Some(m) = self.get_meta() {
            request_arg.metadata(m);
        }
        Ok(request_arg.build()?)
    }

    /// 包含埋点的stream工具，会不断收集流式数据，将http event转为工具链需要的WorkRunnerEvent，并在一个工具数据集齐后发送WorkEvent
    pub async fn stream_workflow(
        &self,
        messages: Vec<ChatCompletionRequestMessage>,
        task_id: Weak<Uuid>,
        toolcall_job_sender: tokio::sync::mpsc::UnboundedSender<WorkRunnerEvent>,
        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
        tools: &Vec<ChatCompletionTool>,
        auto_approved: &Vec<String>,
        custom_model: Option<String>,
        max_token: Option<u32>,
    ) -> Result<(Option<FinishReason>, Vec<ChatCompletionRequestMessage>)> {
        let request = self
            .build_openai_request(messages, tools, custom_model, max_token)
            .await?;
        let mut stream = self.chat_stream(request.clone()).await?;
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
        let mut check_time = Instant::now();
        let mut evt_sender1 = evt_sender.upgrade().ok_or(anyhow!(
            "evt_sender weak ptr upgrade failed for chain_stream_work"
        ))?;
        'outer: loop {
            if check_time.elapsed().as_secs() > 2 {
                if task_id.upgrade().is_none() {
                    log::info!("Streamer task {task_idv} force end");
                    return Ok((Some(FinishReason::Stop), assist_inputs));
                }
                if toolcall_job_sender.is_closed() {
                    return Err(anyhow!("Task {task_idv} runner shutdown"));
                }
                evt_sender1 = evt_sender.upgrade().ok_or(anyhow!(
                    "evt_sender weak ptr upgrade failed for chain_stream_work"
                ))?;
                check_time = Instant::now();
            }

            if let Some(result) = stream.next().await {
                if let Err(e) = &result {
                    let _ = evt_sender1.send(WorkEvent::Error {
                        tid: task_idv,
                        reason: format!("{}", e.to_string()),
                        retrying: Some(true),
                    });
                    if stream_patience == 0 {
                        return Ok((None, assist_inputs));
                    }
                    stream = self.chat_stream(request.clone()).await?;
                    toolcall_cache.clear();
                    stream_patience -= 1;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                let response = result?;
                let id = response.id;
                for chat_choice in response.choices {
                    if let Some(content_piece) = &chat_choice.delta.content {
                        if !content_piece.is_empty() {
                            assist_res_cache.push_str(content_piece);
                            let _ =
                                evt_sender1.send(WorkEvent::content(task_idv, &id, content_piece));
                        }
                    }
                    if let Some(tool_calls) = chat_choice.delta.tool_calls {
                        for tool_call_chunk in tool_calls.into_iter() {
                            let key = (id.clone(), chat_choice.index, tool_call_chunk.index);
                            let tool_call_data = tool_call_chunk.clone();

                            let states_lock = &mut toolcall_cache;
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
                                        arguments: "".to_owned(),
                                    },
                                }
                            });
                            if let Some(arguments) = tool_call_chunk
                                .function
                                .as_ref()
                                .and_then(|f| f.arguments.as_ref())
                            {
                                let _ = evt_sender1.send(WorkEvent::toolcall(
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
                                        let _ = evt_sender1.send(WorkEvent::toolcall(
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
                                            let _ = evt_sender1.send(WorkEvent::toolcall_confirm(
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
                        match finish_reason1 {
                            FinishReason::ToolCalls => {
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
                                        let _ = evt_sender1.send(WorkEvent::toolcall(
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
                                            let _ = evt_sender1.send(WorkEvent::toolcall_confirm(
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
        messages: Vec<ChatCompletionRequestMessage>,
        task_id: Weak<Uuid>,
        toolcall_job_sender: tokio::sync::mpsc::UnboundedSender<WorkRunnerEvent>,
        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
        tools: &Vec<ChatCompletionTool>,
        _auto_approved: &Vec<String>,
        custom_model: Option<String>,
        max_token: Option<u32>,
    ) -> Result<Option<FinishReason>> {
        let request = self
            .build_openai_request(messages, tools, custom_model, max_token)
            .await?;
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
            let evt_sender = evt_sender.upgrade().ok_or(anyhow!(
                "evt_sender weak ptr upgrade failed for chain_http_work"
            ))?;
            // let response = self.chat_request(request.clone()).await?;
            let response: CreateChatCompletionResponse =
                match self.chat_request(request.clone()).await {
                    Err(e) => {
                        let _ = evt_sender.send(WorkEvent::Error {
                            tid: task_idv,
                            reason: format!("{}", e.to_string()),
                            retrying: Some(true),
                        });
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                    std::result::Result::Ok(v) => v,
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
