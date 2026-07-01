use crate::{
    llm::manager::WorkLLMManager,
    tools::{
        AgentStageState, TodoWriteParam, agent_stage_toolchain_name, manager::WorkToolManager,
        todo_write_toolchain_name,
    },
    utils::UserCodingInfo,
    work::{MessageOwner, WorkEvent},
    workflow::{
        self, NODE_ROLE_ASSISTANT,
        graph::{DAGNode, DAGNodeOutput},
        manager::{node_execute, node_state},
    },
};
use anyhow::{Result, anyhow};
use async_openai::types::{
    ChatCompletionRequestAssistantMessage, ChatCompletionRequestMessage,
    ChatCompletionRequestToolMessage, ChatCompletionRequestToolMessageContent,
};
use async_trait::async_trait;
use common::{elogger, tokio_read_lock};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

pub const STAGE_NAME: &str = "analysis";
pub const STAGE_PROMOT: &str = r#"You are in the PLANNING stage.

Using the analysis results, construct a clear implementation plan.

Rules:

1. The plan must strictly follow project conventions discovered earlier.
2. Do not introduce new dependencies unless verified in the project.
3. Break work into atomic steps.
4. Include verification strategy if possible (tests, build checks, linting).

Output format:

Implementation Plan

1. Step description
2. Step description
3. Step description

Verification Plan

- build command
- test command
- lint command

Do not perform any actions yet.
"#;

#[derive(Clone)]
pub struct PlanNode {
    // aid: Arc<RwLock<Uuid>>,
    name: String,
    prompt: String,
    coding_info: Arc<RwLock<UserCodingInfo>>,
    global_model: Weak<RwLock<String>>,
    messager: Weak<RwLock<dyn MessageOwner>>,
    llm: Weak<WorkLLMManager>,
    tools: Weak<WorkToolManager>,
    evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,

    skill_tools: Vec<String>,
    local_model: Option<String>,
}
impl PlanNode {
    pub fn new(
        name: Option<String>,
        prompt: Option<String>,
        coding_info: &Arc<RwLock<UserCodingInfo>>,
        messager: &Weak<RwLock<dyn MessageOwner>>,
        llm: &Weak<WorkLLMManager>,
        tools: &Weak<WorkToolManager>,
        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
    ) -> Result<Self> {
        // let messager = Arc::downgrade(messager);
        let messager = messager.clone();
        let (global_model, llm) = {
            let strong_llm = llm
                .upgrade()
                .ok_or(anyhow!("llm model dropped for analysis_node_new"))?;
            (strong_llm.model.clone(), llm.clone())
        };
        let tools = tools.clone();

        Ok(Self {
            // aid: aid.clone(),
            name: name.unwrap_or(STAGE_NAME.to_owned()),
            prompt: prompt.unwrap_or(STAGE_PROMOT.to_owned()),
            coding_info: coding_info.clone(),
            global_model,
            messager,
            llm,
            tools,
            evt_sender: evt_sender.clone(),
            skill_tools: vec![todo_write_toolchain_name(), agent_stage_toolchain_name()],
            local_model: None,
        })
    }
}

#[async_trait]
impl DAGNode for PlanNode {
    fn get_name(&self) -> String {
        self.name.clone()
    }
    fn set_name(&mut self, name: &str) {
        self.name = name.to_owned();
    }
    fn get_prompt(&self) -> String {
        self.prompt.clone()
    }
    fn set_prompt(&mut self, prompt: &str) {
        self.prompt = prompt.to_owned()
    }
    async fn get_model(&self) -> Result<String> {
        if let Some(v) = &self.local_model {
            return Ok(v.clone());
        }
        let model_arc = self
            .global_model
            .upgrade()
            .ok_or(anyhow!("llm model dropped"))?;
        Ok(tokio_read_lock!(model_arc, 10000)?.clone())
    }
    /// 设置模型只能设置本地模型，不能设置全局model
    fn set_model(&mut self, model: &str) -> Result<()> {
        self.local_model.replace(model.to_owned());
        Ok(())
    }
    // async fn get_coding_info(&self) -> Result<UserCodingInfo> {
    //     Ok(tokio_read_lock!(self.coding_info, 10000)?.clone())
    // }
    async fn execute(&self, task_id: &Weak<Uuid>, context: &Vec<DAGNodeOutput>) -> DAGNodeOutput {
        let tid = if let Some(tid) = task_id.upgrade() {
            *tid
        } else {
            return DAGNodeOutput::stop(STAGE_NAME, NODE_ROLE_ASSISTANT, "task end", None);
        };

        let Some(analysis) = context
            .iter()
            .find(|v| v.name == workflow::analysis::STAGE_NAME)
        else {
            return DAGNodeOutput::fail(STAGE_NAME, NODE_ROLE_ASSISTANT, "analysis empty", None);
        };
        let Ok(model) = self.get_model().await else {
            return DAGNodeOutput::fail(STAGE_NAME, NODE_ROLE_ASSISTANT, "Model get failed", None);
        };
        let Some(strong_evt_sender) = self.evt_sender.upgrade() else {
            return DAGNodeOutput::fail(
                STAGE_NAME,
                NODE_ROLE_ASSISTANT,
                "Event reporter get failed",
                None,
            );
        };
        let _ = strong_evt_sender.send(WorkEvent::progress(tid, "Assistat analyzing"));

        let (messages, summary) = match node_execute(
            task_id,
            &analysis.desc,
            STAGE_NAME,
            &self.coding_info,
            &model,
            Some(self.skill_tools.clone()),
            &self.llm,
            &self.tools,
            &self.messager,
            &self.evt_sender,
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                return DAGNodeOutput::fail(STAGE_NAME, NODE_ROLE_ASSISTANT, &e.to_string(), None);
            }
        };

        match node_state(&messages) {
            AgentStageState::Completed => {
                let mut agent_stage_output = DAGNodeOutput::fail(
                    STAGE_NAME,
                    NODE_ROLE_ASSISTANT,
                    "Plan state missing todo toolcall",
                    None,
                );

                let todo_tool_name = todo_write_toolchain_name();
                let mut todo_tool_id = None;
                let mut todo_tool_result = None;
                for m in &messages {
                    if let ChatCompletionRequestMessage::Assistant(
                        ChatCompletionRequestAssistantMessage {
                            tool_calls: Some(tool_calls),
                            ..
                        },
                    ) = m
                    {
                        if let Some(t) = tool_calls
                            .iter()
                            .find(|v| v.function.name == todo_tool_name)
                        {
                            todo_tool_id.replace(t.id.clone());
                        }
                    }
                    if let ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                        tool_call_id,
                        content: ChatCompletionRequestToolMessageContent::Text(t),
                        ..
                    }) = m
                    {
                        if todo_tool_id
                            .as_ref()
                            .map(|s| s.eq(tool_call_id))
                            .unwrap_or(false)
                        {
                            todo_tool_result =
                                elogger!(serde_json::from_str::<TodoWriteParam>(&t)).ok();
                        }
                    }
                }
                if let Some(param) = todo_tool_result {
                    agent_stage_output = DAGNodeOutput::success(
                        STAGE_NAME,
                        NODE_ROLE_ASSISTANT,
                        &summary,
                        elogger!(serde_json::to_value(param)).ok(),
                    )
                }
                agent_stage_output
            }
            AgentStageState::Continue => DAGNodeOutput::fail(
                STAGE_NAME,
                NODE_ROLE_ASSISTANT,
                "Plan state should not be continue",
                None,
            ),
            AgentStageState::Broken => DAGNodeOutput::stop(
                STAGE_NAME,
                NODE_ROLE_ASSISTANT,
                "Plan state is broken",
                None,
            ),
        }
    }
}
