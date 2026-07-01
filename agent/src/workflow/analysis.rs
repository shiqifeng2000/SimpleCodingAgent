use crate::tools::{
    AgentStageState, agent_stage_toolchain_name, glob_toolchain_name,
    list_directory_toolchain_name, read_file_toolchain_name, search_file_content_toolchain_name,
    web_fetch_toolchain_name,
};
use crate::work::WorkEvent;
use crate::workflow::NODE_ROLE_ASSISTANT;
use crate::workflow::graph::{DAGNode, DAGNodeOutput};
use crate::workflow::manager::{node_execute, node_state};
use crate::{
    llm::manager::WorkLLMManager, tools::manager::WorkToolManager, utils::UserCodingInfo,
    work::MessageOwner,
};
use anyhow::{Result, anyhow};
use async_openai::types::{
    ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageContent,
    ChatCompletionRequestMessage,
};
use async_trait::async_trait;
use common::tokio_read_lock;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

pub const STAGE_NAME: &str = "analysis";
pub const STAGE_PROMOT: &str = r#"You are in the ANALYSIS stage.

Objective:
Understand the user's request and gather all necessary project context before proposing a solution.

Rules:

1. Do not modify any files.
2. Do not execute commands that change system state.
3. Use read/search tools to inspect:
   - relevant source files
   - configuration files
   - test files
   - project structure
4. Identify:
   - the problem or requested feature
   - relevant modules/files
   - dependencies or frameworks already used
   - coding conventions

Output requirements:

Provide a structured analysis including:

- Task understanding
- Relevant files/modules
- Existing conventions detected
- Constraints or risks
- Missing information (if any)

Do not propose implementation yet.
"#;

#[derive(Clone)]
pub struct AnalysisNode {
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
impl AnalysisNode {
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
            skill_tools: vec![
                list_directory_toolchain_name(),
                read_file_toolchain_name(),
                search_file_content_toolchain_name(),
                glob_toolchain_name(),
                web_fetch_toolchain_name(),
                agent_stage_toolchain_name(),
            ],
            local_model: None,
        })
    }
}

#[async_trait]
impl DAGNode for AnalysisNode {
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
        let Some(input) = context.last() else {
            return DAGNodeOutput::fail(STAGE_NAME, NODE_ROLE_ASSISTANT, "User input empty", None);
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
            &input.desc,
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
                    "Analysis state missing last message",
                    None,
                );
                let last_assistant_message = messages
                    .into_iter()
                    .map(|v| {
                        let mut result = None;
                        if let ChatCompletionRequestMessage::Assistant(
                            ChatCompletionRequestAssistantMessage {
                                content:
                                    Some(ChatCompletionRequestAssistantMessageContent::Text(text)),
                                ..
                            },
                        ) = v
                        {
                            result.replace(text);
                        }
                        result
                    })
                    .filter(|v| v.is_some())
                    .map(|v| v.unwrap())
                    .last();
                if let Some(text) = last_assistant_message {
                    agent_stage_output = DAGNodeOutput::success(
                        STAGE_NAME,
                        NODE_ROLE_ASSISTANT,
                        &summary,
                        Some(serde_json::Value::String(text)),
                    )
                }
                agent_stage_output
            }
            AgentStageState::Continue => DAGNodeOutput::fail(
                STAGE_NAME,
                NODE_ROLE_ASSISTANT,
                "Analysis state should not be continue",
                None,
            ),
            AgentStageState::Broken => DAGNodeOutput::stop(
                STAGE_NAME,
                NODE_ROLE_ASSISTANT,
                "Analysis state is broken",
                None,
            ),
        }

        // let _ = strong_evt_sender.send(WorkEvent::progress(tid, "Assistat analyzing end"));
        // agent_stage_output
    } // async fn get_model(&self) -> Result<String> {
    //     let model_arc = self.model.upgrade().ok_or("llm model dropped")?;
    //     Ok(tokio_read_lock!(model_arc, 10000)?.clone())
    // }
    // async fn set_prompt(&mut self, prompt: &str) {
    //     self.prompt = prompt.to_owned()
    // }
}
