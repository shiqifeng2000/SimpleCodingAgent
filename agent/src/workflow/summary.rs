use crate::llm::manager::WorkLLMManager;
use crate::work::{MessageOwner, WorkEvent};
use crate::workflow::NODE_ROLE_USER;
use crate::workflow::graph::{DAGNode, DAGNodeOutput};
use anyhow::{Result, anyhow};
use async_openai::types::ChatCompletionRequestMessage;
use async_trait::async_trait;
use common::{elogger, tokio_read_lock, tokio_write_lock};
use std::sync::Weak;
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

pub const STAGE_NAME: &str = "summary";
pub const STAGE_PROMOT: &str = r#"You are in the FINAL SUMMARY stage.

Objective:
Provide the final result of the workflow.

Rules:

1. Be concise.
2. Focus only on the outcome.
3. Do not repeat internal reasoning.

Output format:

Task Completed

Changes:
- file1
- file2

Verification:
- build status
- test status

Next Actions (optional):
- recommended follow-ups
"#;

#[derive(Clone)]
pub struct SummaryNode {
    // aid: Arc<RwLock<Uuid>>,
    name: String,
    prompt: String,
    // coding_info: Arc<RwLock<UserCodingInfo>>,
    global_model: Weak<RwLock<String>>,
    // evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
    messager: Weak<RwLock<dyn MessageOwner>>,
    // llm: Weak<WorkLLMManager>,
    // tools: Weak<WorkToolManager>,
    // skill_tools: Vec<String>,
    local_model: Option<String>,
    evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
}
impl SummaryNode {
    pub fn new(
        name: Option<String>,
        prompt: Option<String>,
        // coding_info: &Arc<RwLock<UserCodingInfo>>,
        messager: &Weak<RwLock<dyn MessageOwner>>,
        llm: &Weak<WorkLLMManager>,
        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
    ) -> Result<Self> {
        // let messager = Arc::downgrade(messager);
        // let model = llm.model.clone();
        let global_model = {
            let strong_llm = llm
                .upgrade()
                .ok_or(anyhow!("llm model dropped for analysis_node_new"))?;
            strong_llm.model.clone()
        };
        // let tools = Arc::downgrade(tools);
        // let evt_sender = evt_sender.downgrade();

        Ok(Self {
            // aid: aid.clone(),
            name: name.unwrap_or(STAGE_NAME.to_owned()),
            prompt: prompt.unwrap_or(STAGE_PROMOT.to_owned()),
            // coding_info: coding_info.clone(),
            global_model: global_model.clone(),
            messager: messager.clone(),
            // llm,
            // tools,
            evt_sender: evt_sender.clone(),
            // skill_tools: vec![],
            local_model: None,
        })
    }
}

#[async_trait]
impl DAGNode for SummaryNode {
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
            return DAGNodeOutput::stop(STAGE_NAME, NODE_ROLE_USER, "task end", None);
        };
        let history: Vec<ChatCompletionRequestMessage> = context
            .into_iter()
            .map(|v| v.clone().try_into())
            .filter(|v| v.is_ok())
            .map(|v| v.unwrap())
            .collect();
        let Some(strong_evt_sender) = self.evt_sender.upgrade() else {
            return DAGNodeOutput::fail(
                STAGE_NAME,
                NODE_ROLE_USER,
                "Event reporter get failed",
                None,
            );
        };
        let _ = strong_evt_sender.send(WorkEvent::progress(tid, "Assistat summarizing"));
        let Some(strong_messager) = self.messager.upgrade() else {
            return DAGNodeOutput::fail(
                STAGE_NAME,
                NODE_ROLE_USER,
                "messager model dropped, maybe session got terminated",
                None,
            );
        };
        // let _ = elogger!(
        //     strong_messager
        //         .memorize_task(tid, input_messages.clone(), Some(summary.clone()))
        //         .await
        // );
        // if let Some(usage1) = usage {
        //     let _ = strong_evt_sender.send(WorkEvent::usage(task_id1, usage1));
        // }

        match tokio_write_lock!(strong_messager, 10000) {
            Ok(mut v) => {
                let _ = elogger!(v.memorize_task(tid, history, None).await);
                // if elogger!(v.memorize_task(tid, history, None).await) {
                //     let _ = evt_sender1.send(WorkEvent::usage(tid, usage));
                // }
                DAGNodeOutput::fail(
                    STAGE_NAME,
                    NODE_ROLE_USER,
                    "task succeed and summarized",
                    None,
                )
            }
            Err(e) => DAGNodeOutput::fail(STAGE_NAME, NODE_ROLE_USER, &e.to_string(), None),
        }
    } // async fn get_model(&self) -> Result<String> {
    //     let model_arc = self.model.upgrade().ok_or("llm model dropped")?;
    //     Ok(tokio_read_lock!(model_arc, 10000)?.clone())
    // }
    // async fn set_prompt(&mut self, prompt: &str) {
    //     self.prompt = prompt.to_owned()
    // }
}
