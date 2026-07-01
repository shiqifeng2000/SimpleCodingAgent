use crate::{
    llm::manager::WorkLLMManager,
    tools::manager::WorkToolManager,
    utils::UserCodingInfo,
    work::{MessageOwner, WorkEvent},
    workflow::{
        self, NODE_ROLE_ASSISTANT, NODE_ROLE_TOOL, NODE_ROLE_USER, analysis::AnalysisNode,
        plan::PlanNode, summary::SummaryNode,
    },
};
use anyhow::{Result, anyhow};
use async_openai::types::{
    ChatCompletionRequestAssistantMessageArgs, ChatCompletionRequestMessage,
    ChatCompletionRequestToolMessageArgs, ChatCompletionRequestUserMessageArgs,
};
use async_trait::async_trait;
use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::visit::EdgeRef;
use serde::Deserialize;
use std::{
    any::Any,
    sync::{Arc, Weak},
};
use tokio::sync::RwLock;
use uuid::Uuid;

pub const START_STAGE_NAME: &str = "start";
pub const STOP_STAGE_NAME: &str = "start";

pub struct WorkflowEngine {
    graph: DiGraph<Box<dyn DAGNode>, DAGEdgeCondition>,
    start_node_idx: NodeIndex,
    end_node_idx: NodeIndex,
    // node_idxs: HashMap<String, NodeIndex>,
    context: Vec<DAGNodeOutput>,

    coding_info: Arc<RwLock<UserCodingInfo>>,
    messager: Weak<RwLock<dyn MessageOwner>>,
    llm: Weak<WorkLLMManager>,
    tools: Weak<WorkToolManager>,
    evt_sender: tokio::sync::broadcast::WeakSender<WorkEvent>,
}

impl WorkflowEngine {
    pub fn new(
        coding_info: &Arc<RwLock<UserCodingInfo>>,

        messager: &Weak<RwLock<dyn MessageOwner>>,
        llm: &Weak<WorkLLMManager>,
        tools: &Weak<WorkToolManager>,
        evt_sender: &tokio::sync::broadcast::WeakSender<WorkEvent>,
    ) -> Result<Self> {
        let mut graph = DiGraph::new();

        // let start_node: Box<dyn DAGNode> = Box::new(AnalysisNode::new(
        //     None,
        //     None,
        //     coding_info,
        //     messager,
        //     llm,
        //     tools,
        //     evt_sender,
        // )?);

        // let end_node: Box<dyn DAGNode> = Box::new(SummaryNode::new(
        //     None,
        //     None,
        //     coding_info,
        //     messager,
        //     llm,
        //     evt_sender,
        // )?);

        let start_node_idx = graph.add_node(Box::new(StartNode::new()) as Box<dyn DAGNode>);
        let end_node_idx = graph.add_node(Box::new(StopNode::new()));

        // graph.add_edge(start_node_idx, end_node_idx, DAGEdgeCondition::Success);

        Ok(Self {
            graph,
            start_node_idx,
            end_node_idx,
            // node_idxs: HashMap::new(),
            context: vec![],

            // tid: tid.clone(),
            coding_info: coding_info.clone(),
            // model: model.clone(),
            evt_sender: evt_sender.clone(),
            messager: messager.clone(),
            llm: llm.clone(),
            tools: tools.clone(),
        })
    }

    fn add_topo(&mut self, config: &DAGConfigWorkflow) -> Result<()> {
        for node in &config.nodes {
            if node.name.eq(workflow::analysis::STAGE_NAME) {
                let analysis_node: Box<dyn DAGNode> = Box::new(AnalysisNode::new(
                    None,
                    None,
                    &self.coding_info,
                    &self.messager,
                    &self.llm,
                    &self.tools,
                    &self.evt_sender,
                )?);
                let _node_idx = self.graph.add_node(analysis_node);
                // self.node_idxs.insert(node.name.clone(), node_idx);
            } else if node.name.eq(workflow::plan::STAGE_NAME) {
                let plan_node: Box<dyn DAGNode> = Box::new(PlanNode::new(
                    None,
                    None,
                    &self.coding_info,
                    &self.messager,
                    &self.llm,
                    &self.tools,
                    &self.evt_sender,
                )?);
                let _node_idx = self.graph.add_node(plan_node);
            } else if node.name.eq(workflow::summary::STAGE_NAME) {
                let summary_node: Box<dyn DAGNode> = Box::new(SummaryNode::new(
                    None,
                    None,
                    &self.messager,
                    &self.llm,
                    &self.evt_sender,
                )?);
                let _node_idx = self.graph.add_node(summary_node);
            }
        }
        for edge in &config.edges {
            if let Some(from_idx) = self.find_node_by_name(&edge.from)
                && let Some(to_idx) = self.find_node_by_name(&edge.to)
            {
                self.graph.add_edge(from_idx, to_idx, edge.condition);
            }
        }
        Ok(())
    }

    fn find_node_by_name(&self, name: &str) -> Option<NodeIndex> {
        self.graph
            .node_indices()
            .find(|&i| self.graph[i].get_name() == name)
    }

    pub async fn execute(&mut self, tid: &Weak<Uuid>, input: &str) -> Result<WorkflowEngineState> {
        // 初始化上下文
        self.context.push(DAGNodeOutput::new(
            workflow::analysis::STAGE_NAME,
            NODE_ROLE_USER,
            DAGEdgeCondition::Always,
            input,
            None,
        ));

        let mut current_nodes = vec![self.start_node_idx];
        let mut current_node_name = self.graph[self.start_node_idx].get_name();
        while !current_nodes.is_empty() {
            let mut next_nodes = vec![];

            for idx in current_nodes {
                let current_node = &self.graph[idx];
                current_node_name = current_node.get_name();
                let output = self.graph[idx].execute(tid, &self.context).await;
                let condition = output.condition;
                self.context.push(output.clone());
                // current_idx = idx;
                // Find all outgoing edges and evaluate conditions
                for edge in self.graph.edges(idx) {
                    // let should_traverse = match edge.weight() {
                    //     DAGEdgeCondition::Always => true,
                    //     DAGEdgeCondition::Success => state == DAGEdgeCondition::Success,
                    //     DAGEdgeCondition::Fail => state == DAGEdgeCondition::Fail,
                    //     DAGEdgeCondition::Continue => state == DAGEdgeCondition::Continue,
                    //     DAGEdgeCondition::Stop => state == DAGEdgeCondition::Stop, // _ => false,
                    //                                                                // EdgeCondition::Custom(cond) => cond(&self.context),
                    // };
                    if *edge.weight() == condition {
                        next_nodes.push(edge.target());
                    }
                }
            }

            current_nodes = next_nodes;
        }

        Ok(WorkflowEngineState::new(
            current_node_name,
            self.context.split_off(0),
        ))
    }
}

#[derive(Default, PartialEq)]
pub struct WorkflowEngineState {
    name: String,
    context: Vec<DAGNodeOutput>,
}
impl WorkflowEngineState {
    pub fn new(name: String, context: Vec<DAGNodeOutput>) -> Self {
        Self { name, context }
    }
}
#[async_trait]
pub trait DAGNode: Sync + Send + Any {
    fn set_name(&mut self, name: &str);
    fn get_name(&self) -> String;
    fn set_prompt(&mut self, prompt: &str);
    fn get_prompt(&self) -> String;
    fn set_model(&mut self, prompt: &str) -> Result<()>;
    async fn get_model(&self) -> Result<String>;
    // async fn get_coding_info(&self) -> Result<UserCodingInfo>;
    async fn execute(&self, task_id: &Weak<Uuid>, context: &Vec<DAGNodeOutput>) -> DAGNodeOutput;
}

/// 各个节点返回的结构体数据
#[derive(Clone, Default, PartialEq)]
pub struct DAGNodeOutput {
    /// 节点的名字
    pub name: String,
    /// 节点角色，目前暂定有 assistant, user, tool 3种, dag 图设计中，暂定不允许tool存在
    pub role: String,
    /// 关键，节点输出的条件分支线
    pub condition: DAGEdgeCondition,
    /// 输出的结构化数据，一般由工具生成，和desc的区别是，该数据是详情，而desc则是摘要
    pub value: Option<serde_json::Value>,
    /// 输出的节点摘要，用于可能的上一步操作的上下文引入，必须包含足够的细节，保证下一步的执行有数据依据，也要保证token被压缩足够小
    pub desc: String,
}
impl DAGNodeOutput {
    pub fn new(
        name: &str,
        role: &str,
        condition: DAGEdgeCondition,
        desc: &str,
        value: Option<serde_json::Value>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition,
            desc: desc.to_owned(),
            value,
        }
    }
    pub fn success(name: &str, role: &str, desc: &str, value: Option<serde_json::Value>) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition: DAGEdgeCondition::Success,
            desc: desc.to_owned(),
            value,
        }
    }
    pub fn fail(name: &str, role: &str, desc: &str, value: Option<serde_json::Value>) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition: DAGEdgeCondition::Fail,
            desc: desc.to_owned(),
            value,
        }
    }
    pub fn stop(name: &str, role: &str, desc: &str, value: Option<serde_json::Value>) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition: DAGEdgeCondition::Stop,
            desc: desc.to_owned(),
            value,
        }
    }
    pub fn continuing(
        name: &str,
        role: &str,
        desc: &str,
        value: Option<serde_json::Value>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition: DAGEdgeCondition::Continue,
            desc: desc.to_owned(),
            value,
        }
    }
    pub fn always(name: &str, role: &str, desc: &str, value: Option<serde_json::Value>) -> Self {
        Self {
            name: name.to_owned(),
            role: role.to_owned(),
            condition: DAGEdgeCondition::Always,
            desc: desc.to_owned(),
            value,
        }
    }
}

impl TryFrom<DAGNodeOutput> for ChatCompletionRequestMessage {
    type Error = anyhow::Error;
    fn try_from(output: DAGNodeOutput) -> Result<Self, Self::Error> {
        let DAGNodeOutput {
            name: _,
            role,
            condition: _,
            desc,
            ..
        } = output;

        let message: ChatCompletionRequestMessage = match role.as_str() {
            NODE_ROLE_ASSISTANT => ChatCompletionRequestAssistantMessageArgs::default()
                .content(desc)
                .build()?
                .into(),
            NODE_ROLE_USER => ChatCompletionRequestUserMessageArgs::default()
                .content(desc)
                .build()?
                .into(),
            NODE_ROLE_TOOL => ChatCompletionRequestToolMessageArgs::default()
                .content(desc)
                .build()?
                .into(),
            _ => {
                return Err(anyhow!("role {role} not support yet"));
            }
        };
        // }== NODE_ROLE_ASSISTANT {
        //     ChatCompletionRequestAssistantMessageArgs::default()
        //         .content(desc)
        //         .build()?
        //         .into()
        // } else if role == NODE_ROLE_USER {
        //     ChatCompletionRequestUserMessageArgs::default()
        //         .content(desc)
        //         .build()?
        //         .into()
        // } else if role == NODE_ROLE_USER {
        //     ChatCompletionRequestUserMessageArgs::default()
        //         .content(desc)
        //         .build()?
        //         .into()
        // } else {
        //     return Err(anyhow!("role {role} not support yet"));
        // };
        Ok(message)
    }
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
pub enum DAGEdgeCondition {
    Always,
    Success,
    Fail,
    Stop,
    Continue,
}

impl Default for DAGEdgeCondition {
    fn default() -> Self {
        Self::Always
    }
}

#[derive(Clone)]
pub struct StartNode {
    name: String,
}
impl StartNode {
    pub fn new() -> Self {
        Self {
            name: START_STAGE_NAME.to_owned(),
        }
    }
}
#[async_trait]
impl DAGNode for StartNode {
    fn get_name(&self) -> String {
        self.name.clone()
    }
    fn set_name(&mut self, name: &str) {
        self.name = name.to_owned();
    }
    fn get_prompt(&self) -> String {
        "".to_owned()
    }
    fn set_prompt(&mut self, _: &str) {}
    async fn get_model(&self) -> Result<String> {
        Ok("".to_owned())
    }
    fn set_model(&mut self, _: &str) -> Result<()> {
        Ok(())
    }
    // async fn get_coding_info(&self) -> Result<UserCodingInfo> {
    //     Ok(UserCodingInfo::default())
    // }
    async fn execute(&self, _: &Weak<Uuid>, _: &Vec<DAGNodeOutput>) -> DAGNodeOutput {
        DAGNodeOutput::default()
    }
}

#[derive(Clone)]
pub struct StopNode {
    name: String,
}
impl StopNode {
    pub fn new() -> Self {
        Self {
            name: STOP_STAGE_NAME.to_owned(),
        }
    }
}
#[async_trait]
impl DAGNode for StopNode {
    fn get_name(&self) -> String {
        self.name.clone()
    }
    fn set_name(&mut self, name: &str) {
        self.name = name.to_owned();
    }
    fn get_prompt(&self) -> String {
        "".to_owned()
    }
    fn set_prompt(&mut self, _: &str) {}
    async fn get_model(&self) -> Result<String> {
        Ok("".to_owned())
    }
    fn set_model(&mut self, _: &str) -> Result<()> {
        Ok(())
    }
    // async fn get_coding_info(&self) -> Result<UserCodingInfo> {
    //     Ok(UserCodingInfo::default())
    // }
    async fn execute(&self, _: &Weak<Uuid>, _: &Vec<DAGNodeOutput>) -> DAGNodeOutput {
        DAGNodeOutput::default()
    }
}

#[derive(Deserialize)]
pub struct DAGConfigWorkflow {
    pub workflow: String,
    pub nodes: Vec<DAGConfigNode>,
    pub edges: Vec<DAGConfigEdge>,
}

#[derive(Deserialize)]
pub struct DAGConfigNode {
    pub name: String,
    #[serde(rename = "type")]
    pub node_type: String,
    pub role: Option<String>,
}

#[derive(Deserialize)]
pub struct DAGConfigEdge {
    pub from: String,
    pub to: String,
    pub condition: DAGEdgeCondition,
}
