use crate::tools::{
    agent_stage_toolchain_desc, agent_stage_toolchain_name, agent_stage_toolchain_schema,
    glob_toolchain_desc, glob_toolchain_name, glob_toolchain_schema, list_directory_toolchain_desc,
    list_directory_toolchain_name, list_directory_toolchain_schema, read_file_toolchain_desc,
    read_file_toolchain_name, read_file_toolchain_schema, replace_toolchain_desc,
    replace_toolchain_name, replace_toolchain_schema, search_file_content_toolchain_desc,
    search_file_content_toolchain_name, search_file_content_toolchain_schema,
    shell::{
        run_shell_command_toolchain_desc, run_shell_command_toolchain_name,
        run_shell_command_toolchain_schema,
    },
    todo_write_toolchain_desc, todo_write_toolchain_name, todo_write_toolchain_schema,
    web_fetch_toolchain_desc, web_fetch_toolchain_name, web_fetch_toolchain_schema,
    write_file_toolchain_desc, write_file_toolchain_name, write_file_toolchain_schema,
};
use anyhow::{Result, anyhow};
use common::{elogger, tokio_rcv_lock, tokio_read_lock, tokio_write_lock, utils::MCP_CONFIG};
use lazy_static::lazy_static;
use mcp::client::{McpManager, McpResponse, McpResponseContent};
use rmcp::model::{CallToolResult, GetPromptResult, Prompt};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    hash::{Hash, Hasher},
    sync::Arc,
    time::Duration,
};
use tokio::sync::RwLock;

lazy_static! {
    pub static ref INNER_TOOLS: HashMap<String, AgentTool> = {
        let mut hash = HashMap::new();
        let list_directory_toolchain_name = list_directory_toolchain_name();
        let list_directory_toolchain_tool = AgentTool::new(
            &list_directory_toolchain_name,
            Some(list_directory_toolchain_desc()),
            list_directory_toolchain_schema(),
            None,
            None,
        );
        hash.insert(list_directory_toolchain_name, list_directory_toolchain_tool);

        let read_file_toolchain_name = read_file_toolchain_name();
        let read_file_toolchain_tool = AgentTool::new(
            &read_file_toolchain_name,
            Some(read_file_toolchain_desc()),
            read_file_toolchain_schema(),
            None,
            None,
        );
        hash.insert(read_file_toolchain_name.clone(), read_file_toolchain_tool);
        let search_file_content_toolchain_name = search_file_content_toolchain_name();
        let search_file_content_toolchain_tool = AgentTool::new(
            &search_file_content_toolchain_name,
            Some(search_file_content_toolchain_desc()),
            search_file_content_toolchain_schema(),
            None,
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
            None,
        );
        hash.insert(glob_toolchain_name.clone(), glob_toolchain_tool);
        let replace_toolchain_name = replace_toolchain_name();
        let replace_toolchain_tool = AgentTool::new(
            &replace_toolchain_name,
            Some(replace_toolchain_desc()),
            replace_toolchain_schema(),
            None,
            None,
        );
        hash.insert(replace_toolchain_name, replace_toolchain_tool);
        let write_file_toolchain_name = write_file_toolchain_name();
        let write_file_toolchain_tool = AgentTool::new(
            &write_file_toolchain_name,
            Some(write_file_toolchain_desc()),
            write_file_toolchain_schema(),
            None,
            None,
        );
        hash.insert(write_file_toolchain_name, write_file_toolchain_tool);
        let web_fetch_toolchain_name = web_fetch_toolchain_name();
        let web_fetch_toolchain_tool = AgentTool::new(
            &web_fetch_toolchain_name,
            Some(web_fetch_toolchain_desc()),
            web_fetch_toolchain_schema(),
            None,
            None,
        );
        hash.insert(web_fetch_toolchain_name, web_fetch_toolchain_tool);
        let run_shell_command_toolchain_name = run_shell_command_toolchain_name();
        let run_shell_command_toolchain_tool = AgentTool::new(
            &run_shell_command_toolchain_name,
            Some(run_shell_command_toolchain_desc()),
            run_shell_command_toolchain_schema(),
            None,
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
            None,
        );
        hash.insert(todo_write_toolchain_name, todo_write_toolchain_tool);

        let agent_stage_toolchain_name = agent_stage_toolchain_name();
        let agent_stage_toolchain_tool = AgentTool::new(
            &agent_stage_toolchain_name,
            Some(agent_stage_toolchain_desc()),
            agent_stage_toolchain_schema(),
            None,
            None,
        );
        hash.insert(agent_stage_toolchain_name, agent_stage_toolchain_tool);

        hash
    };
}

#[derive(Clone)]
pub struct WorkToolManager {
    inner_tools: HashMap<String, AgentTool>,
    custom_tools: HashMap<String, AgentTool>,
    tool_states: Arc<RwLock<HashSet<ToolState>>>,
    mcp: Arc<McpManager>,
}
impl WorkToolManager {
    pub fn new(mcp_config: &Option<String>) -> Self {
        let hash = INNER_TOOLS.clone();
        let mcp = McpManager::new(mcp_config.as_ref().unwrap_or(&*MCP_CONFIG));

        Self {
            inner_tools: hash,
            custom_tools: HashMap::new(),
            mcp: Arc::new(mcp),
            tool_states: Arc::new(RwLock::new(HashSet::new())),
        }
    }
    pub fn list_inner_tools(&self) -> HashMap<String, AgentTool> {
        self.inner_tools.clone()
    }
    pub async fn list_mcp_tools(&self) -> Result<HashMap<String, Vec<AgentTool>>> {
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
                            None,
                        )
                    })
                    .collect::<Vec<AgentTool>>();
                (k, tools)
            })
            .collect::<HashMap<String, Vec<AgentTool>>>();
        Ok(result)
    }
    pub async fn list_mcp_prompts(&self) -> Result<HashMap<String, Vec<Prompt>>> {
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
    pub fn get_custom_tool(&self, tool_name: &str) -> Option<AgentTool> {
        self.custom_tools.get(tool_name).map(|v| v.clone())
    }
    pub fn register_tool(&mut self, agent_tool: AgentTool) {
        self.custom_tools
            .insert(agent_tool.name.clone(), agent_tool);
    }
    pub async fn get_mcp_tool(&self, tool_name: &str) -> Option<AgentTool> {
        self.mcp
            .get_tool(tool_name)
            .await
            .unwrap_or(None)
            .map(|v| v.into())
    }
    pub async fn get_mcp_prompt(&self, id: &Option<String>, arg: &str) -> Option<GetPromptResult> {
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
    pub async fn call_mcp_tool(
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
    pub async fn list_enabled_tools(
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
    pub async fn list_tool_state(&self) -> HashSet<ToolState> {
        tokio_read_lock!(self.tool_states, 10000)
            .map(|v| v.clone())
            .unwrap_or(HashSet::new())
    }
    pub async fn set_tool_states(&self, tools: Vec<ToolState>) {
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

#[derive(Clone, Serialize, Debug)]
pub struct AgentTool {
    /// The name of the tool
    pub name: String,
    pub description: Option<String>,
    pub input_schema: serde_json::Value,
    pub output_schema: Option<serde_json::Value>,

    /// custom c function
    #[serde(skip)]
    pub function: Option<AgentToolFn>,
}
pub type AgentToolFn =
    unsafe extern "C" fn(input: *const i8, output: *mut i8, output_len: *mut usize);

impl AgentTool {
    pub fn new(
        name: &str,
        description: Option<String>,
        input_schema: serde_json::Value,
        output_schema: Option<serde_json::Value>,
        function: Option<AgentToolFn>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            description,
            input_schema,
            output_schema,
            function, // auto_approve: true,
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
            function: None, // auto_approve: true,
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
