use anyhow::Result;
use rmcp::{
    RoleClient, ServiceExt,
    model::{InitializeResult, Prompt, Tool},
    service::RunningService,
    transport::ConfigureCommandExt,
};
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::HashMap, path::Path, process::Stdio};

#[derive(Debug, Serialize, Deserialize)]
pub struct Config {
    #[serde(rename = "openaiKey")]
    pub openai_key: Option<String>,
    #[serde(rename = "chatUrl")]
    pub chat_url: Option<String>,
    #[serde(rename = "mcpServers")]
    pub mcp_servers: Option<HashMap<Cow<'static, str>, McpServerConfig>>,
    #[serde(rename = "modelName")]
    pub model_name: Option<String>,
    pub proxy: Option<bool>,
    #[serde(rename = "supportTool")]
    pub support_tool: Option<bool>,
}

// #[derive(Debug, Serialize, Deserialize)]
// pub struct McpConfig {
//     pub server: HashMap<Cow<'static, str>, McpServerConfig>,
// }

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct McpServerConfig {
    #[serde(flatten)]
    pub transport: McpServerTransportConfig,
    pub disabled: Option<bool>,
    pub timeout: Option<u32>,
    #[serde(rename = "type")]
    pub type_: Option<Cow<'static, str>>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged, rename_all = "lowercase")]
pub enum McpServerTransportConfig {
    Streamable {
        url: String,
    },
    Sse {
        url: String,
    },
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        envs: HashMap<String, String>,
    },
}

impl McpServerTransportConfig {
    pub async fn start(&self) -> Result<RunningService<RoleClient, ()>> {
        let client = match self {
            McpServerTransportConfig::Streamable { url } => {
                let transport =
                    rmcp::transport::StreamableHttpClientTransport::from_uri(url.to_string());
                ().serve(transport).await?
            }
            McpServerTransportConfig::Sse { url } => {
                let transport =
                    rmcp::transport::sse_client::SseClientTransport::start(url.to_owned()).await?;
                ().serve(transport).await?
            }
            McpServerTransportConfig::Stdio {
                command,
                args,
                envs,
            } => {
                let transport = rmcp::transport::child_process::TokioChildProcess::new(
                    tokio::process::Command::new(command).configure(|cmd| {
                        cmd.args(args)
                            .envs(envs)
                            .stderr(Stdio::inherit())
                            .stdout(Stdio::inherit());
                    }),
                )?;
                ().serve(transport).await?
            }
        };
        Ok(client)
    }
}

impl Config {
    pub async fn load(path: impl AsRef<Path>) -> Result<Self> {
        let content = tokio::fs::read_to_string(path).await?;
        // let config: Self = toml::from_str(&content)?;
        let config: Self = serde_json::from_str(&content)?;
        Ok(config)
    }

    pub async fn create_mcp_clients(
        &self,
    ) -> Result<HashMap<String, (Option<RunningService<RoleClient, ()>>, McpServerConfig)>> {
        let mut clients = HashMap::new();

        if let Some(mcp_config) = &self.mcp_servers {
            for (name, server) in mcp_config {
                if !server.disabled.unwrap_or(false) {
                    clients.insert(
                        name.to_string(),
                        (server.transport.start().await.ok(), server.clone()),
                    );
                }
            }
        }

        Ok(clients)
    }
}

#[derive(Clone, Serialize, Debug, Default)]
pub struct McpServerInfo {
    pub name: String,
    pub instruction: Option<String>,
    pub disabled: bool,
    pub unavailable: bool,
    pub prompts: Vec<Prompt>,
    pub tools: Vec<Tool>,
}

impl From<&InitializeResult> for McpServerInfo {
    fn from(rst: &InitializeResult) -> Self {
        Self {
            name: rst.server_info.name.clone(),
            instruction: rst.instructions.clone(),
            disabled: false,
            unavailable: false,
            prompts: vec![],
            tools: vec![],
        }
    }
}
