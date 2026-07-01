use crate::{
    config::{self, McpServerInfo},
    utils::{self, MCP_PREFIX},
};
use anyhow::{Result, anyhow};
use common::{elogger, tokio_rcv_lock, tokio_read_lock, tokio_write_lock};
use log;
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use rmcp::model::{
    CallToolRequestParam, CallToolResult, GetPromptRequestParam, GetPromptResult, Prompt, Tool,
};
use rmcp::{RoleClient, service::RunningService};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};
use std::sync::Arc;
use std::{collections::HashMap, io::Read, path::Path, sync::Weak, time::Duration};
use tokio::{sync::RwLock, time::MissedTickBehavior};

pub async fn mcp_config_watcher(
    path: &str,
    info_weak: Weak<RwLock<HashMap<String, McpServerInfo>>>,
    srvc_sndr: tokio::sync::mpsc::Sender<HashMap<String, RunningService<RoleClient, ()>>>,
    // info_arc: tokio::sync::broadcast::Sender<HashMap<String, McpServerInfo>>,
) -> Result<()> {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    // let (htx, hrx) = tokio::sync::mpsc::channel(1);
    // let mut watcher = notify::recommended_watcher(tx)?;
    let target = Path::new(path);
    let mut target_file = std::fs::File::options()
        .create(true)
        .read(true)
        .write(true)
        .open(target)?;
    let mut data = vec![];
    let _ = target_file.read_to_end(&mut data);
    if data.len() > 0 {
        // let data_str = String::from_utf8(data).unwrap_or("".to_owned());
        tx.send(Ok(notify::Event::new(notify::EventKind::Any)))
            .await
            .unwrap();
    }
    let mut watcher: RecommendedWatcher = Watcher::new(
        move |res: std::result::Result<notify::Event, notify::Error>| {
            futures::executor::block_on(async {
                log::debug!(target:"debug","evt {res:?}");
                if let Ok(evt) = &res {
                    if matches!(evt.kind, EventKind::Modify(_))
                        || matches!(evt.kind, EventKind::Create(_))
                    {
                        tx.send(res).await.unwrap();
                    }
                }
            })
        },
        notify::Config::default(),
    )?;

    watcher.watch(Path::new(path), RecursiveMode::Recursive)?;
    let mut previous_md5 = "".to_owned();

    let path1 = path.to_owned();
    let mut ticker: tokio::time::Interval = tokio::time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let mut updated = matches!(tokio_rcv_lock!(rx, 10000), Ok(Some(Ok(_))));
        if info_weak.upgrade().is_none() {
            break;
        }
        if updated {
            if let Ok(new_md5) = utils::file_md5(path) {
                if previous_md5 == new_md5 {
                    updated = false;
                } else {
                    previous_md5 = new_md5;
                }
            }
        }
        if updated {
            if let Ok(config) = elogger!(config::Config::load(&path1).await) {
                if let Ok(clients) = elogger!(config.create_mcp_clients().await) {
                    let mut server_infos = HashMap::new();
                    let mut services = HashMap::new();
                    for (k, (v, c)) in clients {
                        let mut server_info = McpServerInfo::default();
                        match v {
                            Some(r) => {
                                if let Some(info) = r.peer_info() {
                                    server_info = info.into();
                                } else {
                                    server_info.name = k.clone();
                                }
                                server_info.disabled = c.disabled.unwrap_or(false);
                                if let Ok(tools) = r.list_all_tools().await {
                                    server_info.tools = tools;
                                    if server_info.tools.len() > 0 {
                                        server_info.unavailable = false;
                                    }
                                }
                                if let Ok(prompts) = r.list_all_prompts().await {
                                    server_info.prompts = prompts;
                                }
                                services.insert(k.clone(), r);
                            }
                            None => {
                                server_info.name = k.clone();
                                server_info.disabled = c.disabled.unwrap_or(false);
                                server_info.unavailable = true;
                            }
                        }
                        server_infos.insert(k, server_info);
                    }
                    // let _ = info_sndr.send(server_infos);
                    let _ = srvc_sndr
                        .send_timeout(services, Duration::from_millis(4000))
                        .await;
                    if let Some(info_arc) = info_weak.upgrade() {
                        if let Ok(mut info) = tokio_write_lock!(info_arc, 10000) {
                            // log::debug!(target:"debug","server_infos {:?}", serde_json::to_string(&server_infos).unwrap());
                            *info = server_infos;
                        }
                    }
                }
            }
        }
        ticker.tick().await;
    }
    log::debug!("Quitting mcp_watcher green thread");
    // while let Ok(_) = rx.recv() {
    //     let mut updated = false;
    //     if let Ok(new_md5) = utils::file_md5(path) {
    //         if previous_md5 != new_md5 {
    //             previous_md5 = new_md5;
    //             updated = true;
    //         }
    //     }

    //     if updated {
    //         if let Ok(config) = elogger!(config::Config::load(&path1).await) {
    //             if let Ok(clients) = elogger!(config.create_mcp_clients().await) {
    //                 let _ = elogger!(
    //                     htx.send_timeout(clients, Duration::from_millis(10000))
    //                         .await
    //                 );
    //             }
    //         }
    //     }
    // }
    Ok(())
}
pub async fn mcp_client(
    mut mesg_rcvr: tokio::sync::broadcast::Receiver<McpRequest>,
    mut srvc_rcvr: tokio::sync::mpsc::Receiver<HashMap<String, RunningService<RoleClient, ()>>>,
) -> Result<()> {
    let mut local_mcps = None;
    loop {
        let mut request = None;
        let timeout = tokio::time::sleep(Duration::from_millis(10000));
        tokio::pin!(timeout);
        tokio::select! {
            _ = timeout.as_mut() => {
                continue;
            }
            m = mesg_rcvr.recv() => {
                if let Ok(m1) = m {
                    request.replace(m1);
                }
            }
            s = srvc_rcvr.recv() => {
                if let Some(t) = s {
                    local_mcps.replace(t);
                } else {
                    break;
                }
            }
        }

        if let Some(McpRequest {
            id,
            name,
            content,
            responser,
        }) = request
        {
            if let Some(mcps) = &local_mcps {
                if let Some(mcp) = mcps.get(&name) {
                    match content {
                        McpRequestContent::ToolCall(param) => {
                            if let Some(res_sndr) = responser {
                                let _ = res_sndr
                                    .send(McpResponse::new(
                                        &name,
                                        &id,
                                        McpResponseContent::ToolCall(
                                            mcp.call_tool(param).await.unwrap_or_else(|e| {
                                                CallToolResult::error(vec![
                                                    rmcp::model::Content::text(format!(
                                                        "{}",
                                                        e.to_string()
                                                    )),
                                                ])
                                            }),
                                        ),
                                    ))
                                    .await;
                            }
                        }
                        McpRequestContent::GetPrompt(param) => {
                            if let Some(res_sndr) = responser {
                                let _ = res_sndr
                                    .send(McpResponse::new(
                                        &name,
                                        &id,
                                        McpResponseContent::GetPrompt(
                                            mcp.get_prompt(param).await.unwrap_or_else(|_e| {
                                                GetPromptResult {
                                                    messages: vec![],
                                                    description: None,
                                                }
                                            }),
                                        ),
                                    ))
                                    .await;
                            }
                        }
                    }
                }
            }
        }
    }
    log::debug!("Quitting mcp_client green thread");
    Ok(())
}

pub fn mcp_runner(
    config: &str,
    mesg_sndr: &tokio::sync::broadcast::Sender<McpRequest>,
    info_arc: &Arc<RwLock<HashMap<String, McpServerInfo>>>,
) {
    // let (info_sndr, _) = tokio::sync::broadcast::channel::<HashMap<String, McpServerInfo>>(100);
    let (srvc_sndr, srvc_rcv) =
        tokio::sync::mpsc::channel::<HashMap<String, RunningService<RoleClient, ()>>>(1);
    let config1 = config.to_owned();
    let info_arc1 = Arc::downgrade(&info_arc);
    let mesg_rcvr = mesg_sndr.subscribe();
    tokio::task::spawn(async move { mcp_config_watcher(&config1, info_arc1, srvc_sndr).await });
    tokio::task::spawn(async move { mcp_client(mesg_rcvr, srvc_rcv).await });
}

#[derive(Clone, Serialize, Deserialize)]
pub struct McpRequest {
    pub name: String,
    pub id: Option<String>,
    #[serde(skip)]
    pub responser: Option<tokio::sync::mpsc::Sender<McpResponse>>,
    pub content: McpRequestContent,
}

impl McpRequest {
    pub fn tool_call(
        id: Option<&str>,
        mcp_name: &str,
        arg: CallToolRequestParam,
        responser: Option<&tokio::sync::mpsc::Sender<McpResponse>>,
    ) -> Result<Self> {
        Ok(Self {
            id: id.map(|v| v.to_owned()),
            name: mcp_name.to_owned(),
            responser: responser.map(|v| v.clone()),
            content: McpRequestContent::ToolCall(arg),
        })
    }
    // serde_json::from_str::<CallToolRequestParam>(
    //     arg,
    // )?
    pub fn get_prompt(
        id: &Option<String>,
        name: &str,
        arg: GetPromptRequestParam,
        responser: Option<&tokio::sync::mpsc::Sender<McpResponse>>,
    ) -> Result<Self> {
        Ok(Self {
            id: id.as_ref().map(|v| v.clone()),
            name: name.to_owned(),
            responser: responser.map(|v| v.clone()),
            content: McpRequestContent::GetPrompt(arg),
        })
    }
}
#[derive(Clone, Serialize, Debug, Deserialize)]
#[serde(untagged)]
pub enum McpRequestContent {
    ToolCall(CallToolRequestParam),
    GetPrompt(GetPromptRequestParam),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct McpResponse {
    pub name: String,
    pub id: Option<String>,
    pub content: McpResponseContent,
}
impl McpResponse {
    pub fn new(name: &str, id: &Option<String>, content: McpResponseContent) -> Self {
        Self {
            id: id.clone(),
            name: name.to_owned(),
            content,
        }
    }
}

#[derive(Clone, Serialize, Debug, Deserialize)]
#[serde(untagged)]
pub enum McpResponseContent {
    ToolCall(CallToolResult),
    GetPrompt(GetPromptResult),
}

/// 管理mcp的实例，全局唯一
#[derive(Clone)]
pub struct McpManager {
    messenger: tokio::sync::broadcast::Sender<McpRequest>,
    info: Arc<RwLock<HashMap<String, McpServerInfo>>>,
}

impl Serialize for McpManager {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("McpManager", 3)?;
        s.serialize_field("info", &self.info.try_read().map(|v| v.clone()).ok())?;
        s.end()
    }
}

impl McpManager {
    pub fn new(config: &str) -> Self {
        let (messenger, _) = tokio::sync::broadcast::channel::<McpRequest>(100);
        let info = Arc::new(RwLock::new(HashMap::new()));
        mcp_runner(config, &messenger, &info);
        Self { messenger, info }
    }
    pub fn parse_tool_name(name: &str, arg: &str) -> Result<(String, CallToolRequestParam)> {
        let arguments = serde_json::from_str::<rmcp::model::JsonObject>(arg).ok();
        let caps = MCP_PREFIX
            .captures(&name)
            .ok_or(anyhow!("input arg name must start with mcp_xxx_ {name}"))?;
        let mcp_name = caps
            .get(1)
            .ok_or(anyhow!("input arg name miss the mcp name"))?
            .as_str()
            .to_owned();
        let real_tool_name = caps
            .get(2)
            .ok_or(anyhow!("input arg name miss the mcp tool name"))?
            .as_str()
            .to_owned();
        // param.name = real_tool_name.into();
        Ok((
            mcp_name,
            CallToolRequestParam {
                name: real_tool_name.into(),
                arguments,
            },
        ))
    }
    pub fn parse_prompt_name(arg: &str) -> Result<(String, GetPromptRequestParam)> {
        let mut param = serde_json::from_str::<GetPromptRequestParam>(arg)?;
        let caps = MCP_PREFIX
            .captures(&param.name)
            .ok_or(anyhow!("input arg name must start with mcp_xxx_"))?;
        let mcp_name = caps
            .get(1)
            .ok_or(anyhow!("input arg name miss the mcp name"))?
            .as_str()
            .to_owned();
        let real_prompt_name = caps
            .get(2)
            .ok_or(anyhow!("input arg name miss the mcp prompt name"))?
            .as_str()
            .to_owned();
        param.name = real_prompt_name.into();
        Ok((mcp_name, param))
    }
    pub fn call_tool(
        &self,
        id: Option<&str>,
        tool_name: &str,
        arg: &str,
        responser: Option<&tokio::sync::mpsc::Sender<McpResponse>>,
    ) -> Result<()> {
        let (mcp_name, param) = Self::parse_tool_name(tool_name, arg)?;
        let req = McpRequest::tool_call(id, &mcp_name, param, responser)?;
        let _ = self.messenger.send(req);
        Ok(())
    }
    pub async fn get_tool(&self, tool_name: &str) -> Result<Option<Tool>> {
        let caps = MCP_PREFIX
            .captures(tool_name)
            .ok_or(anyhow!("input arg name must start with mcp_xxx_"))?;
        let mcp_name = caps
            .get(1)
            .ok_or(anyhow!("input arg name miss the mcp name"))?
            .as_str()
            .to_owned();
        let real_tool_name = caps
            .get(2)
            .ok_or(anyhow!("input arg name miss the mcp tool name"))?
            .as_str()
            .to_owned();
        let info = tokio_read_lock!(self.info, 10000)?;
        Ok(info
            .get(&mcp_name)
            .map(|v| {
                v.tools
                    .iter()
                    .find(|s| s.name == real_tool_name)
                    .map(|t| t.clone())
            })
            .unwrap_or(None))
    }
    pub fn get_prompt(
        &self,
        id: &Option<String>,
        arg: &str,
        responser: Option<&tokio::sync::mpsc::Sender<McpResponse>>,
    ) -> Result<()> {
        let (mcp_name, param) = Self::parse_prompt_name(arg)?;
        let req = McpRequest::get_prompt(id, &mcp_name, param, responser)?;
        let _ = self.messenger.send(req);
        Ok(())
    }
    pub async fn list_tool(&self) -> Result<HashMap<String, Vec<Tool>>> {
        let info = tokio_read_lock!(self.info, 10000)?;
        let result = info
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.tools
                        .iter()
                        .map(|s| {
                            let mut s1 = s.clone();
                            s1.name = format!("mcp_{k}_{}", s1.name).into();
                            s1
                        })
                        .collect::<Vec<Tool>>(),
                )
            })
            .collect::<HashMap<String, Vec<Tool>>>();
        Ok(result)
    }
    pub async fn list_prompt(&self) -> Result<HashMap<String, Vec<Prompt>>> {
        let info = tokio_read_lock!(self.info, 10000)?;
        let result = info
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.prompts
                        .iter()
                        .map(|s| {
                            let mut s1 = s.clone();
                            s1.name = format!("mcp_{k}_{}", s1.name).into();
                            s1
                        })
                        .collect::<Vec<Prompt>>(),
                )
            })
            .collect::<HashMap<String, Vec<Prompt>>>();
        Ok(result)
    }
}

#[test]
fn test_notify() {
    use std::io::Write;
    let _ = std::fs::remove_file("./test.log");
    let mut fs = std::fs::File::options()
        .create(true)
        .write(true)
        .open("./test.log")
        .unwrap();
    let mut watcher: RecommendedWatcher = Watcher::new(
        move |_res| {
            println!("111");
        },
        notify::Config::default(),
    )
    .unwrap();
    watcher
        .watch(Path::new("./test.log"), RecursiveMode::Recursive)
        .unwrap();
    println!("before writting");
    let _ = fs.write_all("123".as_bytes());
    println!("before flushing");
    let _ = fs.flush();
    std::thread::sleep(Duration::from_secs(10));
}

#[tokio::test]
async fn test_mcp_config() {
    let a = config::Config::load("/data/workspace/boe/JiaBroAgent/mcp_setting.json").await;
    println!("a {a:#?}")
}
