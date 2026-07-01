use crate::{
    prompt::{ASSIST_CONFIRM, SYSTEM_PROMPT, get_system_context},
    utils::{LANG_SPECS, scan_dir},
    work::{MessageOwner, PredefinePrompt, WorkLLMManager},
};
use anyhow::{Result, anyhow};
use async_openai::{
    error::OpenAIError,
    types::{
        ChatCompletionRequestAssistantMessage, ChatCompletionRequestAssistantMessageArgs,
        ChatCompletionRequestAssistantMessageContent, ChatCompletionRequestMessage,
        ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestToolMessage,
        ChatCompletionRequestToolMessageContent, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageArgs, ChatCompletionRequestUserMessageContent,
        CompletionUsage,
    },
};
use async_trait::async_trait;
use common::{
    tokio_mutex_lock,
    utils::{GITSTORE, MEMSTORE, ROAMING},
};
use git2::{BranchType, Delta, DiffDelta, DiffOptions, Oid, StashFlags};
use git2::{Error, Repository, ResetType, Signature};
use git2::{IndexAddOption, StatusOptions};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
    ser::SerializeStruct,
};
use std::time::Duration;
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Weak},
};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Clone)]
pub struct GitMessageManager {
    sid: Uuid,
    workspace: String,
    // 映射用工作区
    mirror_workspace: String,
    lang: Option<String>,
    memory_file: Arc<Mutex<std::fs::File>>,
    tasks: Vec<Vec<ChatCompletionRequestMessage>>,
    long_term_memory: Vec<String>,
    // 保留的会话长
    // 上一轮对话后助手的总结或提示，用于下一轮对话中和自然语言衔接
    assist_followup: Vec<ChatCompletionRequestMessage>,
    // 系统提示词和用户环境的缓存，每轮都需更新，临时缓存用于其他非业务请求
    cache_context: Vec<ChatCompletionRequestMessage>,
    assistant: Weak<WorkLLMManager>,
    // role+prompt
    predefined_prompts: Vec<PredefinePrompt>,
}

impl GitMessageManager {
    /// 如果reset则重新将远程代码同步到本地，否则默认沿用本地的git记录
    pub fn new(
        sid: Uuid,
        workspace: &str,
        language: &Option<String>,
        // cache_nb: usize,
        assistant: &Arc<WorkLLMManager>,
    ) -> Result<Self> {
        let (mirror_workspace, fs, long_term_memory) = Self::init(workspace, language)?;
        Ok(Self {
            sid,
            workspace: workspace.to_owned(),
            mirror_workspace,
            lang: language.clone(),
            memory_file: Arc::new(Mutex::new(fs)),
            // memory,
            tasks: vec![],
            long_term_memory,
            cache_context: vec![],
            // cache_nb,
            assistant: Arc::downgrade(assistant), // mcp: mcp.map(|v| v.clone()),
            assist_followup: vec![],
            predefined_prompts: vec![],
        })
    }
    pub fn init(
        workspace: &str,
        language: &Option<String>,
    ) -> Result<(String, std::fs::File, Vec<String>)> {
        let mut workspace_path = PathBuf::from_str(workspace)?;
        if workspace_path.is_relative() {
            workspace_path = workspace_path.canonicalize()?;
        }
        let workspace_path_str = workspace_path.to_str().unwrap_or("");
        if !workspace_path.exists() {
            return Err(anyhow!("no such folder {workspace_path_str}"));
        }

        let git_open = git2::Repository::open(&workspace_path);
        let workspace_hash = common::utils::str_md5(&workspace_path_str)?;
        let mut roaming_path = PathBuf::from_str(&*ROAMING)?;
        if roaming_path.is_relative() {
            roaming_path = roaming_path.canonicalize()?;
        }
        if !roaming_path.exists() {
            std::fs::create_dir_all(&roaming_path)?;
        }
        let memstore_path = roaming_path.join(&*MEMSTORE);
        if !memstore_path.exists() {
            std::fs::create_dir_all(&memstore_path)?;
        }
        let mirror_memstore_path = memstore_path.join(&workspace_hash);

        if let Ok(repo) = &git_open {
            commit_all_repo_changes(repo, message)?;
            let mut fetch_options = git2::FetchOptions::new();
            fetch_options.download_tags(git2::AutotagOption::All);
            git2::Repository::clone(workspace_path_str, &mirror_workspace_path)?;
        } else {
            let lang = match &language {
                Some(v) => v.to_string(),
                None => scan_dir(workspace_path_str).unwrap_or("nodejs".to_owned()),
            };
            let spec = LANG_SPECS
                .get(&lang)
                .unwrap_or(LANG_SPECS.get("nodejs").unwrap());
            let skips = spec.get_skips();
            let _ = common::utils::parallel_copy(&workspace_path, &mirror_workspace_path, skips)?;
            Repository::init(&mirror_workspace_path)?;
        }
        // Self::add_memory_gitignore(&mirror_workspace_path)?;
        let mut fs = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .append(true)
            .open(&mirror_memstore_path)?;
        let mut long_term_memory = Self::get_memory(&mut fs);
        if mirror_exist {
            if sync_to_source_branch(&workspace_path, &mirror_workspace_path)? {
                long_term_memory.clear();
            }
        }
        Ok((
            mirror_workspace_path.to_str().unwrap_or("").to_string(),
            // memory_path.to_str().unwrap_or("").to_string(),
            fs,
            long_term_memory
                .into_iter()
                .map(|v| match v.content {
                    Some(MemoryItemContent::Summary(t)) => Some(t),
                    _ => None,
                })
                .filter(|v| v.is_some())
                .map(|v| v.unwrap())
                .collect(),
        ))
    }

    async fn memorize(
        &self,
        tid: Uuid,
        items: Vec<ChatCompletionRequestMessage>,
        summary: Option<String>,
    ) -> Result<()> {
        let mut memory_file = tokio_mutex_lock!(self.memory_file, 10000)?;
        let _ = memory_file.seek(SeekFrom::End(0));
        memory_file.write(b"\n")?;
        for item in items {
            let memories = match item {
                ChatCompletionRequestMessage::User(ChatCompletionRequestUserMessage {
                    content: ChatCompletionRequestUserMessageContent::Text(text),
                    ..
                }) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::UserInput(text)),
                }],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        content: Some(ChatCompletionRequestAssistantMessageContent::Text(text)),
                        ..
                    },
                ) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::AssistOutput(text)),
                }],
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        tool_calls: Some(tool_calls),
                        ..
                    },
                ) => tool_calls
                    .into_iter()
                    .map(|v| MemoryItem {
                        sid: self.sid,
                        tid,
                        tool_id: Some(v.id),
                        commit: None,
                        content: Some(MemoryItemContent::ToolInput {
                            name: v.function.name,
                            param: v.function.arguments,
                        }),
                    })
                    .collect(),
                #[allow(deprecated)]
                ChatCompletionRequestMessage::Assistant(
                    ChatCompletionRequestAssistantMessage {
                        function_call: Some(function_call),
                        ..
                    },
                ) => vec![MemoryItem {
                    sid: self.sid,
                    tid,
                    tool_id: None,
                    commit: None,
                    content: Some(MemoryItemContent::ToolInput {
                        name: function_call.name,
                        param: function_call.arguments,
                    }),
                }],
                ChatCompletionRequestMessage::Tool(ChatCompletionRequestToolMessage {
                    content: ChatCompletionRequestToolMessageContent::Text(text),
                    tool_call_id,
                    commit,
                }) => {
                    vec![MemoryItem {
                        sid: self.sid,
                        tid,
                        tool_id: Some(tool_call_id),
                        commit: commit.clone(),
                        content: Some(MemoryItemContent::ToolOutput(text)),
                    }]
                }
                _ => vec![],
            };
            for memory in memories {
                if let Ok(s) = serde_json::to_string(&memory) {
                    memory_file.write(format!("{s}\n").as_bytes())?;
                }
            }
        }
        let summary_memory = MemoryItem {
            sid: self.sid,
            tid,
            tool_id: None,
            commit: None,
            content: summary.map(|v| MemoryItemContent::Summary(v)),
        };
        if let Ok(s) = serde_json::to_string(&summary_memory) {
            memory_file.write(format!("{s}\n").as_bytes())?;
        }
        memory_file.flush()?;
        Ok(())
    }
    fn get_memory(fs: &mut std::fs::File) -> Vec<MemoryItem> {
        let _ = fs.seek(SeekFrom::Start(0));
        let mut data = vec![];
        let _ = fs.read_to_end(&mut data);
        data.split(|v| *v == 0x0A)
            .map(|v| String::from_utf8_lossy(v))
            .map(|v| serde_json::from_str::<MemoryItem>(&v))
            .filter(|v| {
                v.as_ref()
                    .map(|s| match &s.content {
                        Some(MemoryItemContent::Summary(_)) => true,
                        _ => false,
                    })
                    .unwrap_or(false)
            })
            .map(|v| v.unwrap())
            .collect::<Vec<MemoryItem>>()
    }
}

#[derive(Clone)]
pub struct MemoryItem {
    pub sid: Uuid,
    pub tid: Uuid,
    // pub rid: Option<String>,
    pub tool_id: Option<String>,
    pub commit: Option<String>,
    pub content: Option<MemoryItemContent>,
}
impl Serialize for MemoryItem {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut s = serializer.serialize_struct("MemoryItem", 6)?;
        s.serialize_field("sid", &self.sid.to_string())?;
        s.serialize_field("tid", &self.tid.to_string())?;
        s.serialize_field("tool_id", &self.tool_id)?;
        // s.serialize_field("rid", &self.rid.as_ref().map(|v| v.to_string()))?;
        // s.serialize_field("tlid", &self.tool_id.as_ref().map(|v| v.to_string()))?;
        s.serialize_field("commit", &self.commit)?;
        s.serialize_field("content", &self.content)?;
        s.end()
    }
}

impl<'de> Deserialize<'de> for MemoryItem {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct MemoryItemVisitor;

        impl<'de> Visitor<'de> for MemoryItemVisitor {
            type Value = MemoryItem;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a map representing a MemoryItem")
            }
            // 处理 Map 类型的反序列化
            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut sid = None;
                let mut tid = None;
                // let mut rid = None;
                let mut tool_id = None;
                let mut commit = None;
                let mut content = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "sid" => {
                            if let Ok(v) = map.next_value::<String>() {
                                sid = Uuid::from_str(&v).ok();
                            }
                        }
                        "tid" => {
                            if let Ok(v) = map.next_value::<String>() {
                                tid = Uuid::from_str(&v).ok();
                            }
                        }
                        // "rid" => {
                        //     if let Ok(v) = map.next_value::<Option<String>>() {
                        //         rid = v;
                        //         // rid = v.map(|s| Uuid::from_str(&s).ok()).unwrap_or(None);
                        //     }
                        // }
                        "tool_id" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                tool_id = v;
                                // tlid = v.map(|s| Uuid::from_str(&s).ok()).unwrap_or(None);
                            }
                        }
                        "commit" => {
                            if let Ok(v) = map.next_value::<Option<String>>() {
                                commit = v;
                            }
                        }
                        "content" => {
                            if let Ok(v) = map.next_value::<Option<MemoryItemContent>>() {
                                content = v;
                            }
                        }
                        // 处理未知字段
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["sid", "tid", "rid", "tlid", "commit", "content"],
                            ));
                        }
                    };
                }
                Ok(MemoryItem {
                    sid: sid.ok_or(serde::de::Error::missing_field("sid"))?,
                    tid: tid.ok_or(serde::de::Error::missing_field("tid"))?,
                    // rid,
                    tool_id,
                    commit,
                    content,
                })
            }
        }
        // 触发访问者处理
        deserializer.deserialize_map(MemoryItemVisitor)
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum MemoryItemContent {
    UserInput(String),
    AssistOutput(String),
    ToolInput { name: String, param: String },
    ToolOutput(String),
    Summary(String),
}

#[async_trait]
impl MessageOwner for GitMessageManager {
    async fn reconfig(
        &mut self,
        workspace: &Option<String>,
        lang: &Option<String>,
        reset: bool,
    ) -> Result<()> {
        let mut should_reset = reset;
        if let Some(w) = workspace {
            self.workspace = w.to_owned();
            should_reset = true;
        }
        if let Some(language) = lang {
            self.lang = Some(language.to_owned());
        }
        // if let Some(cache_nb1) = cache_nb {
        //     self.cache_nb = *cache_nb1;
        // }
        if should_reset {
            self.tasks.clear();
            self.long_term_memory.clear();
            self.cache_context.clear();
            self.predefined_prompts.clear();
            self.assist_followup.clear();

            let (mirror_workspace, fs, long_term_memory) = Self::init(&self.workspace, &self.lang)?;
            self.mirror_workspace = mirror_workspace;
            self.lang = lang.clone();
            self.memory_file = Arc::new(Mutex::new(fs));
            self.long_term_memory = long_term_memory;
        }
        Ok(())
    }
    fn set_prompts(&mut self, prompts: &Vec<PredefinePrompt>) {
        self.predefined_prompts.clear();
        self.predefined_prompts.extend_from_slice(prompts);
    }
    fn get_prompts(&self) -> Vec<PredefinePrompt> {
        self.predefined_prompts.clone()
    }
    fn generate_context_message(&mut self) -> Result<Vec<ChatCompletionRequestMessage>> {
        let mut real_context: Vec<ChatCompletionRequestMessage> =
            if self.predefined_prompts.len() > 0 {
                self.predefined_prompts
                    .iter()
                    .map(|PredefinePrompt { role: r, prompt: v }| {
                        if r == "system" {
                            ChatCompletionRequestSystemMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else if r == "user" {
                            ChatCompletionRequestUserMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else if r == "assistant" {
                            ChatCompletionRequestAssistantMessageArgs::default()
                                .content(v.as_str())
                                .build()
                                .map(|s| {
                                    let t: ChatCompletionRequestMessage = s.into();
                                    t
                                })
                        } else {
                            Err(OpenAIError::InvalidArgument(
                                "no such prompt type".to_owned(),
                            ))
                        }
                    })
                    .filter(|v| v.is_ok())
                    .map(|v| v.unwrap().into())
                    .collect()
            } else {
                vec![
                    ChatCompletionRequestSystemMessageArgs::default()
                        .content(SYSTEM_PROMPT)
                        .build()?
                        .into(),
                    ChatCompletionRequestUserMessageArgs::default()
                        .content(get_system_context(
                            &self.workspace,
                            self.lang.as_ref().map(|v| v.as_str()),
                        ))
                        .build()?
                        .into(),
                ]
            };
        // 将memory tag移除
        self.cache_context = real_context.clone();
        if self.long_term_memory.len() > 0 {
            let memory_items = self
                .long_term_memory
                .iter()
                .enumerate()
                .map(|(i, v)| format!("\n**Work Round No.{i}:**\n{v}\n"))
                .collect::<Vec<String>>()
                .join("");
            let title = format!("**What we have done this far:** \n {memory_items}");
            real_context.push(
                ChatCompletionRequestUserMessageArgs::default()
                    .content(format!("\n<memory>\n{title}\n</memory>\n",))
                    .build()?
                    .into(),
            );
        }
        let confirm_message: ChatCompletionRequestMessage =
            ChatCompletionRequestAssistantMessageArgs::default()
                .content(ASSIST_CONFIRM)
                .build()?
                .into();
        real_context.push(confirm_message.clone());
        self.cache_context.push(confirm_message);

        let mut followup = self.assist_followup.split_off(0);
        real_context.append(&mut followup.clone());
        self.cache_context.append(&mut followup);

        Ok(real_context)
    }

    // 只有在memorize方法中才能清空cache_context
    async fn memorize_task(
        &mut self,
        tid: Uuid,
        mut chat_history: Vec<ChatCompletionRequestMessage>,
    ) -> Result<Option<CompletionUsage>> {
        let mut usage = None;
        let summary = if chat_history
            .iter()
            .find(|v| matches!(v, ChatCompletionRequestMessage::Tool(_)))
            .is_some()
        {
            // 简单的多轮对话衔接，如果最后一句话是大模型的输出，将其保存下来，用于下一轮的开始，并将其他对话总结压缩
            if let Some(v) = chat_history.last() {
                if let ChatCompletionRequestMessage::Assistant(msg) = v {
                    if msg.content.is_some()
                        && let Some(followup) = chat_history.pop()
                    {
                        self.assist_followup.clear();
                        self.assist_followup.push(followup);
                    }
                }
            }
            let summary_messages = [self.cache_context.split_off(0), chat_history.clone()]
                .into_iter()
                .flatten()
                .map(|v| v.clone())
                .collect::<Vec<ChatCompletionRequestMessage>>();
            let (summaried, usage1) = self
                .assistant
                .upgrade()
                .ok_or(anyhow!(
                    "assistant weak ptr upgrade failed for memorize_task"
                ))?
                .summary_history(summary_messages)
                .await?;
            self.long_term_memory.push(summaried.clone());
            self.tasks.push(chat_history.clone());
            usage = usage1;
            Some(summaried)
        } else {
            None
        };
        self.memorize(tid, chat_history, summary).await?;
        Ok(usage)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FileChangeType {
    Added,
    Modified,
    Deleted,
    Renamed,
    Copied,
    Untracked,
    TypeChange,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileChange {
    pub path: String,
    pub change_type: FileChangeType,
    pub old_path: Option<String>, // For renames/copies
}

fn checkout_agent_branch<P: AsRef<Path>>(source_path: &P) -> Result<()> {
    let source_path_ref = source_path.as_ref();
    let mut source_repo = Repository::open(source_path)?;

    let source_branch = {
        let source_head = source_repo.head()?;
        source_head
            .shorthand()
            .ok_or_else(|| Error::from_str("Source HEAD is detached"))?
            .to_string()
    };
    let source_path_str = source_path_ref.to_str().unwrap_or("");
    let hash = common::utils::str_md5(source_path_str)?;
    let branch_name = format!("agent_{hash}");
    let branch_exists = source_repo
        .find_branch(&branch_name, BranchType::Local)
        .is_ok();

    let has_changes = {
        let statuses = source_repo.statuses(None)?;
        statuses.iter().any(|s| s.status() != git2::Status::CURRENT)
    };

    if !has_changes {
        if branch_exists {
            checkout_branch(&source_repo, &branch_name)?;
        } else {
            create_branch_from_head(&source_repo, &branch_name, false)?;
        }
        return Ok(());
    }
    if !branch_exists {
        let head_commit = source_repo.head()?.peel_to_commit()?;
        let _new_branch = source_repo.branch(&branch_name, &head_commit, false)?;

        // Checkout the new branch
        checkout_branch(&source_repo, &branch_name)?;
        commit_all_repo_changes(&source_repo, "Initial commit with all changes")?;
    } else {
        let stash_message = format!("Stash before switching to {}", branch_name);
        let stash_oid = stash_all_changes(&mut source_repo, Some(stash_message.as_str()))?;
        // Checkout the existing branch
        checkout_branch(&source_repo, &branch_name)?;
        // Try to apply the stash
        apply_stash(&mut source_repo, &stash_oid)?;
    }
    Ok(())
}
fn checkout_branch(repo: &Repository, branch_name: &str) -> Result<(), Error> {
    // Find the branch
    let branch = repo.find_branch(branch_name, BranchType::Local)?;
    // Get the reference
    let reference = branch.into_reference();
    let target = reference
        .target()
        .ok_or_else(|| Error::from_str("Branch reference has no target"))?;
    // Set HEAD to point to the branch
    repo.set_head(&format!("refs/heads/{}", branch_name))?;
    // Checkout the tree
    let obj = repo.find_object(target, None)?;
    repo.checkout_tree(&obj, None)?;
    Ok(())
}
fn create_branch_from_head(
    repo: &Repository,
    branch_name: &str,
    checkout: bool,
) -> Result<(), Error> {
    let head_commit = repo.head()?.peel_to_commit()?;
    let _ = repo.branch(branch_name, &head_commit, false)?;
    if checkout {
        checkout_branch(repo, branch_name)?;
    }
    Ok(())
}
fn stash_all_changes(repo: &mut Repository, message: Option<&str>) -> Result<Oid, Error> {
    let signature = get_repo_signature(&repo)?;
    repo.stash_save2(
        &signature,
        message,
        Some(StashFlags::INCLUDE_UNTRACKED | StashFlags::INCLUDE_IGNORED),
    )
}
fn apply_stash(repo: &mut Repository, stash_oid: &Oid) -> Result<(), Error> {
    let stash_index = find_stash_index_by_oid(repo, stash_oid)?;

    match repo.stash_apply(stash_index, None) {
        Ok(_) => {
            // Drop the stash since it was successfully applied
            repo.stash_drop(stash_index)?;
            Ok(())
        }
        Err(_) => {
            // Try to commit the changes instead
            match commit_all_repo_changes(repo, "Applied changes from stash") {
                Ok(_) => Ok(()),
                Err(commit_err) => Err(commit_err),
            }
        }
    }
}
fn find_stash_index_by_oid(repo: &mut Repository, target_oid: &Oid) -> Result<usize, Error> {
    let mut stash_list = Vec::new();
    // Iterate through all stashes and collect their OIDs
    repo.stash_foreach(|index, _message, stash_oid| {
        stash_list.push((index, *stash_oid));
        true // Continue iterating
    })?;
    // Find the index of our target stash
    for (index, stash_oid) in stash_list {
        if stash_oid == *target_oid {
            return Ok(index as usize);
        }
    }
    Err(Error::from_str("Stash not found in stash list"))
}

fn sync_to_source_branch<P: AsRef<Path>>(source_path: &P, local_path: &P) -> Result<bool> {
    let source_path_ref = source_path.as_ref();
    let local_path_ref = local_path.as_ref();
    let repo = Repository::open(local_path)?;
    // ---- ensure clean worktree (optional but recommended) ----
    let statuses = repo.statuses(None)?;
    if !statuses.is_empty() {
        return Err(anyhow!("Local repo has uncommitted changes"));
    }
    // ---- open source repo ----
    let source_repo = Repository::open(source_path)?;
    // ---- detect source HEAD branch ----
    let source_head = source_repo.head()?;
    let source_branch = source_head
        .shorthand()
        .ok_or_else(|| Error::from_str("Source HEAD is detached"))?
        .to_string();
    log::debug!(target:"debug","Source branch: {source_branch}");
    // ---- fetch source into local repo ----
    let mut remote = repo.remote_anonymous(source_path.as_ref().to_str().unwrap_or(""))?;
    let refspec = "refs/heads/*:refs/remotes/source/*";
    remote.fetch(&[refspec], None, None)?;
    let source_ref = format!("refs/remotes/source/{}", source_branch);
    let source_oid = repo.refname_to_id(&source_ref)?;
    let source_commit = repo.find_commit(source_oid)?;
    let source_changes = get_all_file_changes(&source_repo)?;

    let mut should_reset = source_changes.len() > 0;
    // ---- ensure local branch exists ----
    let local_branch_ref = format!("refs/heads/{}", source_branch);
    if repo.find_reference(&local_branch_ref).is_err() {
        repo.branch(&source_branch, &source_commit, false)?;
        log::debug!("Created local branch {}", source_branch);
    } else {
        let local_head = repo.head()?;
        if let Some(branch) = local_head.shorthand().map(|s| s.to_string()) {
            if branch == source_branch {
                if let Some(local_oid) = local_head.target() {
                    if let Ok(base) = repo.merge_base(local_oid, source_oid) {
                        should_reset = base != source_oid;
                    }
                }
            }
        }
    }
    if should_reset {
        // ---- checkout source branch locally ----
        repo.set_head(&local_branch_ref)?;
        repo.checkout_head(None)?;
        // ---- HARD RESET to source commit ----
        repo.reset(source_commit.as_object(), ResetType::Hard, None)?;
        // ---- Copy unstaged changes to local ----
        for change in source_changes {
            match change.change_type {
                FileChangeType::TypeChange | FileChangeType::Modified | FileChangeType::Added => {
                    let src_file = source_path_ref.join(&change.path);
                    let dst_file = local_path_ref.join(&change.path);
                    if src_file.exists() {
                        std::fs::copy(&src_file, &dst_file)?;
                    }
                }
                FileChangeType::Deleted => {
                    let src_file = source_path_ref.join(&change.path);
                    let dst_file = local_path_ref.join(&change.path);
                    if !src_file.exists() && dst_file.exists() {
                        std::fs::remove_file(&dst_file)?;
                    }
                }
                FileChangeType::Renamed => {
                    let src_file = source_path_ref.join(&change.path);
                    let old_src_file = change.old_path.as_ref().map(|v| source_path_ref.join(v));
                    let dst_file = local_path_ref.join(&change.path);
                    let old_dst_file = change.old_path.as_ref().map(|v| local_path_ref.join(v));
                    if src_file.exists()
                        && !old_src_file.map(|v| v.exists()).unwrap_or(false)
                        && !dst_file.exists()
                        && let Some(file) = old_dst_file
                    {
                        if file.exists() {
                            std::fs::rename(&file, &dst_file)?;
                        }
                    }
                }
                _ => {}
            }
        }
        log::debug!(target:"debug","Local repo synced to source branch {source_branch}");
    }
    Ok(should_reset)
}

pub fn commit_all_changes(repo_path: &str, message: &str) -> Result<String, git2::Error> {
    let repo = Repository::open(repo_path)?;

    // Stage all changes
    let mut index = repo.index()?;
    index.add_all(["*"].iter(), IndexAddOption::DEFAULT, None)?;
    index.write()?;

    // Get the tree from the index
    let oid = index.write_tree()?;
    let tree = repo.find_tree(oid)?;

    let signature = get_repo_signature(&repo)?;

    // Get HEAD as the parent commit
    let head = repo.head()?;
    let parent_commit = head.peel_to_commit()?;

    // Commit
    let oid = repo.commit(
        Some("HEAD"), // point HEAD to our new commit
        &signature,
        &signature,
        message,
        &tree,
        &[&parent_commit],
    )?;

    Ok(oid.to_string())
}

pub fn commit_all_repo_changes(repo: &Repository, message: &str) -> Result<String, git2::Error> {
    // Stage all changes
    let mut index = repo.index()?;
    index.add_all(["*"].iter(), IndexAddOption::DEFAULT, None)?;
    index.write()?;

    // Get the tree from the index
    let oid = index.write_tree()?;
    let tree = repo.find_tree(oid)?;

    let signature = get_repo_signature(&repo)?;

    // Get HEAD as the parent commit
    let head = repo.head()?;
    let parent_commit = head.peel_to_commit()?;

    // Commit
    let oid = repo.commit(
        Some("HEAD"), // point HEAD to our new commit
        &signature,
        &signature,
        message,
        &tree,
        &[&parent_commit],
    )?;

    Ok(oid.to_string())
}

pub fn get_all_file_changes(repo: &Repository) -> Result<Vec<FileChange>> {
    let mut changes = Vec::new();

    // Get status of all files
    let mut status_opts = StatusOptions::new();
    status_opts.include_untracked(true);
    status_opts.renames_from_rewrites(true);
    status_opts.renames_head_to_index(true);
    status_opts.renames_index_to_workdir(true);

    let statuses = repo.statuses(Some(&mut status_opts))?;

    for entry in statuses.iter() {
        let status = entry.status();
        let path = entry.path().ok_or_else(|| anyhow!("Failed to get path"))?;

        // Handle different status types
        if status.contains(git2::Status::INDEX_NEW) || status.contains(git2::Status::WT_NEW) {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Added,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_MODIFIED)
            || status.contains(git2::Status::WT_MODIFIED)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Modified,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_DELETED)
            || status.contains(git2::Status::WT_DELETED)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Deleted,
                old_path: None,
            });
        } else if status.contains(git2::Status::INDEX_RENAMED)
            || status.contains(git2::Status::WT_RENAMED)
        {
            // Get old path if available
            let old_path = entry
                .head_to_index()
                .and_then(|diff| diff.old_file().path())
                .map(|p| p.to_string_lossy().to_string());

            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Renamed,
                old_path,
            });
        } else if status.contains(git2::Status::INDEX_TYPECHANGE)
            || status.contains(git2::Status::WT_TYPECHANGE)
        {
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::TypeChange,
                old_path: None,
            });
        } else if status.contains(git2::Status::IGNORED) {
            // Skip ignored files
            continue;
        } else {
            // For any other status, treat as modified
            changes.push(FileChange {
                path: path.to_string(),
                change_type: FileChangeType::Modified,
                old_path: None,
            });
        }
    }

    Ok(changes)
}
fn get_repo_signature(repo: &Repository) -> Result<git2::Signature<'static>, git2::Error> {
    // Try to get signature from repo config first
    if let Ok(config) = repo.config() {
        if let Ok(sig) = Signature::now(
            config
                .get_string("user.name")
                .unwrap_or("Unknown".to_owned())
                .as_str(),
            config
                .get_string("user.email")
                .unwrap_or("unknown@example.com".to_owned())
                .as_str(),
        ) {
            return Ok(sig);
        }
    }

    // Fallback to global config
    if let Ok(config) = git2::Config::open_default() {
        if let Ok(sig) = Signature::now(
            config
                .get_string("user.name")
                .unwrap_or("Unknown".to_owned())
                .as_str(),
            config
                .get_string("user.email")
                .unwrap_or("unknown@example.com".to_owned())
                .as_str(),
        ) {
            return Ok(sig);
        }
    }
    // Final fallback
    Signature::now("Unknown", "unknown@example.com")
}

fn walk_tree(
    repo: &Repository,
    tree: &git2::Tree,
    prefix: &str,
    out: &mut Vec<String>,
) -> Result<(), Error> {
    let path = repo.path();
    for entry in tree.iter() {
        let name = entry.name().unwrap_or("");
        let path = if prefix.is_empty() {
            name.to_string()
        } else {
            format!("{}/{}", prefix, name)
        };

        match entry.kind() {
            Some(git2::ObjectType::Blob) => {
                out.push(path);
            }
            Some(git2::ObjectType::Tree) => {
                let subtree = repo.find_tree(entry.id())?;
                walk_tree(repo, &subtree, &path, out)?;
            }
            _ => {}
        }
    }
    Ok(())
}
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

#[test]
fn test_zipper() {
    // use zip::write::FileOptions;
    // let file = std::fs::File::create("./test.zip").unwrap();
    // let mut zip = zip::ZipWriter::new(file);

    // let options: FileOptions<'_, ()> = FileOptions::default()
    //     .compression_method(zip::CompressionMethod::Deflated)
    //     .unix_permissions(0o755); // Preserve permissions (Unix)

    // zip.add_directory("/data/workspace/boe/JiaBroAgent/examples", options)
    //     .unwrap();
    // zip.finish().unwrap();
    // use std::path::PathBuf;
    // use std::str::FromStr;

    // use zip::CompressionMethod;
    // use zip::write::{SimpleFileOptions, };
    // use zip_extensions::{deflate::preserve_symlinks::zip_create_from_directory_preserve_symlinks_with_options};

    // let archive_file = PathBuf::from_str("/data/workspace/boe/JiaBroAgent/test.zip").unwrap();
    // let source_dir = PathBuf::from_str("/data/workspace/boe/JiaBroAgent/examples").unwrap();

    // // IMPORTANT: SimpleFileOptions, not FileOptions
    // let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    // // let zip_opts = FileOptions::default().compression_method(CompressionMethod::Stored);

    // zip_create_from_directory_preserve_symlinks_with_options(&archive_file, &source_dir, |_path| {
    //     opts
    // })
    // .unwrap();
    // use std::fs::File;
    // use std::path::PathBuf;
    // use zip::ZipWriter;
    // use zip_extensions::deflate::zip_writer_extensions::ZipWriterExtensions;

    // let archive_file = PathBuf::from_str("/data/workspace/boe/JiaBroAgent/test.zip").unwrap();
    // let source_dir = PathBuf::from_str("/data/workspace/boe/JiaBroAgent/examples").unwrap();
    // let file = File::create(archive_file).unwrap();
    // let zip = ZipWriter::new(file);

    // zip.create_from_directory(&source_dir);
}
