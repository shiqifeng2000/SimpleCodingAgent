use agent::{
    utils::cleaner,
    work::{MetaConfig, WorkArgs, WorkEvent, WorkManager},
};
use anyhow::{Result, anyhow};
use async_openai::types::CompletionUsage;
use clap::Parser;
use common::{elogger, tokio_mutex_lock, tokio_read_lock, tokio_write_lock};
use ratatui::crossterm::{
    event::{self, Event, KeyCode},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    prelude::*,
    style::{Color, Style},
    text::Line,
    widgets::*,
};
use rmcp::handler;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{Mutex, RwLock, broadcast};
use uuid::Uuid;

struct App {
    responses: Vec<AssistantResponseBox>, // LLM response history
    user_input: String,                   // Current user input
    input_active: bool,                   // Whether input is enabled

    cursor: usize,
    history: Vec<String>,

    worker: WorkManager,
    tid: Arc<RwLock<Option<Arc<Uuid>>>>,
    handler: AssistantEventHandler,
}

impl App {
    async fn new(
        workspace: &str,
        language: &Option<String>,
        mode: &Option<i32>,
        client_config: HashMap<String, String>,
        metadata: Option<MetaConfig>,
        mcp_config: &Option<String>,
    ) -> Result<Self> {
        let worker = WorkManager::new(
            Uuid::new_v4(),
            workspace,
            language,
            mode,
            client_config,
            metadata,
            mcp_config,
        )
        .await?;
        let handler = AssistantEventHandler::new(worker.evt_sender.subscribe());
        Ok(Self {
            responses: vec![],
            user_input: String::new(),
            input_active: true,
            cursor: 0,
            history: vec![],
            // worker: Arc::new(RwLock::new(worker)),
            worker,
            tid: Arc::new(RwLock::new(None)),
            // output: String::new(),
            // previous_response: AssistantResponse::default(),
            handler,
        })
    }

    async fn get_history(&self) -> Vec<String> {
        // tokio_read_lock!(self.worker, 10000)
        //     .map(|v| v.get_user_inputs())
        //     .unwrap_or(vec![])
        self.worker.get_history()
    }

    async fn start_task(&mut self, input: &str) -> Result<()> {
        let id0 = Uuid::new_v4();
        let id: Arc<Uuid> = Arc::new(id0);
        let task_id = Arc::downgrade(&id);
        // let mut worker = tokio_write_lock!(self.worker, 10000)?.clone();
        let input1 = input.to_owned();

        let old_tid = {
            let mut tid = tokio_write_lock!(self.tid, 10000)?;
            tid.take().as_ref().map(|v| *v.as_ref())
        };
        let _ = self.worker.flushing_memory(old_tid).await;
        let mut worker = self.worker.clone();
        {
            let mut tid = tokio_write_lock!(self.tid, 10000)?;
            tid.replace(id);
        }
        let tid1 = self.tid.clone();
        tokio::spawn(async move {
            if let Err(e) = elogger!(worker.start_task(&task_id, &input1).await) {
                let _ = worker.evt_sender.send(WorkEvent::Error {
                    tid: id0,
                    reason: e.to_string(),
                    retrying: None,
                });
                return;
            }
            if let Ok(mut tid) = tokio_write_lock!(tid1, 10000) {
                tid.take();
            }
        });
        Ok(())
    }
    pub fn poll_events(&mut self) -> Result<Vec<AssistantResponseBox>> {
        let mut result = vec![];
        loop {
            match self.handler.poller.try_recv() {
                Ok(evt) => {
                    match &evt {
                        WorkEvent::Stop(_tid) => {
                            if let Some(item) = self.depacketize(None) {
                                self.history.push(item);
                            }
                            break;
                        }
                        WorkEvent::Progress { progress, .. } => {}
                        _ => {}
                    }
                    if let Some(response_box) = self.depacketize(Some(evt)) {
                        result.push(response_box);
                    }
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    return Err(anyhow!("worker shut down"));
                }
                _ => {
                    break;
                }
            }
        }
        Ok(result)
    }
    // fn start_task(&mut self, input: &str) -> Option {
    //     let id0 = Uuid::new_v4();
    //     let id: Arc<Uuid> = Arc::new(id0);
    //     let task_id = Arc::downgrade(&id);
    //     // let mut worker = tokio_write_lock!(self.worker, 10000)?.clone();
    //     let input1 = input.to_owned();

    //     let old_tid = {
    //         let mut tid = tokio_write_lock!(self.tid, 10000)?;
    //         tid.take().as_ref().map(|v| *v.as_ref())
    //     };
    //     let _ = self.worker.flushing_memory(old_tid).await;
    //     let mut worker = self.worker.clone();
    //     {
    //         let mut tid = tokio_write_lock!(self.tid, 10000)?;
    //         tid.replace(id);
    //     }
    //     let tid1 = self.tid.clone();
    //     tokio::spawn(async move {
    //         if let Err(e) = elogger!(worker.start_task(&task_id, &input1).await) {
    //             let _ = worker.evt_sender.send(WorkEvent::Error {
    //                 tid: id0,
    //                 reason: e.to_string(),
    //                 retrying: None,
    //             });
    //             return;
    //         }
    //         if let Ok(mut tid) = tokio_write_lock!(tid1, 10000) {
    //             tid.take();
    //         }
    //     });
    //     Ok(())
    // }
}

fn ui(frame: &mut Frame, app: &mut App) {
    // Split screen into main area and input area
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(1),    // Response area (expands)
            Constraint::Length(3), // Fixed input area
        ])
        .split(frame.size());

    // ===== RESPONSE AREA =====
    let response_items: Vec<ListItem> = app
        .responses
        .iter()
        .map(|text| {
            let lines: Vec<Line> = text.lines().map(Line::from).collect();
            ListItem::new(Text::from(lines)).style(Style::default().fg(Color::White))
        })
        .collect();

    let response_list = List::new(response_items)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Blue))
                .title("Assistant"),
        )
        .direction(ListDirection::BottomToTop); // Newest at bottom

    frame.render_widget(response_list, chunks[0]);

    // ===== INPUT AREA =====
    let input_style = if app.input_active {
        Style::default().fg(Color::Green)
    } else {
        Style::default().fg(Color::Gray)
    };

    let input_block = Paragraph::new(app.user_input.as_str())
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(input_style)
                .title("Input (Press Enter to send)"),
        )
        .style(input_style);

    frame.render_widget(input_block, chunks[1]);
    frame.set_cursor(
        chunks[1].x + app.user_input.len() as u16 + 1,
        chunks[1].y + 1,
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    cleaner();

    // Terminal setup
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let WorkArgs {
        workspace,
        lang,
        mode,
        token,
        custom_header,
        client_meta,
        mcp_config,
        ..
    } = WorkArgs::parse();
    let workspace_path = PathBuf::from_str(&workspace)?;
    dotenv::dotenv().ok();
    log4rs::init_file(&*common::utils::LOGGER, Default::default()).unwrap();
    let mut client_config = HashMap::new();
    if let Some(t) = token {
        client_config.insert("token".to_owned(), t);
    }
    if let Some(header) = custom_header {
        for (k, v) in header
            .split(",")
            .map(|v| v.split(":").collect::<Vec<&str>>())
            .filter(|v| v.len() >= 2)
            .map(|v| (v[0].to_owned(), v[1].to_owned()))
        {
            client_config.insert(k, v);
        }
    }

    // App state
    let mut app = App::new(
        workspace_path
            .to_str()
            .ok_or(anyhow!("workspace path err"))?,
        &lang,
        &mode,
        client_config,
        client_meta
            .map(|v| serde_json::from_str::<MetaConfig>(&v).ok())
            .unwrap_or(None),
        &mcp_config,
    )
    .await?;

    // Main loop
    loop {
        terminal.draw(|f| ui(f, &mut app))?;

        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Enter if app.input_active => {
                        let user_input = app.user_input.clone();
                        app.input_active = true;
                        app.start_task(&user_input).await?;
                    }
                    KeyCode::Up => {
                        let history = app.get_history().await;
                        let hisotry_len = history.len();
                        app.cursor = (app.cursor + hisotry_len - 1) % hisotry_len;
                        app.user_input = history[app.cursor].clone();
                        app.history = history;
                    }
                    KeyCode::Down => {
                        let history = app.get_history().await;
                        let hisotry_len = history.len();
                        app.cursor = (app.cursor + 1) % hisotry_len;
                        app.user_input = history[app.cursor].clone();
                        app.history = history;
                    }
                    KeyCode::Char(c) if app.input_active => {
                        app.user_input.push(c);
                    }
                    KeyCode::Backspace if app.input_active => {
                        app.user_input.pop();
                    }
                    KeyCode::Esc => break,
                    _ => {}
                }
            }
        }
    }

    // Cleanup
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    disable_raw_mode()?;
    Ok(())
}

// #[derive(Default)]
struct AssistantEventHandler {
    poller: broadcast::Receiver<WorkEvent>,
    polled: Vec<WorkEvent>,
    last_event: Option<WorkEvent>,
    cache: Option<AssistantResponseBox>,
}
impl AssistantEventHandler {
    pub fn new(poller: broadcast::Receiver<WorkEvent>) -> Self {
        Self {
            poller,
            polled: vec![],
            last_event: None,
            cache: None,
        }
    }
    fn depacketize(&mut self, event: Option<WorkEvent>) -> Option<AssistantResponseBox> {
        if event.is_none() {
            return self.cache.take();
        }
        let event1 = event.unwrap();
        let is_streaming = self
            .last_event
            .as_ref()
            .map(|v| v.is_streaming(&event1))
            .unwrap_or(false);
        let mut result = None;
        if is_streaming {
            if let Some(cache1) = &mut self.cache {
                result = cache1.depacketize(&event);
            } else {
                self.cache.replace(event.into());
            }
        }
        self.last_event.replace(event1);
        result
    }
    pub fn poll_events(&mut self) -> Result<Vec<AssistantResponseBox>> {
        let mut result = vec![];
        loop {
            match self.handler.poller.try_recv() {
                Ok(evt) => {
                    match &evt {
                        WorkEvent::Stop(_tid) => {
                            if let Some(item) = self.depacketize(None) {
                                result.push(item);
                            }
                            break;
                        }
                        WorkEvent::Progress { progress, .. } => {}
                        _ => {}
                    }
                    if let Some(response_box) = self.depacketize(Some(evt)) {
                        result.push(response_box);
                    }
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    return Err(anyhow!("worker shut down"));
                }
                _ => {
                    break;
                }
            }
        }
        Ok(result)
    }
}

#[derive(Clone)]
enum AssistantResponseBox {
    UserInput(String),
    Content(AssistantResponseBoxContent),
    Toolcall(AssistantResponseBoxToolcall),
    Error(AssistantResponseErrorBox),
    Usage(AssistantResponseBoxUsage),
}

impl AssistantResponseBox {
    pub fn depacketize(&mut self, event: WorkEvent) -> Vec<Self> {
        let mut result = vec![];
        match event {
            WorkEvent::Content { content, .. } => match self {
                Self::Content(cache) => {
                    cache.push_str(&content);
                }
                Self::Toolcall(_) => {
                    result.push(self.clone());
                    *self = Self::Toolcall(content);
                }
                Self::Error(_) => {
                    result.push(self.clone());
                    *self = Self::Error(content);
                }
            },
            WorkEvent::Toolcall { content, .. } => match self {
                Self::Content(cache) => {
                    cache.push_str(&content);
                }
                Self::Toolcall(_) => {
                    result.push(self.clone());
                    *self = Self::Toolcall(content);
                }
                Self::Error(_) => {
                    result.push(self.clone());
                    *self = Self::Error(content);
                }
            },
            _ => {}
        }
        result
    }
}

#[derive(Clone)]
struct AssistantResponseBoxContent {
    id: Uuid,
    tid: Uuid,
    text: String,
}

#[derive(Clone)]
struct AssistantResponseBoxToolcall {
    id: Uuid,
    tid: Uuid,
    toolcall_id: Uuid,
    portions: Vec<AssistantResponseBoxToolcallPortion>,
}

#[derive(Clone)]
enum AssistantResponseBoxToolcallPortion {
    Content(String),
    Toolcall(String),
    Confirm((String, bool, bool)),
    Ouput(String),
    End(String),
    Error(String),
}
#[derive(Clone)]
struct AssistantResponseErrorBox {
    tid: Uuid,
    reason: String,
}

#[derive(Clone)]
struct AssistantResponseBoxUsage {
    tid: Uuid,
    usage: CompletionUsage,
}

#[derive(Clone)]
struct AssistantResponseBoxError {
    tid: Uuid,
    reason: String,
    retrying: Option<bool>,
}
