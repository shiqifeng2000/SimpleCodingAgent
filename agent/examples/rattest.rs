use ratatui::crossterm::ExecutableCommand;
use ratatui::crossterm::{
    event::{self, Event, KeyCode, KeyEvent},
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    widgets::{Block, Borders, Paragraph},
};
use std::io;

struct App {
    events: Vec<String>,
    should_quit: bool,
}

impl App {
    fn new() -> Self {
        Self {
            events: vec!["应用启动".to_string(), "等待事件...".to_string()],
            should_quit: false,
        }
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Key(KeyEvent { code, .. }) => {
                let description = match code {
                    KeyCode::Char('q') => {
                        self.should_quit = true;
                        "按下了 'q'，准备退出".to_string()
                    }
                    KeyCode::Char(c) => format!("按下了字符 '{}'", c),
                    KeyCode::Enter => "按下了回车".to_string(),
                    KeyCode::Left => "按下了左箭头".to_string(),
                    KeyCode::Right => "按下了右箭头".to_string(),
                    KeyCode::Up => "按下了上箭头".to_string(),
                    KeyCode::Down => "按下了下箭头".to_string(),
                    KeyCode::Esc => "按下了 ESC".to_string(),
                    KeyCode::Tab => "按下了 Tab".to_string(),
                    _ => format!("其他按键: {:?}", code),
                };

                self.events.push(description);

                // 只保留最近10个事件
                if self.events.len() > 10 {
                    self.events.remove(0);
                }
            }
            Event::Mouse(_) => {
                self.events.push("鼠标事件".to_string());
            }
            Event::Resize(width, height) => {
                self.events
                    .push(format!("窗口大小改变: {}x{}", width, height));
            }
            _ => {}
        }
    }
}

fn main() -> Result<(), io::Error> {
    // 1. 设置终端
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    stdout.execute(EnterAlternateScreen)?;

    // 2. 创建 Ratatui 终端实例
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    // 3. 创建应用状态
    let mut app = App::new();

    // 4. 主事件循环
    while !app.should_quit {
        // 🔴 关键：事件驱动渲染
        // 只在有事件时才重绘，而不是连续渲染

        // 等待事件（超时100ms）
        if event::poll(std::time::Duration::from_millis(100))? {
            // 读取事件
            let event = event::read()?;

            // 处理事件
            app.on_event(event);

            // 🎨 有事件发生，重新渲染！
            terminal.draw(|frame| {
                render_app(frame, &app);
            })?;
        } else {
            // 无事件，跳过渲染
            // 这里可以处理其他后台任务
        }
    }

    // 5. 清理终端
    terminal.backend_mut().execute(LeaveAlternateScreen)?;
    disable_raw_mode()?;

    Ok(())
}

fn render_app(frame: &mut ratatui::Frame, app: &App) {
    let layout = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(3), // 标题
            Constraint::Min(3),    // 事件列表
            Constraint::Length(3), // 帮助信息
        ])
        .split(frame.size());

    // 1. 标题区域
    let title_block = Block::default()
        .borders(Borders::ALL)
        .title("🎯 事件驱动 TUI 应用");

    let title_paragraph = Paragraph::new("事件发生时才渲染，减少不必要的重绘")
        .block(title_block)
        .centered();

    frame.render_widget(title_paragraph, layout[0]);

    // 2. 事件列表区域
    let events_block = Block::default()
        .borders(Borders::ALL)
        .title(format!("事件列表 (共 {} 个)", app.events.len()));

    let events_text = app
        .events
        .iter()
        .rev() // 最新的在前
        .enumerate()
        .map(|(i, event)| format!("{}. {}", i + 1, event))
        .collect::<Vec<_>>()
        .join("\n");

    let events_paragraph = Paragraph::new(events_text).block(events_block);

    frame.render_widget(events_paragraph, layout[1]);

    // 3. 帮助区域
    let help_text = vec![
        "📝 按键说明:".to_string(),
        "  • 任意字符键 - 记录按键".to_string(),
        "  • 方向键 - 移动".to_string(),
        "  • q - 退出应用".to_string(),
        "".to_string(),
        "💡 注意: 只有事件发生时界面才会更新！".to_string(),
    ]
    .join("\n");

    let help_paragraph =
        Paragraph::new(help_text).block(Block::default().borders(Borders::ALL).title("帮助"));

    frame.render_widget(help_paragraph, layout[2]);
}
