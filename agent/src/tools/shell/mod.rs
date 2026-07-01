//! `shell` 命令行工具，负责启动并管理不同平台下(linux shell/mac shell/windows cmd)的命令行
//!
//! 目前该工具支持linux/windows，mac上部分功能受限
use crate::llm::manager::WorkLLMManager;
use crate::tools::{OpenAISchema, shell_command_status_checker};
use crate::work::WorkEvent;
use anyhow::anyhow;
use common::tokio_read_buf_stdio;
use common::utils::TOOLCALL_TIMEOUT;
use serde::{Deserialize, Serialize};
use std::usize;
use std::{
    sync::Weak,
    time::{Duration, Instant},
};
use tokio::{io::AsyncReadExt, process::Child};
use uuid::Uuid;

#[cfg(not(target_os = "windows"))]
pub mod shell_linux;
#[cfg(not(target_os = "windows"))]
pub use shell_linux::{
    run_shell_command, run_shell_command_toolchain_desc, run_shell_command_toolchain_name,
    run_shell_command_toolchain_schema,
};

#[cfg(target_os = "windows")]
pub mod shell_win;
#[cfg(target_os = "windows")]
pub use shell_win::{
    run_shell_command, run_shell_command_toolchain_desc, run_shell_command_toolchain_name,
    run_shell_command_toolchain_schema,
};

#[derive(Debug, Default, Clone)]
pub struct RunShellCommandResult {
    pub command: String,
    pub directory: Option<String>,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
    pub error: Option<String>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub background_pids: Vec<u32>,
    pub process_group_pgid: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize, OpenAISchema)]
pub struct RunShellCommandParam {
    #[param(description = "Exact bash command to execute as `bash -c <command>`")]
    pub command: String,
    #[param(
        description = "Optional. Brief description of the command for the user. Be specific and concise. Ideally a single sentence. Can be up to 3 sentences for clarity. No line breaks."
    )]
    pub description: Option<String>,
    #[param(
        description = "Optional. Directory to run the command in, if not the project root directory. Must be relative to the project root directory and must already exist."
    )]
    pub directory: Option<String>,
}
enum CommandOutput {
    Status(i32),
    Signal(i32),
    Stdout(String),
    Stderr(String),
    Pids(Vec<u32>),
}

fn run_shell_command_runner_stdio(
    task_id: &Weak<Uuid>,
    id: &str,
    toolcall_id: &str,
    cmd: &str,
    child: &mut Child,
    sndr: &tokio::sync::mpsc::UnboundedSender<CommandOutput>,
    esdr: &tokio::sync::broadcast::Sender<i32>,
    evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
) {
    if let Some(mut stdout) = child.stdout.take() {
        let sndr1 = sndr.clone();
        let task_id1 = task_id.clone();
        let cmd1 = cmd.to_owned();
        let mut ercvr = esdr.subscribe();
        let evt_sndr1 = evt_sndr.clone();
        let id1 = id.to_owned();
        let toolcall_id1 = toolcall_id.to_owned();
        tokio::task::spawn(async move {
            let mut cache = vec![];
            let mut data = Vec::with_capacity(1024);
            let mut checker = Instant::now();
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            let reason = loop {
                let elipsed = checker.elapsed().as_millis();
                let task_id2 = task_id1.upgrade();
                if task_id2.is_none() {
                    break "task_end".to_owned();
                } else if elipsed > *TOOLCALL_TIMEOUT as u128 {
                    break "timeout".to_owned();
                } else if let Ok(_) = ercvr.try_recv() {
                    break "cmd_end".to_owned();
                }
                let task_idv = *task_id2.unwrap();
                if let Ok(rst) = tokio_read_buf_stdio!(stdout, &mut data, 5000) {
                    match rst {
                        Ok(n) => {
                            if n > 0 {
                                // println!("collecting {n}");
                                cache.append(&mut data);
                                data.clear();
                                if let Some((n, d)) = common::utils::shrink_to_fit_with_detection(&cache) {
                                    // 发送stdout给收集器，用于llm总结
                                    let _ = sndr1.send(CommandOutput::Stdout(d.clone()));
                                    // 发送work evt，用于反馈用户
                                    let _ = evt_sndr1.send(WorkEvent::toolcall_output(
                                        task_idv,
                                        &id1,
                                        &toolcall_id1,
                                        &d,
                                    ));
                                    cache.drain(..n);
                                    // println!("cache {} {n}", cache.len());
                                }
                                // if let Ok(d) = std::str::from_utf8(&cache) {}
                                checker = Instant::now();
                            } else {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                continue;
                            }
                        }
                        Err(e) => {
                            break e.to_string();
                        }
                    }
                }
                ticker.tick().await;
            };
            log::debug!("Quitting {id1} '{cmd1}' stdout from {reason}");
        });
    }
    if let Some(mut stderr) = child.stderr.take() {
        let sndr1 = sndr.clone();
        let task_id1 = task_id.clone();
        let cmd1 = cmd.to_owned();
        let mut ercvr = esdr.subscribe();
        let evt_sndr1 = evt_sndr.clone();
        let id1 = id.to_owned();
        let toolcall_id1 = toolcall_id.to_owned();
        tokio::task::spawn(async move {
            let mut cache = vec![];
            let mut data = Vec::with_capacity(1024);
            let mut checker = Instant::now();
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            let reason = loop {
                let elipsed = checker.elapsed().as_millis();
                let task_id2 = task_id1.upgrade();
                if task_id2.is_none() {
                    break "task_end".to_owned();
                } else if elipsed > *TOOLCALL_TIMEOUT as u128 {
                    break "timeout".to_owned();
                } else if let Ok(_) = ercvr.try_recv() {
                    break "cmd_end".to_owned();
                }
                let task_idv = *task_id2.unwrap();
                if let Ok(rst) = tokio_read_buf_stdio!(stderr, &mut data, 5000) {
                    match rst {
                        Ok(n) => {
                            if n > 0 {
                                // println!("collecting e {n}");
                                cache.append(&mut data);
                                data.clear();
                                if let Some((n, d)) = common::utils::shrink_to_fit_with_detection(&cache) {
                                    // 发送stdout给收集器，用于llm总结
                                    let _ = sndr1.send(CommandOutput::Stderr(d.clone()));
                                    // 发送work evt，用于反馈用户
                                    let _ = evt_sndr1.send(WorkEvent::toolcall_error(
                                        task_idv,
                                        &id1,
                                        &toolcall_id1,
                                        &d,
                                    ));
                                    cache.drain(..n);
                                }
                                // if let Ok(d) = std::str::from_utf8(&cache) {
                                //     let _ = sndr1.send((3, d.to_owned()));
                                //     let _ =
                                //         evt_sndr1.send(WorkEvent::toolcall_output(d, Some(&id1)));
                                //     cache.clear();
                                // }
                                checker = Instant::now();
                            } else {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                continue;
                            }
                        }
                        Err(e) => {
                            break e.to_string();
                        }
                    }
                }
                ticker.tick().await;
            };
            log::debug!("Quitting {id1} '{cmd1}' stderr from {reason}");
        });
    }
}

async fn run_shell_command_runner_output_collect(
    task_id: &Weak<Uuid>,
    llm: &Weak<WorkLLMManager>,
    esdr: &tokio::sync::broadcast::Sender<i32>,
    mut rcvr: tokio::sync::mpsc::UnboundedReceiver<CommandOutput>,
    result: &mut RunShellCommandResult,
) {
    // 检查是否有stdout/stderr，10秒内没有输出则强制退出
    let mut timer = Instant::now();
    // let mut result = RunShellCommandResult::default();
    let mut stdout = &mut result.stdout;
    let mut stderr = &mut result.stderr;
    let mut stdoutput = String::new();
    let mut stderror = String::new();
    let bg_pids = &mut result.background_pids;
    let exit_code = &mut result.exit_code;
    let signal_code = &mut result.signal;
    let mut ercvr = esdr.subscribe();
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    let mut eof = false;
    let mut patience = 3000;
    loop {
        let elipsed = timer.elapsed().as_millis();
        // println!("elipsed {elipsed}");
        if elipsed > patience {
            if patience < 500 {
                break;
            }
            let status = shell_command_status_checker(
                &result.command,
                &stdoutput,
                &stderror,
                elipsed / 1000,
                llm,
            )
            .await
            .unwrap_or("pending".to_owned());
            if status == "pending" {
                log::debug!("Extending wait time");
                patience -= 100;
            } else {
                break;
            }
        }
        if task_id.upgrade().is_none() {
            break;
        } else if ercvr.try_recv().is_ok() {
            eof = true;
        }
        match rcvr.try_recv() {
            Ok(CommandOutput::Status(d)) => {
                exit_code.replace(d);
            }
            Ok(CommandOutput::Signal(d)) => {
                signal_code.replace(d);
            }
            Ok(CommandOutput::Stdout(d)) => {
                if stdout.is_none() {
                    stdout.replace(String::new());
                }
                stdoutput.push_str(&d);
                if let Some(v) = &mut stdout {
                    v.push_str(&d);
                }
                timer = Instant::now();
            }
            Ok(CommandOutput::Stderr(d)) => {
                if stderr.is_none() {
                    stderr.replace(String::new());
                }
                // stdoutput.push_str(&d);
                stderror.push_str(&d);
                if let Some(v) = &mut stderr {
                    v.push_str(&d);
                }
                timer = Instant::now();
            }
            Ok(CommandOutput::Pids(mut d)) => {
                bg_pids.append(&mut d);
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                break;
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                if eof {
                    break;
                }
            }
        }
        ticker.tick().await;
        // if let Some(id) = result.process_group_pgid {
        //     let a = utils::get_unix_children(id);
        //     println!("a id {id} {a:?}");
        // }
    }
    // result.stdout = stdout_datas.map(|v| v.join(""));
    // result.stderr = stderr_datas.map(|v| v.join(""));
}

pub fn run_shell_command_format(result: &RunShellCommandResult) -> String {
    let mut directory = "(root)".to_owned();
    let mut stdout = "(empty)".to_owned();
    let mut stderr = "(empty)".to_owned();
    let mut error = "(empty)".to_owned();
    let mut code = "(none)".to_owned();
    let mut signal = "(none)".to_owned();
    // let mut pids = "(none)".to_owned();
    let mut pgid = "(none)".to_owned();
    // let mut cmd = "(none)".to_owned();
    if let Some(d) = &result.directory {
        directory = d.clone();
    }
    if let Some(s) = &result.stdout {
        stdout = s.clone();
    }
    if let Some(s) = &result.stderr {
        stderr = s.clone();
    }
    if let Some(s) = result.exit_code {
        code = s.to_string();
    }
    if let Some(s) = result.signal {
        signal = s.to_string();
    }
    let pids = result
        .background_pids
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<String>>()
        .join(",");
    if let Some(s) = result.process_group_pgid {
        pgid = s.to_string();
    }
    if let Some(s) = &result.error {
        error = s.to_string();
    }
    let cmd = result.command.clone();
    format!(
        r#"Command: "{cmd}".
Directory: "{directory}".
Stdout: "{stdout}".
Stderr: "{stderr}".
Error: "{error}".
Exit Code: "{code}".
Signal: "{signal}".
Background PIDs: "{pids}".
Process Group PGID: "{pgid}""#
    )
}
