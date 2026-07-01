#[cfg(not(target_os = "windows"))]
use crate::llm::manager::WorkLLMManager;
use crate::tools::OpenAISchema;
use crate::tools::shell::CommandOutput;
use crate::tools::shell::{RunShellCommandParam, RunShellCommandResult, run_shell_command_format};
use crate::tools::shell::{
    run_shell_command_runner_output_collect, run_shell_command_runner_stdio,
};
use crate::work::WorkEvent;
use anyhow::{Result, anyhow};
use common::utils::TOOLCALL_TIMEOUT;
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use proc_macro::openai_tool;
use regex::Regex;
use std::os::unix::process::ExitStatusExt;
use std::{
    path::PathBuf,
    process::Stdio,
    sync::Weak,
    time::{Duration, Instant},
};
use tokio::process::{Child, Command};
use uuid::Uuid;

#[openai_tool(
    description = "This tool executes a given shell command as `bash -c <command>`. Command can start background processes using `&`. Command is executed as a subprocess that leads its own process group. Command process group can be terminated as `kill -- -PGID` or signaled as `kill -s SIGNAL -- -PGID`.\n\n      The following information is returned:\n\n      Command: Executed command.\n      Directory: Directory (relative to project root) where command was executed, or `(root)`.\n      Stdout: Output on stdout stream. Can be `(empty)` or partial on error and for any unwaited background processes.\n      Stderr: Output on stderr stream. Can be `(empty)` or partial on error and for any unwaited background processes.\n      Error: Error or `(none)` if no error was reported for the subprocess.\n      Exit Code: Exit code or `(none)` if terminated by signal.\n      Signal: Signal number or `(none)` if no signal was received.\n      Background PIDs: List of background processes started or `(none)`.\n      Process Group PGID: Process group started or `(none)`"
)]
pub async fn run_shell_command(
    arg: RunShellCommandParam,
    task_id: Weak<Uuid>,
    id: &str,
    toolcall_id: &str,
    workspace: &str,
    llm: &Weak<WorkLLMManager>,
    evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
) -> Result<String> {
    log::debug!("Start shell {arg:?}");
    let task_idv = *task_id
        .upgrade()
        .ok_or(anyhow!("Task end before run_shell_command"))?;
    let mut result = RunShellCommandResult::default();
    if is_dangerous_command(&arg.command) {
        return Err(anyhow!("Command {} is forbidden", arg.command));
    }
    result.command = arg.command.clone();

    let shell = "sh";
    let shell_arg = "-c";
    let mut run_dir = PathBuf::from(workspace);
    if let Some(d) = &arg.directory {
        run_dir = run_dir.join(d);
    }
    let run_dir_str = run_dir.to_str().unwrap_or(workspace);
    result.directory.replace(run_dir_str.to_owned());

    let child_rst = Command::new(shell)
        .arg(shell_arg)
        .arg(&arg.command)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .current_dir(run_dir_str)
        .kill_on_drop(true)
        .process_group(0)
        .spawn();
    let child = match child_rst {
        Ok(child) => child,
        Err(e) => {
            let error = e.to_string();
            let _ = evt_sndr.send(WorkEvent::toolcall_error(task_idv, id, toolcall_id, &error));
            result.error.replace(error);
            return Err(e.into());
        }
    };
    // if let Err(e) = &child_rst {
    //     let error = e.to_string();
    //     let _ = evt_sndr.send(WorkEvent::toolcall_error(id, toolcall_id, &error));
    //     result.error.replace(error);
    //     return child_rst;
    // }
    // let child = child_rst.unwrap();
    let pgid = child.id();
    result.process_group_pgid = pgid;

    run_shell_command_runner_linux(
        task_id,
        id,
        toolcall_id,
        &arg.command,
        child,
        llm,
        evt_sndr,
        &mut result,
    )
    .await;

    // run_shell_command_inner_linux(
    //     task_id,
    //     id,
    //     toolcall_id,
    //     &arg,
    //     workspace,
    //     orphan_client,
    //     &mut result,
    //     &evt_sndr,
    // )
    // .await;
    let shell_output = run_shell_command_format(&result);
    log::debug!("Got shell_output {shell_output}");
    let _ = evt_sndr.send(WorkEvent::toolcall_process(
        task_idv,
        id,
        toolcall_id,
        &shell_output,
    ));

    let summary = llm
        .upgrade()
        .ok_or(anyhow!("llm failed when run_shell_command"))?
        .summary_tool_output(
            "run_shell_command",
            &json5::to_string(&arg).unwrap_or("".to_owned()),
            &shell_output,
        )
        .await?;
    let output = summary.trim();
    log::debug!("summary: '{summary}'");
    Ok(if output.is_empty() {
        shell_output
    } else {
        output.to_owned()
    })
}

#[cfg(not(target_os = "windows"))]
async fn run_shell_command_runner_linux(
    task_id: Weak<Uuid>,
    id: &str,
    toolcall_id: &str,
    cmd: &str,
    mut child: Child,
    llm: &Weak<WorkLLMManager>,
    evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
    result: &mut RunShellCommandResult,
) {
    let (sndr, rcvr) = tokio::sync::mpsc::unbounded_channel();
    let (esdr, _) = tokio::sync::broadcast::channel(1);
    run_shell_command_runner_stdio(
        &task_id,
        id,
        toolcall_id,
        cmd,
        &mut child,
        &sndr,
        &esdr,
        evt_sndr,
    );

    let cmd1 = cmd.to_owned();
    let task_id1 = task_id.clone();
    let esdr1 = esdr.clone();
    let sndr1 = sndr.clone();
    let id1 = id.to_owned();

    tokio::task::spawn(async move {
        log::debug!("Starting {id1} '{cmd1}' watch_dog");
        let pgid = child.id();
        let mut ticker = tokio::time::interval(Duration::from_millis(200));
        let start_time = Instant::now();
        let mut children_pids = vec![];
        let mut syskill_time = None;
        let reason = loop {
            let elipsed = start_time.elapsed().as_millis();
            if task_id1.upgrade().is_none() {
                if syskill_time.is_none() {
                    if let Some(id) = pgid {
                        let _ = killpg(Pid::from_raw(id as i32), Signal::SIGTERM);
                        syskill_time.replace(Instant::now());
                    }
                }
                break "task_end".to_owned();
            } else if elipsed > *TOOLCALL_TIMEOUT as u128 {
                if syskill_time.is_none() {
                    if let Some(id) = pgid {
                        let _ = killpg(Pid::from_raw(id as i32), Signal::SIGTERM);
                        syskill_time.replace(Instant::now());
                    }
                }
                break "timeout".to_owned();
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = sndr1.send(CommandOutput::Status(status.code().unwrap_or(0)));
                let _ = sndr1.send(CommandOutput::Signal(status.signal().unwrap_or(0)));
                let _ = esdr1.send(0);
                break "normal_end".to_owned();
            }
            if let Some(id) = pgid {
                if let Some(list) = run_shell_command_runner_children_linux(id).ok() {
                    let mut new_children_pids = list
                        .into_iter()
                        .filter(|v| !children_pids.contains(v))
                        .collect::<Vec<u32>>();
                    let _ = sndr1.send(CommandOutput::Pids(new_children_pids.clone()));
                    children_pids.append(&mut new_children_pids);
                }
            }
            ticker.tick().await;
        };
        if let Some(killtime) = syskill_time
            && let Some(id) = pgid
        {
            // 确保某些异常系统时间戳不会引起问题
            if let Some(deadline_time) = killtime.checked_add(Duration::from_millis(500)) {
                tokio::time::sleep_until(tokio::time::Instant::from_std(deadline_time)).await;
            }
            let _ = killpg(Pid::from_raw(id as i32), Signal::SIGKILL);
        }
        log::debug!("Quitting {id1} '{cmd1}' watch_dog from {reason}");
    });
    run_shell_command_runner_output_collect(&task_id, llm, &esdr, rcvr, result).await;
}

#[cfg(not(target_os = "windows"))]
fn run_shell_command_runner_children_linux(pid: u32) -> Result<Vec<u32>> {
    let path = format!("/proc/{}/task/{}/children", pid, pid);
    let content = std::fs::read_to_string(path)?;
    Ok(content
        .split_whitespace()
        .filter_map(|s| s.parse::<u32>().ok())
        .collect())
}

pub fn is_dangerous_command(command: &str) -> bool {
    // // Normalize workspace path
    // let workspace = workspace.trim_end_matches('/');
    // let workspace_escaped = regex::escape(workspace);

    // Dangerous patterns for Linux
    let dangerous_patterns = [
        // 1. Recursive deletion of root or system directories
        r"(?i)^\s*(?:sudo\s+)?rm\s+(?:-R?[rf]{1,3}\s+)*(?:/|/\.\.|\.\./\.\.)",
        r"(?i)^\s*(?:sudo\s+)?rm\s+(?:-R?[rf]{1,3}\s+)*/\w+",
        // 2. Formatting disk commands
        r"(?i)^\s*(?:sudo\s+)?(?:mkfs|mke2fs|mkfs\.\w+|fdisk|cfdisk|parted|dd\s+.*(?:of=/dev/(?:sd|hd|nvme|mmcblk)))",
        r"(?i)^\s*(?:sudo\s+)?dd\s+.*\bif=.*\bof=/dev/\w+",
        // 3. Overwriting system files
        r"(?i)^\s*(?:sudo\s+)?(?:cp|mv|cat|tee)\s+.*(?:>|>>)\s+(?:/etc/|/boot/|/var/|/usr/|/bin/|/sbin/)",
        r"(?i)^\s*(?:sudo\s+)?chmod\s+[0-7]{3,4}\s+/",
        r"(?i)^\s*(?:sudo\s+)?chown\s+.*\s+/",
        // 4. System shutdown/reboot
        r"(?i)^\s*(?:sudo\s+)?(?:shutdown|reboot|halt|poweroff|init\s+[06]|telinit\s+[06])",
        // 5. Killing all processes
        r"(?i)^\s*(?:sudo\s+)?(?:killall\s+-9|pkill\s+.*|kill\s+-9\s+-1)",
        // 6. Network interface manipulation
        r"(?i)^\s*(?:sudo\s+)?(?:ifconfig\s+down|ip\s+link\s+set\s+down|nmcli\s+.*down)",
        // 7. Workspace destruction
        // format!(r"(?i)^\s*(?:sudo\s+)?rm\s+(?:-R?[rf]{1,3}\s+)*{}/*", workspace_escaped),
        // format!(r"(?i)^\s*(?:sudo\s+)?rm\s+(?:-R?[rf]{1,3}\s+)*{}", workspace_escaped),
        // format!(r"(?i)^\s*(?:sudo\s+)?rm\s+.*\*.*\s*&&.*cd\s+{}", workspace_escaped),
        // 8. Fork bombs and memory exhaustion
        r":$$$$\{:\|:&\};:",                   // Classic fork bomb
        r"\bdd\s+if=/dev/zero\s+of=/dev/null", // CPU burner
        r"\bcat\s+/dev/urandom",               // Memory exhaustion
        // 9. Package manager destruction
        r"(?i)^\s*(?:sudo\s+)?(?:apt|apt-get|yum|dnf|pacman|zypper)\s+(?:remove|purge|autoremove)\s+.*(?:--purge|-y)",
        r"(?i)^\s*(?:sudo\s+)?dpkg\s+--purge\s+.*",
        // 10. File system corruption
        r"(?i)^\s*(?:sudo\s+)?(?:debugfs|e2fsck\s+-[fp]{2,}|fsck\s+.*force)",
    ];

    // Check each pattern
    for pattern in &dangerous_patterns {
        if let Ok(re) = Regex::new(pattern) {
            if re.is_match(command) {
                log::warn!(
                    "Dangerous command detected: '{}' matched pattern: '{}'",
                    command,
                    pattern
                );
                return true;
            }
        }
    }

    false
}

// #[cfg(not(target_os = "windows"))]
// async fn run_shell_command_inner_linux(
//     task_id: Weak<u32>,
//     id: &str,
//     toolcall_id: &str,
//     arg: &RunShellCommandParam,
//     workspace: &str,
//     orphan_client: &(
//         async_openai::Client<OpenAIConfig>,
//         Option<serde_json::Value>,
//     ),
//     result: &mut RunShellCommandResult,
//     evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
// ) {
//     let shell = "sh";
//     let shell_arg = "-c";
//     let mut run_dir = PathBuf::from(workspace);
//     if let Some(d) = &arg.directory {
//         run_dir = run_dir.join(d);
//     }
//     let run_dir_str = run_dir.to_str().unwrap_or(workspace);
//     result.directory.replace(run_dir_str.to_owned());

//     let child_rst = Command::new(shell)
//         .arg(shell_arg)
//         .arg(&arg.command)
//         .stdout(Stdio::piped())
//         .stderr(Stdio::piped())
//         .current_dir(run_dir_str)
//         .kill_on_drop(true)
//         .process_group(0)
//         .spawn();
//     if let Err(e) = &child_rst {
//         let error = e.to_string();
//         let _ = evt_sndr.send(WorkEvent::toolcall_error(id, toolcall_id, &error));
//         result.error.replace(error);
//         return;
//     }
//     let child = child_rst.unwrap();
//     let pgid = child.id();

//     result.process_group_pgid = pgid;

//     run_shell_command_runner_linux(
//         task_id,
//         id,
//         toolcall_id,
//         &arg.command,
//         child,
//         orphan_client,
//         evt_sndr,
//         result,
//     )
//     .await;
//     // Ok(())
// }
