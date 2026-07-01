use crate::tools::OpenAISchema;
use crate::tools::shell::CommandOutput;
use crate::tools::shell::{RunShellCommandParam, RunShellCommandResult, run_shell_command_format};
use crate::tools::shell::{
    run_shell_command_runner_output_collect, run_shell_command_runner_stdio,
};
use crate::work::WorkEvent;
use crate::work::WorkLLMManager;
use anyhow::{Result, anyhow};
use common::elogger;
use common::utils::TOOLCALL_TIMEOUT;
use proc_macro::openai_tool;
use regex::Regex;
use std::{
    path::PathBuf,
    process::Stdio,
    sync::Weak,
    time::{Duration, Instant},
};
use tokio::process::{Child, Command};
use uuid::Uuid;
use windows::Win32::Foundation::{CloseHandle, HANDLE};
// JOB_OBJECT_LIMIT_BREAKAWAY_OK/JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK
use windows::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicProcessIdList, JobObjectExtendedLimitInformation, QueryInformationJobObject,
    SetInformationJobObject,
};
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

    let shell = "cmd.exe";
    let shell_arg = "/C";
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

    let job = ShellJob::new()?;
    job.assign(&child)?;
    let pgid = child.id();
    result.process_group_pgid = pgid;

    run_shell_command_runner_windows(
        task_id,
        id,
        toolcall_id,
        &arg.command,
        child,
        llm,
        evt_sndr,
        &mut result,
        job,
    )
    .await;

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
    // let a = summarize_with_llm(&shell_output, orphan_client)
    //     .await
    //     .unwrap_or(shell_output);
    log::debug!("summary: '{summary}'");
    Ok(if output.is_empty() {
        shell_output
    } else {
        output.to_owned()
    })
}

async fn run_shell_command_runner_windows(
    task_id: Weak<Uuid>,
    id: &str,
    toolcall_id: &str,
    cmd: &str,
    mut child: Child,
    llm: &Weak<WorkLLMManager>,
    evt_sndr: &tokio::sync::broadcast::Sender<WorkEvent>,
    result: &mut RunShellCommandResult,
    // handle: windows::Win32::Foundation::HANDLE,
    job: ShellJob,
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
    // let handle_box = unsafe { Arc::from_raw(handle.0) };
    tokio::task::spawn(async move {
        log::debug!("Starting {id1} '{cmd1}' watch_dog");
        // let pgid = child.id();
        let mut ticker = tokio::time::interval(Duration::from_millis(200));
        let start_time = Instant::now();
        let mut children_pids = vec![];
        // let mut sent_syskill = false;
        let reason = loop {
            let elipsed = start_time.elapsed().as_millis();
            if task_id1.upgrade().is_none() {
                break "task_end".to_owned();
            } else if elipsed > *TOOLCALL_TIMEOUT as u128 {
                if elipsed - *TOOLCALL_TIMEOUT as u128 > 200 {
                    break "timeout".to_owned();
                }
            }
            if let Ok(Some(status)) = child.try_wait() {
                use crate::tools::shell::CommandOutput;

                let _ = sndr1.send(CommandOutput::Status(status.code().unwrap_or(0)));
                let _ = sndr1.send(CommandOutput::Signal(status.code().unwrap_or(0)));
                let _ = esdr1.send(0);
                break "normal_end".to_owned();
            }

            let mut new_children_pids = job
                .pids()
                .unwrap_or(vec![])
                .into_iter()
                .filter(|v| !children_pids.contains(v))
                .collect::<Vec<u32>>();
            let _ = sndr1.send(CommandOutput::Pids(new_children_pids.clone()));
            children_pids.append(&mut new_children_pids);
            ticker.tick().await;
        };
        drop(job);
        log::debug!("Quitting {id1} '{cmd1}' watch_dog from {reason}");
    });
    // run_shell_command_runner_output_collect(&task_id, orphan_client, &esdr, rcvr, result).await;
    run_shell_command_runner_output_collect(&task_id, llm, &esdr, rcvr, result).await;
    // Ok(())
}

// fn run_shell_command_runner_children_windows(handle_inner: &Arc<c_void>) -> Result<Vec<u32>> {
//     use windows::Win32::System::JobObjects::JOBOBJECT_BASIC_PROCESS_ID_LIST;
//     let handle = HANDLE(Arc::as_ptr(handle_inner) as *mut c_void);
//     unsafe {
//         use windows::Win32::System::JobObjects::{
//             JobObjectBasicProcessIdList, QueryInformationJobObject,
//         };

//         let mut buf: [u8; 4096] = [0; 4096];
//         let mut ret_len = 0u32;
//         QueryInformationJobObject(
//             Some(handle),
//             JobObjectBasicProcessIdList,
//             buf.as_mut_ptr() as _,
//             buf.len() as u32,
//             Some(&mut ret_len),
//         )?;
//         let info = &*(buf.as_ptr() as *const JOBOBJECT_BASIC_PROCESS_ID_LIST);
//         // println!("info {info:?}");
//         // let pids = std::slice::from_raw_parts(
//         //     info.ProcessIdList.as_ptr(),
//         //     info.NumberOfAssignedProcesses as usize,
//         // );
//         Ok(info.ProcessIdList.iter().map(|v| *v as u32).collect())
//     }
// }

struct ShellJob {
    handle: HANDLE,
}

impl ShellJob {
    fn new() -> windows::core::Result<Self> {
        unsafe {
            let handle = CreateJobObjectW(None, None)?;

            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();

            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            //      JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            // | JOB_OBJECT_LIMIT_BREAKAWAY_OK
            // | JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK

            SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const _,
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )?;

            Ok(Self { handle })
        }
    }

    fn assign(&self, child: &Child) -> windows::core::Result<()> {
        unsafe {
            // let handle = HANDLE(child.raw_handle() as isize);
            if let Some(raw_handle) = child.raw_handle() {
                let _ = elogger!(AssignProcessToJobObject(self.handle, HANDLE(raw_handle)));
            }
        }
        Ok(())
    }

    fn pids(&self) -> windows::core::Result<Vec<u32>> {
        unsafe {
            let mut buffer = vec![0u8; 4096];
            let mut ret_len = 0u32;

            QueryInformationJobObject(
                Some(self.handle),
                JobObjectBasicProcessIdList,
                buffer.as_mut_ptr() as *mut _,
                buffer.len() as u32,
                Some(&mut ret_len),
            )?;

            let info = &*(buffer.as_ptr() as *const JOBOBJECT_BASIC_PROCESS_ID_LIST);

            let count = info.NumberOfProcessIdsInList as usize;
            let base = info.ProcessIdList.as_ptr();
            let slice = std::slice::from_raw_parts(base, count);

            Ok(slice.iter().map(|pid| *pid as u32).collect())
        }
    }
}

unsafe impl Send for ShellJob {}
unsafe impl Sync for ShellJob {}

impl Drop for ShellJob {
    fn drop(&mut self) {
        unsafe {
            let _ = CloseHandle(self.handle);
        }
    }
}

fn is_dangerous_command(command: &str) -> bool {
    // Patterns for dangerous Windows commands
    let dangerous_patterns = [
        // 格式化磁盘
        r"(?i)\bformat\s+[A-Z]:",           // format C:, format D:
        r"(?i)\bclean\s+[A-Z]:",            // clean C:, clean D:
        r"(?i)\bdiskpart",                  // diskpart commands
        r"(?i)\bchkdsk\s+[A-Z]:\s*/[fprx]", // chkdsk with repair flags
        // 删除磁盘文件
        r"(?i)\bdel\s+/[sq]\s+[A-Z]:\\",   // del /s /q C:\
        r"(?i)\berase\s+/[sq]\s+[A-Z]:\\", // erase /s /q C:\
        r"(?i)\brmdir\s+/[sq]\s+[A-Z]:\\", // rmdir /s /q C:\
        r"(?i)\brd\s+/[sq]\s+[A-Z]:\\",    // rd /s /q C:\
        // 注册表修改
        r"(?i)\breg\s+(delete|unload)", // reg delete, reg unload
        // 系统命令
        r"(?i)\bshutdown\s+/[psf]",      // shutdown with force flags
        r"(?i)\btaskkill\s+/[fim]\s+/t", // taskkill with force/tree
        // 网络相关
        r"(?i)\bnetsh\s+firewall",    // netsh firewall changes
        r"(?i)\bnetsh\s+advfirewall", // netsh advfirewall
        // 系统危险命令
        r#"(?i)\bpowershell\s+-[Cc]ommand\s+['\"]Remove-Item\s+-[Rr]ecurse"#,
        r#"(?i)\bpowershell\s+-[Cc]ommand\s+['\"]Format-Volume"#,
    ];
    for pattern in &dangerous_patterns {
        if let Ok(re) = Regex::new(pattern) {
            if re.is_match(command) {
                return true;
            }
        }
    }
    false
}

#[tokio::test]
async fn test_shell_job() {
    let mut child = Command::new("cmd.exe")
        .arg("/C")
        .arg("echo 'helloworld' &&ping 127.0.0.1 -t")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    println!("pid {pid}");
    let job = ShellJob::new().unwrap();
    println!("assigning child {pid}");
    job.assign(&child).unwrap();

    for _i in 0..100 {
        let my_pids = job.pids().unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!("pid {:?} my_pids {my_pids:?}", child.id());
    }

    println!("dropping job");
    drop(job);

    println!("testing {:?}", child.id());
    tokio::time::sleep(Duration::from_secs(1)).await;
    println!("testing {:?}", child.id());
    let result = child.wait().await;
    println!("tested {result:?}");
}
