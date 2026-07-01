use agent::utils::{
    self, ICON_ASSITANT, ICON_CHECK, ICON_ERROR, ICON_TOOLCALL, ICON_TOOLCALL_RESULT, THEME,
    THEME_BG, cleaner,
};
use agent::utils::{ICON_USER, THEME_ERR};
use agent::work::{MetaConfig, WorkArgs, WorkEvent, WorkManager};
use anyhow::{Result, anyhow};
use clap::Parser;
use common::elogger;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
    // unsafe {
    //     std::env::set_var("RUST_LOG", "debug");
    // };
    cleaner();
    let WorkArgs {
        id,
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
    log4rs::init_file(&*common::utils::LOG_PATH, Default::default()).unwrap();
    // cross_env::setup_system();
    utils::print_banner(false);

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

    let mode = mode.unwrap_or(0);
    let (mut manager, _sid_strong) = WorkManager::new(
        &id.as_ref().map(|v| Uuid::parse_str(v).ok()).unwrap_or(None),
        workspace_path
            .to_str()
            .ok_or(anyhow!("workspace path err"))?,
        &lang,
        mode,
        &client_config,
        client_meta
            .map(|v| serde_json::from_str::<MetaConfig>(&v).ok())
            .unwrap_or(None),
        &mcp_config,
    )
    .await?;

    let mut evt_rcv = manager.evt_sender.subscribe();
    log::info!("Start work event listening thread ");
    let _handle = tokio::task::spawn(async move {
        // let mut previous_cmplid = None;
        // let mut previous_toolcall_id = None;
        let mut previous_evt = None;
        while let Ok(evt) = evt_rcv.recv().await {
            // log::debug!("==received {evt:?} ==");
            let is_not_streaming = previous_evt
                .as_ref()
                .map(|v| !evt.is_streaming(&v))
                .unwrap_or(true);
            match &evt {
                WorkEvent::Stop(_tid) => {
                    // break;
                    println!("\n");
                }
                WorkEvent::Content {
                    tid: _, content, ..
                } => {
                    if is_not_streaming {
                        println!("\n\n{ICON_ASSITANT} Assistant:");
                    }
                    // log::debug!("@content{content}@");
                    utils::print_color(&content, THEME);
                    // log::debug!("@content [done]@");
                }
                WorkEvent::Toolcall {
                    toolcall_name,
                    toolcall_arg,
                    ..
                } => {
                    if is_not_streaming {
                        println!("\n\n{ICON_TOOLCALL}  Toolcall: {toolcall_name}");
                        // {previous_toolcall_id:?} {toolcall_id} {previous_cmplid:?} {id}
                    }
                    utils::print_color(&toolcall_arg, THEME_BG);
                }
                WorkEvent::ToolcallConfirm {
                    tid: _,
                    id,
                    toolcall_id,
                    toolcall_name,
                    toolcall_arg,
                    toolcall_response,
                } => {
                    let mut should_repeat = false;
                    if let Some(WorkEvent::Toolcall {
                        id: id1,
                        toolcall_id: toolcall_id1,
                        ..
                    }) = &previous_evt
                    {
                        should_repeat = id != id1 || toolcall_id != toolcall_id1;
                    }
                    println!("\n{ICON_CHECK} Auto Approved Toolcall: {toolcall_name}");
                    if should_repeat {
                        utils::print_color(&toolcall_arg, THEME_BG);
                    }
                    let _ = toolcall_response.send(None).await;
                    // println!("{ICON_CHECK} Auto Approved");
                }
                WorkEvent::ToolcallOutput { output, .. } => {
                    if is_not_streaming {
                        println!("\n{ICON_TOOLCALL_RESULT} Toolcall Output: ");
                    }
                    print!("{output}");
                }
                WorkEvent::ToolcallEnd { output, .. } => {
                    if is_not_streaming {
                        println!("\n{ICON_TOOLCALL_RESULT} Toolcall End: ");
                    }
                    print!("{output}");
                }
                WorkEvent::ToolcallProcess { process, .. } => {
                    log::debug!("{process}");
                }
                WorkEvent::ToolcallError { error, .. } => {
                    if is_not_streaming {
                        println!("\n{ICON_ERROR} Toolcall Error: ");
                    }
                    utils::print_color(&error, THEME_BG);
                    // print!("{error}");
                }
                WorkEvent::Usage { usage, .. } => {
                    println!();
                    utils::print_color(&format!("\n{usage:?}"), THEME_BG);
                    println!();
                }
                WorkEvent::Error {
                    tid: _,
                    reason,
                    retrying,
                } => {
                    println!();
                    utils::print_color(reason, THEME_ERR);
                    if retrying.unwrap_or(false) {
                        utils::print_color("\nRetrying", THEME_ERR);
                    }
                    println!();
                }
                WorkEvent::Progress { progress, .. } => {
                    println!();
                    utils::print_color(&format!("\n{progress:?}"), THEME_BG);
                    println!();
                }
                WorkEvent::Stage { stage, .. } => {
                    println!();
                    println!("Entering stage=>{stage}");
                    println!();
                }
                WorkEvent::Uploaded { sid: _, user_files } => {
                    let commit = user_files
                        .commit
                        .as_ref()
                        .map(|v| v.to_string())
                        .unwrap_or("".to_string());
                    println!();
                    utils::print_color(&format!("\nUploaded id={commit}"), THEME_BG);
                    println!();
                }
            }
            previous_evt.replace(evt);
        }
        log::debug!("Quit work event listening thread");
    });

    // let mcp_tools = manager.list_mcp_tools().await;
    // log::debug!(target:"debug", "mcp_tools {mcp_tools:?}");
    loop {
        let id: Arc<Uuid> = Arc::new(Uuid::new_v4());
        chat(id, &mut manager).await;
    }
    // Ok(())
}

async fn chat(id: Arc<Uuid>, manager: &mut WorkManager) {
    println!("\n{ICON_USER} User Input:");
    let task_id = Arc::downgrade(&id);
    let query = utils::must_read_stdin().unwrap();
    let q = query.trim();
    if q.is_empty() {
        return;
    }
    // tokio::spawn(async move {
    //     let mut reader = tokio::io::BufReader::new(tokio::io::stdin()).lines();

    //     loop {
    //         // log::debug!(
    //         //     "looping weak {} strong {}",
    //         //     Arc::weak_count(&id),
    //         //     Arc::strong_count(&id)
    //         // );
    //         match tokio_any_lock!(reader.next_line(), 1000) {
    //             Ok(m) => {
    //                 if let Ok(Some(line)) = m {
    //                     if line.to_lowercase() == "q" {
    //                         drop(id);
    //                         break;
    //                     }
    //                 }
    //             }
    //             Err(_) => {
    //                 if Arc::weak_count(&id) == 0 && Arc::strong_count(&id) <= 1 {
    //                     break;
    //                 }
    //             }
    //         }
    //     }
    //     log::debug!("Quitting followup green thread");
    // });
    let id1 = *id.as_ref();
    // tokio::spawn(async move {
    //     tokio::time::sleep(Duration::from_secs(10)).await;
    //     drop(id);
    // });
    if let Err(e) = elogger!(manager.start_task(&task_id, q).await) {
        let _ = manager.evt_sender.send(WorkEvent::Error {
            tid: id1,
            reason: e.to_string(),
            retrying: None,
        });
    }
    // {
    //     let _ = manager.flushing_memory(Some(id1)).await;
    // }
    // handle.abort();
    // let _ = handle.await;
    // Ok(())
}
