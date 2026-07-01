//! Jiabro is an Agent for generic coding use.
//!
//! It is designed to for complicate project, capable of storing long-term memory, mean-while save as much token as possible.
//!
//! It is built uppon modular archietect, which means it could support cross-platform, multiple terminal such as CLI, web, IDE Plugin, etc.
//!
//! Additionally, it support simple/comprehensive mode, with simple mode, user could expect agent to work for their workspace directly, but
//! got limit memory functions, while for comprehensive mode, all agent operations are managed by libgit and histories are saved as sqlitedb records.
//!
//! ---
//! This is a list of supported features:
//!
//! | Functions                       | Status                          |
//! | ------------------------------- | ------------------------------- |
//! | Predefined-Tools                | ✅                              |
//! | Predefined-Prompts              | ✅                              |
//! | OpenAI-compatible               | ✅                              |
//! | Mcp-Support(all-ops)            | ✅                              |
//! | Custom-Prompts-support          | ✅                              |
//! | Custom-Tools-support            | ✅                              |
//! | Cli-Support                     | ✅                              |
//! | Ws/Http-Support                 | ✅                              |
//! | Long-term-memory                | ✅                              |
//! | Git-Based-Version-Managing(DAG) | ✅                              |
//! | Child-Process-livecycle-managing| ✅                              |
//! | Visual-Supporting               | ❌(yet to come)                 |
//! | Document-Supporting             | ❌(yet to come)                 |
//! | VirtualContainer                | ❌(yet to come)                 |
//! | Cloud-Based                     | ❌                              |
//! | MacOS Supoort                   | ✅                              |
//! | Windows Supoort                 | ✅                              |
//! | Linux Supoort                   | ✅                              |
//!
pub mod http;
pub mod llm;
pub mod messager;
pub mod midware;
pub mod prompt;
pub mod routes;
pub mod tools;
pub mod utils;
pub mod work;
pub mod workflow;
pub mod ws;

// #[cfg(target_os = "windows")]
// pub mod cross_env {
//     use windows::Win32::System::JobObjects::{
//         CreateJobObjectW, JobObjectExtendedLimitInformation, SetInformationJobObject,
//     };
//     pub fn setup_system() {
//         let job = unsafe { CreateJobObjectW(None, None) }.unwrap();

//         // Configure "kill on close"
//         let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
//         info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
//         unsafe {
//             SetInformationJobObject(
//                 job,
//                 JobObjectExtendedLimitInformation,
//                 &info as *const _ as *const _,
//                 std::mem::size_of_val(&info) as u32,
//             );
//         }
//     }
// }

// #[cfg(not(target_os = "windows"))]
// pub mod cross_env {
//     pub fn setup_system() {}
// }
