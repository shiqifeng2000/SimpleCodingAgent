use crate::work::MemoryItem;
use anyhow::Result;
use common::utils::{MEMSTORE, ROAMING};
use std::{io::Read, path::PathBuf, str::FromStr};
use uuid::Uuid;

pub mod balance;
pub mod simple;
pub mod strict;

/// 和get_history类似但属于在没有实例化的前提下寻找长期记忆
pub fn get_memory(
    workspace_path_str: &str,
    sid: Option<Uuid>,
    tid: Option<Uuid>,
) -> Result<Vec<MemoryItem>> {
    let workspace_hash = common::utils::str_md5(workspace_path_str)?;
    let roaming_path = PathBuf::from_str(&*ROAMING)?;
    let memstore_path = roaming_path.join(&*MEMSTORE);
    let memory_path = memstore_path.join(&workspace_hash);
    let mut fs = std::fs::File::open(&memory_path)?;
    let mut data = vec![];
    let _ = fs.read_to_end(&mut data);
    drop(fs);
    Ok(data
        .split(|v| *v == 0x0A)
        .map(|v| String::from_utf8_lossy(v))
        .map(|v| serde_json::from_str::<MemoryItem>(&v))
        .filter(|v| v.is_ok())
        .map(|v| v.unwrap())
        .filter(|v| {
            sid.map(|s| s == v.sid).unwrap_or(true) && tid.map(|t| t == v.tid).unwrap_or(true)
        })
        .map(|v| v.clone())
        .collect::<Vec<MemoryItem>>())
}
