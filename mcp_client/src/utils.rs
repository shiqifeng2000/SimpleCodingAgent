use std::{fs, io};

use lazy_static::lazy_static;
use regex::Regex;

lazy_static! {
    pub static ref MCP_PREFIX: Regex = Regex::new(r"^mcp_(.+?)_(.+)$").unwrap();
}

pub fn file_md5(path: &str) -> Result<String, io::Error> {
    let mut file = fs::File::open(path)?;
    let mut ctx = md5::Context::new();
    io::copy(&mut file, &mut ctx)?;
    let hash = ctx.finalize();
    Ok(format!("{:x}", hash))
}

#[test]
fn test_mcp_prefix() {
    let a = MCP_PREFIX.captures("mcp_boe-mcp-server_list_directory");
    println!("a {a:?}");
}
