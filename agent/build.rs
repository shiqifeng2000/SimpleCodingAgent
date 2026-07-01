// build.rs

use vergen::EmitBuilder;

fn main() {
    EmitBuilder::builder()
        .git_sha(true)
        .build_date()
        .emit()
        .unwrap();

    #[cfg(target_os = "windows")]
    {
        let mut res = winres::WindowsResource::new();

        let pkg_version = std::env::var("CARGO_PKG_VERSION").unwrap_or("".to_owned());
        let git_sha = get_git_sha().unwrap_or("unknown".to_owned());
        let build_date = get_build_date();
        // let git_sha = std::env::var("VERGEN_GIT_SHA").unwrap_or("".to_owned());
        // let build_date = std::env::var("VERGEN_BUILD_DATE").unwrap_or("".to_owned());
        let version = format!("{pkg_version}.{git_sha}.build-{build_date}");

        res.set("FileVersion", &pkg_version);
        res.set("ProductVersion", &version);

        res.set("ProductName", "JiaBroAgent");
        res.set("CompanyName", "BOE");
        res.set("FileDescription", "Ultra-Powerful Coding Agent");

        let _ = res.compile();
    }
}

/// Fetches Git SHA directly (first 8 characters)
#[cfg(target_os = "windows")]
fn get_git_sha() -> Option<String> {
    use std::process::Command;
    Command::new("git")
        .args(["rev-parse", "--short=8", "HEAD"])
        .output()
        .ok()
        .and_then(|output| {
            if output.status.success() {
                String::from_utf8(output.stdout)
                    .ok()
                    .map(|s| s.trim().to_string())
            } else {
                None
            }
        })
}

/// Gets current date in YYYY-MM-DD format
#[cfg(target_os = "windows")]
fn get_build_date() -> String {
    use chrono::Local;
    let date = Local::now().naive_local();
    date.format("%Y-%m-%d").to_string()
}
