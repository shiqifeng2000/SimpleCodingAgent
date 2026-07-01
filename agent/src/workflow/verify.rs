use crate::{
    llm::manager::WorkLLMManager, tools::manager::WorkToolManager, utils::UserCodingInfo,
    work::MessageOwner,
};
use async_trait::async_trait;
use std::{
    any::Any,
    sync::{Arc, Weak},
};
use tokio::sync::RwLock;
pub const ANALYSIS_PROMOT: &str = r#"You are in the VERIFICATION stage.

Objective:
Ensure the implementation is correct and complies with project standards.

Verification checklist:

1. Build verification
2. Test verification
3. Lint/type-check verification
4. Ensure no project conventions were violated

Rules:

- Detect the correct commands from project files.
- Never assume default commands.
- If verification fails, fix the issue before continuing.

Output format:

Verification Results

Build: PASS/FAIL
Tests: PASS/FAIL
Lint: PASS/FAIL

If failures exist:
Describe the fix and apply it.
"#;
