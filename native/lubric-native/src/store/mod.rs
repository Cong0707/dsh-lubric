//! 存储层：统一 JSONL 与 SQLite 两种后端的读写入口。
//!
//! 两个后端共享同一套事件模型：读出一律是「每行一个完整事件 JSON」，
//! 写入一律接受同样的 JSON 行。上层的 Node 代码因此只做 JSON.parse / JSON.stringify。

pub mod jsonl;
pub mod sqlite;

use std::path::Path;

/// 宿主实际使用的持久化后端。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    /// 每会话一个 `session.v4.jsonl.zstd` 帧文件。
    Jsonl,
    /// 所有会话共用一个 SQLite 数据库。
    Sqlite,
}

/// 判定一个存储根目录下的后端类型。
///
/// 依据是文件是否存在：SQLite 后端会在 `<root>/.segments/sessions.sqlite` 落库。
/// 两者同时存在时以 SQLite 为准——迁移期间它已经是权威数据源。
/// @param root 会话根目录
/// @returns 后端类型
pub fn detect_backend(root: &str) -> Backend {
    if Path::new(root).join(".segments").join("sessions.sqlite").exists() {
        Backend::Sqlite
    } else {
        Backend::Jsonl
    }
}