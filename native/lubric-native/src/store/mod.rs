//! 存储层：统一 JSONL 与 SQLite 两种后端的读写入口。
//!
//! 两个后端共享同一套事件模型：读出一律是「每行一个完整事件 JSON」，
//! 写入一律接受同样的 JSON 行。上层 Node 代码只做 JSON.parse / JSON.stringify。

pub mod jsonl;
pub mod sqlite;

use napi::bindgen_prelude::Buffer;
use napi::Result;
use napi_derive::napi;
use std::path::Path;

/// 读出的结果：偏移表与明文分开，调用方据此逐行解析。
#[napi(object)]
pub struct Events {
  /// 每行结束偏移（u32 小端序列）。
  pub ends: Buffer,
  /// 拼接后的 UTF-8 明文。
  pub text: Buffer,
}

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
/// @returns 后端类型名称
#[napi]
pub fn detect_backend(root: String) -> String {
  if Path::new(&root).join(".segments").join("sessions.sqlite").exists() {
    "sqlite".to_string()
  } else {
    "jsonl".to_string()
  }
}

/// 统一读取入口：按后端类型读出会话内容，返回偏移表与明文。
///
/// SQLite 的 `target` 是数据库路径，`id` 是会话 id；JSONL 的 `target` 是会话文件，`id` 忽略。
/// @param backend `sqlite` 或 `jsonl`
/// @param target 数据库路径或会话文件路径
/// @param id 会话 id（仅 SQLite）
/// @returns 偏移表与明文
#[napi]
pub fn read_events(backend: String, target: String, id: String) -> Result<Events> {
  match backend.as_str() {
    "sqlite" => sqlite::read_events(&target, &id),
    _ => jsonl::read_events(&target),
  }
}
/// 统一写入入口：按后端类型追加一批事件。
///
/// 两种后端的编码细节不同（JSONL 写成独立帧，SQLite 写成事件行），
/// 但对调用方都是「传入连续的完整事件 JSON」，返回写入条数。
/// @param backend `sqlite` 或 `jsonl`
/// @param target 数据库路径或会话文件路径
/// @param id 会话 id（仅 SQLite）
/// @param lines 每行一个完整事件 JSON
/// @returns 写入条数
#[napi]
pub fn append_events(backend: String, target: String, id: String, lines: Buffer) -> Result<u32> {
  match backend.as_str() {
    "sqlite" => sqlite::append_events(&target, &id, lines.as_ref()),
    _ => jsonl::append_events(&target, lines.as_ref()),
  }
}
/// 统一列表入口：按后端类型列出全部会话。
///
/// SQLite 的 `root` 是存储根目录（引擎自行定位数据库），JSONL 的 `root` 同为存储根目录。
/// 返回每行一个 `{id, header, path}` JSON。
/// @param backend `sqlite` 或 `jsonl`
/// @param root 存储根目录
/// @returns 每行一个会话 JSON
#[napi]
pub fn list_sessions(backend: String, root: String) -> Result<Buffer> {
  let bytes = match backend.as_str() {
    "sqlite" => {
      let db = Path::new(&root).join(".segments").join("sessions.sqlite");
      if !db.exists() { return Ok(Buffer::from(Vec::new())); }
      sqlite::list_sessions(db.to_str().unwrap_or_default())?
    }
    _ => jsonl::scan_directory_bytes(&root)?,
  };
  Ok(Buffer::from(bytes))
}

/// 统一统计入口：读一个会话的 header。
/// @param backend `sqlite` 或 `jsonl`
/// @param target 数据库路径或会话日志路径
/// @param id 会话 id（仅 SQLite 使用）
/// @returns header JSON；会话不存在时返回 null
#[napi]
pub fn stat_session(backend: String, target: String, id: String) -> Result<Option<String>> {
  match backend.as_str() {
    "sqlite" => sqlite::stat_session(&target, &id),
    _ => jsonl::stat_session(&target),
  }
}
/// 统一窗口读取入口：只读请求的那一段，不触碰窗口之外的数据。
/// @param backend `sqlite` 或 `jsonl`
/// @param target 数据库路径或会话日志路径
/// @param id 会话 id（仅 SQLite 使用）
/// @param offset 起始事件序号
/// @param length 最多取多少条；负数表示到末尾
/// @returns 窗口内的完整事件
#[napi]
pub fn read_window(backend: String, target: String, id: String, offset: i64, length: i64) -> Result<Events> {
  match backend.as_str() {
    "sqlite" => sqlite::read_window(&target, &id, offset, length),
    _ => jsonl::read_window(&target, offset, length),
  }
}