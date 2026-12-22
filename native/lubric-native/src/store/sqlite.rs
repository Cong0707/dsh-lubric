//! SQLite 后端：直接读写官方 v3 schema 的数据库。
//!
//! 表结构、触发器、视图与官方完全一致，因此数据库文件双向兼容。
//! 读路径一次完成「查行 → 并行解压 → 拼完整事件 JSON」；写路径按官方规则编码后入库。

use napi::bindgen_prelude::{AsyncTask, Buffer};
use napi::{Env, Result, Task};
use napi_derive::napi;
use rusqlite::{Connection, OpenFlags};
use zefiro::Decoder;

/// 打开一个只读连接并调好读取参数。
///
/// 64 MiB 页缓存 + 2 GiB 内存映射实测把全量读取从 4020 ms 压到 2869 ms（约 -29%）：
/// 两者都在减少重复的页读取，而这是逐行绑定之外最大的一块开销。
pub(crate) fn open_readonly(db_path: &str) -> Result<Connection> {
  let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  conn.execute_batch("PRAGMA cache_size = -65536; PRAGMA mmap_size = 2000000000;")
    .map_err(|e| napi::Error::from_reason(format!("pragma: {e}")))?;
  Ok(conn)
}
/// 试验：原生侧读 SQLite → 并行解压 → 直接拼出完整事件 JSON。
///
/// `data` 列只是 payload，`seq`/`type`/`time` 是独立列；官方在 JS 里逐条组装。
/// 这里在原生侧一次拼成完整事件，JS 只需 JSON.parse。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @returns 每行结束偏移（u32）后接完整事件 JSON 文本
pub fn read_events(db_path: &str, session_id: &str) -> Result<crate::store::Events> {
  use rayon::prelude::*;
  let conn = open_readonly(db_path)?;
  let mut seg = conn.prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
    .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
  let segments: Vec<(i64, i64)> = seg
    .query_map([session_id], |row| Ok((row.get(0)?, row.get(1)?)))
    .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
    .collect::<std::result::Result<Vec<_>, _>>()
    .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
  let mut stmt = conn.prepare("select seq, type, time, codec, surface_op, source_seqs, ignorable, data from events where segment_id = ?1 and seq < ?2 order by seq")
    .map_err(|e| napi::Error::from_reason(format!("ev stmt: {e}")))?;
  struct RowMeta {
    start: usize,
    end: usize,
    seq: i64,
    time: i64,
    kind: u8,
    surface: Option<String>,
    sources: Option<String>,
    ignorable: Option<i64>,
    type_start: usize,
    type_end: usize,
  }
  let mut raw: Vec<u8> = Vec::new();
  let mut types: Vec<u8> = Vec::new();
  let mut meta: Vec<RowMeta> = Vec::new();
  for (segment_id, end_seq) in segments {
    let mut iter = stmt.query([segment_id, end_seq])
      .map_err(|e| napi::Error::from_reason(format!("ev query: {e}")))?;
    while let Some(row) = iter.next().map_err(|e| napi::Error::from_reason(format!("ev next: {e}")))? {
      let seq: i64 = row.get(0).map_err(|e| napi::Error::from_reason(format!("seq: {e}")))?;
      let ty: String = row.get(1).map_err(|e| napi::Error::from_reason(format!("type: {e}")))?;
      let time: i64 = row.get(2).map_err(|e| napi::Error::from_reason(format!("time: {e}")))?;
      let codec: i64 = row.get(3).map_err(|e| napi::Error::from_reason(format!("codec: {e}")))?;
      // 254 = 冷归档（payload 在别处）、255 = schema 升级读不懂的占位行。
      // 两者都要求上层先 warm 或直接放弃，绝不能被当成压缩数据去解压。
      if codec == 254 || codec == 255 {
        return Err(napi::Error::from_reason(format!(
          "session \"{session_id}\" event seq {seq} is {}; warm or skip it before reading",
          if codec == 254 { "cold-archived" } else { "unreadable" }
        )));
      }
      let surface: Option<String> = row.get(4).map_err(|e| napi::Error::from_reason(format!("surface: {e}")))?;
      let sources: Option<String> = row.get(5).map_err(|e| napi::Error::from_reason(format!("sources: {e}")))?;
      let ignorable: Option<i64> = row.get(6).map_err(|e| napi::Error::from_reason(format!("ignorable: {e}")))?;
      let start = raw.len();
      match row.get_ref(7).map_err(|e| napi::Error::from_reason(format!("data: {e}")))? {
        rusqlite::types::ValueRef::Blob(b) => raw.extend_from_slice(b),
        rusqlite::types::ValueRef::Text(t) => raw.extend_from_slice(t),
        other => return Err(napi::Error::from_reason(format!("unexpected data type {}", other.data_type()))),
      }
      let type_start = types.len();
      types.extend_from_slice(ty.as_bytes());
      meta.push(RowMeta {
        start,
        end: raw.len(),
        seq,
        time,
        kind: if codec == 0 { 0 } else { 1 },
        surface,
        sources,
        ignorable,
        type_start,
        type_end: types.len(),
      });
    }
  }
  // 压缩行并行解压。
  let zranges: Vec<(usize, usize)> = meta.iter()
    .filter(|m| m.kind == 1)
    .map(|m| (m.start, m.end))
    .collect();
  // 每个工作线程复用一个 Decoder：Decoder 内部有工作区分配，逐帧新建会把并行收益吃掉。
  thread_local! {
    static TLS: std::cell::RefCell<Decoder> = std::cell::RefCell::new(Decoder::new());
  }
  let inflated: Vec<std::result::Result<Vec<u8>, String>> = zranges
    .par_iter()
    .map(|(start, end)| {
      TLS.with(|cell| {
        let mut decoder = cell.borrow_mut();
        decoder.set_threads(1);
        let mut out: Vec<u8> = Vec::new();
        match decoder.decompress_into_vec(&raw[*start..*end], &mut out) {
          Ok(_written) => Ok(out),
          Err(e) => Err(format!("{e:?}")),
        }
      })
    })
    .collect();
  let mut plain: Vec<u8> = Vec::with_capacity(raw.len() * 2);
  let mut ends: Vec<u32> = Vec::with_capacity(meta.len());
  let mut zi = 0usize;
  for m in &meta {
    plain.extend_from_slice(b"{\"seq\":");
    plain.extend_from_slice(m.seq.to_string().as_bytes());
    plain.extend_from_slice(b",\"type\":\"");
    plain.extend_from_slice(&types[m.type_start..m.type_end]);
    plain.extend_from_slice(b"\",\"time\":");
    plain.extend_from_slice(m.time.to_string().as_bytes());
    if let Some(surface) = &m.surface {
      plain.extend_from_slice(b",\"surfaceOp\":");
      if surface.trim_start().starts_with('{') {
        plain.extend_from_slice(surface.as_bytes());
      } else {
        plain.extend_from_slice(b"\"");
        plain.extend_from_slice(surface.as_bytes());
        plain.extend_from_slice(b"\"");
      }
    }
    if let Some(sources) = &m.sources {
      plain.extend_from_slice(b",\"sourceEventSeqs\":");
      plain.extend_from_slice(sources.as_bytes());
    }
    if m.ignorable == Some(1) {
      plain.extend_from_slice(b",\"ignorable\":true");
    }
    plain.extend_from_slice(b",\"data\":");
    if m.kind == 0 {
      plain.extend_from_slice(&raw[m.start..m.end]);
    } else {
      let piece = inflated[zi].as_ref().map_err(|e| napi::Error::from_reason(format!("块 {zi}: {e}")))?;
      plain.extend_from_slice(piece);
      zi += 1;
    }
    plain.extend_from_slice(b"}");
    ends.push(plain.len() as u32);
  }
  let mut ends_buf: Vec<u8> = Vec::with_capacity(ends.len() * 4);
  for end in &ends { ends_buf.extend_from_slice(&end.to_le_bytes()); }
  Ok(crate::store::Events { ends: Buffer::from(ends_buf), text: Buffer::from(plain) })
}

/// 试验：把事件追加写入 SQLite。编码规则与官方一致：
/// `data` 列存 payload 文本；超过 1024 字节且压缩后更小才用 zstd（codec=1）。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @param lines 每行一个完整事件 JSON
/// @returns 写入条数
pub fn append_events(db_path: &str, session_id: &str, lines: &[u8]) -> Result<u32> {
  let conn = rusqlite::Connection::open(db_path)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
    .map_err(|e| napi::Error::from_reason(format!("pragma: {e}")))?;
  let head: i64 = conn
    .query_row("select head_segment_id from sessions where session_id = ?1", [session_id], |row| row.get(0))
    .map_err(|e| napi::Error::from_reason(format!("head segment: {e}")))?;
  let mut insert = conn
    .prepare("insert into events (segment_id, seq, type, time, surface_op, source_seqs, ignorable, codec, data) values (?1,?2,?3,?4,?5,?6,?7,?8,?9)")
    .map_err(|e| napi::Error::from_reason(format!("insert stmt: {e}")))?;
  let tx = conn.unchecked_transaction()
    .map_err(|e| napi::Error::from_reason(format!("tx: {e}")))?;
  let mut written = 0u32;
  for line in lines.split(|b| *b == b'\n') {
    let line = line.trim_ascii();
    if line.is_empty() { continue; }
    let value: serde_json::Value = serde_json::from_slice(line)
      .map_err(|e| napi::Error::from_reason(format!("事件 JSON 解析失败: {e}")))?;
    let object = value.as_object().ok_or_else(|| napi::Error::from_reason("事件不是对象".to_string()))?;
    let seq = object.get("seq").and_then(|v| v.as_i64()).ok_or_else(|| napi::Error::from_reason("缺少 seq".to_string()))?;
    let ty = object.get("type").and_then(|v| v.as_str()).ok_or_else(|| napi::Error::from_reason("缺少 type".to_string()))?;
    let time = object.get("time").and_then(|v| v.as_i64()).ok_or_else(|| napi::Error::from_reason("缺少 time".to_string()))?;
    let data = object.get("data").ok_or_else(|| napi::Error::from_reason("缺少 data".to_string()))?;
    let payload = serde_json::to_string(data)
      .map_err(|e| napi::Error::from_reason(format!("payload 序列化失败: {e}")))?;
    let surface: Option<String> = match object.get("surfaceOp") {
      Some(serde_json::Value::String(s)) => Some(s.clone()),
      Some(v) => Some(serde_json::to_string(v).map_err(|e| napi::Error::from_reason(format!("surfaceOp: {e}")))?),
      None => None,
    };
    let sources: Option<String> = match object.get("sourceEventSeqs") {
      Some(v) => Some(serde_json::to_string(v).map_err(|e| napi::Error::from_reason(format!("sourceEventSeqs: {e}")))?),
      None => None,
    };
    let ignorable: Option<i64> = if object.get("ignorable").and_then(|v| v.as_bool()) == Some(true) { Some(1) } else { None };
    let bytes = payload.as_bytes();
    // 与官方一致：超过 1024 字节且压缩后更小才用 zstd（level 3）。
    // codec=0 必须存 TEXT、codec=1 必须存 BLOB，schema 的 CHECK 会拒绝不匹配的值。
    let (codec, stored): (i64, rusqlite::types::Value) = if bytes.len() >= 1024 {
      match zstd::bulk::compress(bytes, 3) {
        Ok(compressed) if compressed.len() < bytes.len() => (1, rusqlite::types::Value::Blob(compressed)),
        _ => (0, rusqlite::types::Value::Text(payload.clone())),
      }
    } else {
      (0, rusqlite::types::Value::Text(payload.clone()))
    };
    insert
      .execute(rusqlite::params![head, seq, ty, time, surface, sources, ignorable, codec, stored])
      .map_err(|e| napi::Error::from_reason(format!("insert seq {seq} 失败: {e}")))?;
    written += 1;
  }
  drop(insert);
  tx.commit().map_err(|e| napi::Error::from_reason(format!("commit: {e}")))?;
  Ok(written)
}

/// 把一个会话整体导入 SQLite：建 Segment、写会话行、批量插入事件。
///
/// 供 JSONL → SQLite 迁移使用。整个过程在一个事务里，失败不会留下半个会话。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @param header_json 会话 header 的 JSON 文本
/// @param lines 事件 JSON 行（以 \n 分隔，不含 header 行）
/// @returns 写入的事件条数
#[napi]
pub fn sqlite_import_session(db_path: String, session_id: String, header_json: Buffer, lines: Buffer) -> Result<u32> {
  let conn = rusqlite::Connection::open(&db_path)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
    .map_err(|e| napi::Error::from_reason(format!("pragma: {e}")))?;
  let header_text = std::str::from_utf8(header_json.as_ref())
    .map_err(|e| napi::Error::from_reason(format!("header 不是 UTF-8: {e}")))?;
  // 建会话需要的字段：继承切点、创建时间等都在 header 里。
  let header_value: serde_json::Value = serde_json::from_str(header_text)
    .map_err(|e| napi::Error::from_reason(format!("header 解析失败: {e}")))?;
  let inherited: i64 = header_value.get("inheritedEventCount").and_then(|v| v.as_i64()).unwrap_or(0);
  let tx = conn.unchecked_transaction()
    .map_err(|e| napi::Error::from_reason(format!("tx: {e}")))?;
  let next_segment: i64 = tx
    .query_row("select coalesce(max(segment_id), 0) + 1 from segments", [], |row| row.get(0))
    .map_err(|e| napi::Error::from_reason(format!("next segment: {e}")))?;
  let segment_uuid = format!("import-{}-{}", session_id, next_segment);
  tx.execute("insert into segments (segment_id, segment_uuid, parent_id, base_seq) values (?1, ?2, null, 0)",
    rusqlite::params![next_segment, segment_uuid])
    .map_err(|e| napi::Error::from_reason(format!("insert segment: {e}")))?;
  tx.execute("insert into sessions (session_id, header, head_segment_id, inherited_count) values (?1, ?2, ?3, ?4)",
    rusqlite::params![session_id, header_text, next_segment, inherited])
    .map_err(|e| napi::Error::from_reason(format!("insert session: {e}")))?;
  let mut insert = tx
    .prepare("insert into events (segment_id, seq, type, time, surface_op, source_seqs, ignorable, codec, data) values (?1,?2,?3,?4,?5,?6,?7,?8,?9)")
    .map_err(|e| napi::Error::from_reason(format!("insert stmt: {e}")))?;
  let mut written = 0u32;
  for line in lines.split(|b| *b == b'\n') {
    let line = line.trim_ascii();
    if line.is_empty() { continue; }
    let value: serde_json::Value = serde_json::from_slice(line)
      .map_err(|e| napi::Error::from_reason(format!("事件 JSON 解析失败: {e}")))?;
    let object = value.as_object().ok_or_else(|| napi::Error::from_reason("事件不是对象".to_string()))?;
    let seq = object.get("seq").and_then(|v| v.as_i64()).ok_or_else(|| napi::Error::from_reason("缺少 seq".to_string()))?;
    let ty = object.get("type").and_then(|v| v.as_str()).ok_or_else(|| napi::Error::from_reason("缺少 type".to_string()))?;
    let time = object.get("time").and_then(|v| v.as_i64()).ok_or_else(|| napi::Error::from_reason("缺少 time".to_string()))?;
    let data = object.get("data").ok_or_else(|| napi::Error::from_reason("缺少 data".to_string()))?;
    let payload = serde_json::to_string(data)
      .map_err(|e| napi::Error::from_reason(format!("payload 序列化失败: {e}")))?;
    let surface: Option<String> = match object.get("surfaceOp") {
      Some(serde_json::Value::String(s)) => Some(s.clone()),
      Some(v) => Some(serde_json::to_string(v).map_err(|e| napi::Error::from_reason(format!("surfaceOp: {e}")))?),
      None => None,
    };
    let sources: Option<String> = match object.get("sourceEventSeqs") {
      Some(v) => Some(serde_json::to_string(v).map_err(|e| napi::Error::from_reason(format!("sourceEventSeqs: {e}")))?),
      None => None,
    };
    let ignorable: Option<i64> = if object.get("ignorable").and_then(|v| v.as_bool()) == Some(true) { Some(1) } else { None };
    let bytes = payload.as_bytes();
    let (codec, stored): (i64, rusqlite::types::Value) = if bytes.len() >= 1024 {
      match zstd::bulk::compress(bytes, 3) {
        Ok(compressed) if compressed.len() < bytes.len() => (1, rusqlite::types::Value::Blob(compressed)),
        _ => (0, rusqlite::types::Value::Text(payload.clone())),
      }
    } else {
      (0, rusqlite::types::Value::Text(payload.clone()))
    };
    insert
      .execute(rusqlite::params![next_segment, seq, ty, time, surface, sources, ignorable, codec, stored])
      .map_err(|e| napi::Error::from_reason(format!("insert seq {seq} 失败: {e}")))?;
    written += 1;
  }
  drop(insert);
  tx.commit().map_err(|e| napi::Error::from_reason(format!("commit: {e}")))?;
  Ok(written)
}

/// 列出一个 SQLite 存储里的全部会话，每行一个 {id, header} JSON。
/// @param db_path 数据库路径
/// @returns 每行一个会话 JSON
pub fn list_sessions(db_path: &str) -> Result<Vec<u8>> {
  let conn = open_readonly(db_path)?;
  let mut stmt = conn.prepare("select session_id, header, event_count, inherited_count from session_heads order by session_id")
    .map_err(|e| napi::Error::from_reason(format!("list stmt: {e}")))?;
  let mut out: Vec<u8> = Vec::new();
  let rows = stmt.query_map([], |row| {
    let id: String = row.get(0)?;
    let header: String = row.get(1)?;
    let count: i64 = row.get(2)?;
    let inherited: i64 = row.get(3)?;
    Ok((id, header, count, inherited))
  }).map_err(|e| napi::Error::from_reason(format!("list query: {e}")))?;
  for row in rows {
    let (id, header, count, inherited) = row.map_err(|e| napi::Error::from_reason(format!("list read: {e}")))?;
    let record = serde_json::json!({ "id": id, "header": header, "eventCount": count, "inheritedEventCount": inherited });
    out.extend_from_slice(record.to_string().as_bytes());
    out.push(b'\n');
  }
  Ok(out)
}

/// 读一个 SQLite 会话的 header。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @returns header JSON；会话不存在时返回 null
pub fn stat_session(db_path: &str, session_id: &str) -> Result<Option<String>> {
  let conn = open_readonly(db_path)?;
  let mut stmt = conn.prepare("select header, event_count, inherited_count from session_heads where session_id = ?1")
    .map_err(|e| napi::Error::from_reason(format!("stat stmt: {e}")))?;
  let mut rows = stmt.query([session_id])
    .map_err(|e| napi::Error::from_reason(format!("stat query: {e}")))?;
  match rows.next().map_err(|e| napi::Error::from_reason(format!("stat next: {e}")))? {
    Some(row) => {
      let header: String = row.get(0).map_err(|e| napi::Error::from_reason(format!("stat header: {e}")))?;
      let count: i64 = row.get(1).map_err(|e| napi::Error::from_reason(format!("stat count: {e}")))?;
      let inherited: i64 = row.get(2).map_err(|e| napi::Error::from_reason(format!("stat inherited: {e}")))?;
      // 事件数与继承切点一并返回：revision 与 fork 切点都要用。
      Ok(Some(format!("{{\"header\":{header},\"eventCount\":{count},\"inheritedEventCount\":{inherited}}}")))
    }
    None => Ok(None),
  }
}

/// 在 SQLite 里新建一个空会话（Segment + sessions 行）。
///
/// header 存的是**纯 header**（schema 是 .strict()，多一个字段官方就判损坏并 omit）；
/// 继承前缀长度单独放 sessions.inherited_count 列，不能塞进 header JSON。
/// @param db_path 数据库路径
/// @param header_json 会话 header 的 JSON 文本
/// @param inherited_count 继承前缀长度
#[napi]
pub fn sqlite_create_session(db_path: String, header_json: Buffer, inherited_count: Option<u32>) -> Result<()> {
  let conn = rusqlite::Connection::open(&db_path)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
    .map_err(|e| napi::Error::from_reason(format!("pragma: {e}")))?;
  let header_text = std::str::from_utf8(header_json.as_ref())
    .map_err(|e| napi::Error::from_reason(format!("header 不是 UTF-8: {e}")))?;
  let header_value: serde_json::Value = serde_json::from_str(header_text)
    .map_err(|e| napi::Error::from_reason(format!("header 解析失败: {e}")))?;
  let id = header_value.get("id").and_then(|v| v.as_str())
    .ok_or_else(|| napi::Error::from_reason("header 缺少 id".to_string()))?;
  let inherited: i64 = inherited_count.map(|v| v as i64).unwrap_or(0);
  let tx = conn.unchecked_transaction()
    .map_err(|e| napi::Error::from_reason(format!("tx: {e}")))?;
  let next_segment: i64 = tx
    .query_row("select coalesce(max(segment_id), 0) + 1 from segments", [], |row| row.get(0))
    .map_err(|e| napi::Error::from_reason(format!("next segment: {e}")))?;
  let uuid = format!("create-{}-{}", id, next_segment);
  tx.execute("insert into segments (segment_id, segment_uuid, parent_id, base_seq) values (?1, ?2, null, 0)",
    rusqlite::params![next_segment, uuid])
    .map_err(|e| napi::Error::from_reason(format!("insert segment: {e}")))?;
  tx.execute("insert into sessions (session_id, header, head_segment_id, inherited_count) values (?1, ?2, ?3, ?4)",
    rusqlite::params![id, header_text, next_segment, inherited])
    .map_err(|e| napi::Error::from_reason(format!("insert session: {e}")))?;
  tx.commit().map_err(|e| napi::Error::from_reason(format!("commit: {e}")))?;
  Ok(())
}

/// 读一个 SQLite 会话的窗口：按 seq 范围查询，不触碰窗口之外的行。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @param offset 起始事件序号
/// @param length 最多取多少条
/// @returns 窗口内的完整事件
pub fn read_window(db_path: &str, session_id: &str, offset: i64, length: i64) -> Result<crate::store::Events> {
  use rayon::prelude::*;
  let conn = open_readonly(db_path)?;
  let mut seg = conn.prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
    .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
  let segments: Vec<(i64, i64)> = seg
    .query_map([session_id], |row| Ok((row.get(0)?, row.get(1)?)))
    .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
    .collect::<std::result::Result<Vec<_>, _>>()
    .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
  let stop = offset + length.max(0);
  let mut stmt = conn.prepare("select seq, type, time, codec, surface_op, source_seqs, ignorable, data from events where segment_id = ?1 and seq >= ?2 and seq < ?3 order by seq")
    .map_err(|e| napi::Error::from_reason(format!("ev stmt: {e}")))?;
  // 复用全量读取的拼装逻辑：先收集行，再并行解压，再拼事件。
  struct Row { seq: i64, time: i64, kind: u8, surface: Option<String>, sources: Option<String>, ignorable: Option<i64>, ty: String, start: usize, end: usize }
  let mut raw: Vec<u8> = Vec::new();
  let mut rows: Vec<Row> = Vec::new();
  for (segment_id, end_seq) in segments {
    let mut iter = stmt.query([segment_id, offset.max(0), stop.min(end_seq)])
      .map_err(|e| napi::Error::from_reason(format!("win query: {e}")))?;
    while let Some(row) = iter.next().map_err(|e| napi::Error::from_reason(format!("win next: {e}")))? {
      let seq: i64 = row.get(0).map_err(|e| napi::Error::from_reason(format!("seq: {e}")))?;
      let ty: String = row.get(1).map_err(|e| napi::Error::from_reason(format!("type: {e}")))?;
      let time: i64 = row.get(2).map_err(|e| napi::Error::from_reason(format!("time: {e}")))?;
      let codec: i64 = row.get(3).map_err(|e| napi::Error::from_reason(format!("codec: {e}")))?;
      if codec == 254 || codec == 255 {
        return Err(napi::Error::from_reason(format!("session \"{session_id}\" has a non-inline event; warm or skip it before reading")));
      }
      let surface: Option<String> = row.get(4).map_err(|e| napi::Error::from_reason(format!("surface: {e}")))?;
      let sources: Option<String> = row.get(5).map_err(|e| napi::Error::from_reason(format!("sources: {e}")))?;
      let ignorable: Option<i64> = row.get(6).map_err(|e| napi::Error::from_reason(format!("ignorable: {e}")))?;
      let start = raw.len();
      match row.get_ref(7).map_err(|e| napi::Error::from_reason(format!("data: {e}")))? {
        rusqlite::types::ValueRef::Blob(b) => raw.extend_from_slice(b),
        rusqlite::types::ValueRef::Text(t) => raw.extend_from_slice(t),
        other => return Err(napi::Error::from_reason(format!("unexpected data type {}", other.data_type()))),
      }
      rows.push(Row { seq, time, kind: if codec == 0 { 0 } else { 1 }, surface, sources, ignorable, ty, start, end: raw.len() });
    }
  }
  let zranges: Vec<(usize, usize)> = rows.iter().filter(|r| r.kind == 1).map(|r| (r.start, r.end)).collect();
  thread_local! {
    static TLS: std::cell::RefCell<Decoder> = std::cell::RefCell::new(Decoder::new());
  }
  let inflated: Vec<std::result::Result<Vec<u8>, String>> = zranges
    .par_iter()
    .map(|(start, end)| {
      TLS.with(|cell| {
        let mut decoder = cell.borrow_mut();
        decoder.set_threads(1);
        let mut out: Vec<u8> = Vec::new();
        match decoder.decompress_into_vec(&raw[*start..*end], &mut out) {
          Ok(_written) => Ok(out),
          Err(e) => Err(format!("{e:?}")),
        }
      })
    })
    .collect();
  let mut plain: Vec<u8> = Vec::new();
  let mut ends: Vec<u32> = Vec::new();
  let mut zi = 0usize;
  for row in &rows {
    plain.extend_from_slice(b"{\"seq\":");
    plain.extend_from_slice(row.seq.to_string().as_bytes());
    plain.extend_from_slice(b",\"type\":\"");
    plain.extend_from_slice(row.ty.as_bytes());
    plain.extend_from_slice(b"\",\"time\":");
    plain.extend_from_slice(row.time.to_string().as_bytes());
    if let Some(surface) = &row.surface {
      plain.extend_from_slice(b",\"surfaceOp\":");
      if surface.trim_start().starts_with('{') { plain.extend_from_slice(surface.as_bytes()); }
      else { plain.extend_from_slice(b"\""); plain.extend_from_slice(surface.as_bytes()); plain.extend_from_slice(b"\""); }
    }
    if let Some(sources) = &row.sources {
      plain.extend_from_slice(b",\"sourceEventSeqs\":");
      plain.extend_from_slice(sources.as_bytes());
    }
    if row.ignorable == Some(1) { plain.extend_from_slice(b",\"ignorable\":true"); }
    plain.extend_from_slice(b",\"data\":");
    if row.kind == 0 { plain.extend_from_slice(&raw[row.start..row.end]); }
    else {
      let piece = inflated[zi].as_ref().map_err(|e| napi::Error::from_reason(format!("块 {zi}: {e}")))?;
      plain.extend_from_slice(piece);
      zi += 1;
    }
    plain.extend_from_slice(b"}");
    ends.push(plain.len() as u32);
  }
  let mut ends_buf: Vec<u8> = Vec::with_capacity(ends.len() * 4);
  for end in &ends { ends_buf.extend_from_slice(&end.to_le_bytes()); }
  Ok(crate::store::Events { ends: Buffer::from(ends_buf), text: Buffer::from(plain) })
}
/// 窗口读取：只取 [from_seq, to_seq) 的事件（同步，供懒加载按需读取）。
///
/// 返回的偏移表与明文形状与 read_events 一致，但只覆盖窗口。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @param from_seq 起始序号（含）
/// @param to_seq 结束序号（不含）
/// @returns 偏移与窗口明文
#[napi]
pub fn sqlite_read_window(
  db_path: String,
  session_id: String,
  from_seq: i64,
  to_seq: i64,
) -> Result<crate::store::Events> {
  let conn = open_readonly(&db_path)?;
  let mut seg = conn.prepare("select s.segment_id from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
    .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
  let segments: Vec<i64> = seg
    .query_map([&session_id], |row| row.get(0))
    .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
    .collect::<std::result::Result<Vec<_>, _>>()
    .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
  let mut plain: Vec<u8> = Vec::new();
  let mut ends: Vec<u32> = Vec::new();
  let mut expected = from_seq;
  let mut stmt = conn.prepare("select seq, type, time, codec, surface_op, source_seqs, ignorable, data from events where segment_id = ?1 and seq >= ?2 and seq < ?3 order by seq")
    .map_err(|e| napi::Error::from_reason(format!("ev stmt: {e}")))?;
  for segment_id in segments {
    let mut iter = stmt
      .query([segment_id, from_seq, to_seq])
      .map_err(|e| napi::Error::from_reason(format!("ev query: {e}")))?;
    while let Some(row) = iter.next().map_err(|e| napi::Error::from_reason(format!("ev next: {e}")))? {
      let seq: i64 = row.get(0).map_err(|e| napi::Error::from_reason(format!("seq: {e}")))?;
      let ty: String = row.get(1).map_err(|e| napi::Error::from_reason(format!("type: {e}")))?;
      let time: i64 = row.get(2).map_err(|e| napi::Error::from_reason(format!("time: {e}")))?;
      let codec: i64 = row.get(3).map_err(|e| napi::Error::from_reason(format!("codec: {e}")))?;
      let surface_op: Option<String> = row.get(4).map_err(|e| napi::Error::from_reason(format!("surface: {e}")))?;
      let source_seqs: Option<String> = row.get(5).map_err(|e| napi::Error::from_reason(format!("sources: {e}")))?;
      let ignorable: Option<i64> = row.get(6).map_err(|e| napi::Error::from_reason(format!("ignorable: {e}")))?;
      let data: Vec<u8> = match codec {
        0 => row.get::<_, String>(7).map_err(|e| napi::Error::from_reason(format!("data: {e}")))?.into_bytes(),
        1 => row.get(7).map_err(|e| napi::Error::from_reason(format!("data: {e}")))?,
        other => return Err(napi::Error::from_reason(format!("unexpected codec {other}"))),
      };
      plain.extend_from_slice(b"{\"seq\":");
      plain.extend_from_slice(seq.to_string().as_bytes());
      plain.extend_from_slice(b",\"type\":\"");
      plain.extend_from_slice(ty.as_bytes());
      plain.extend_from_slice(b"\",\"time\":");
      plain.extend_from_slice(time.to_string().as_bytes());
      if let Some(surface) = &surface_op {
        plain.extend_from_slice(b",\"surfaceOp\":");
        if surface.trim_start().starts_with('{') { plain.extend_from_slice(surface.as_bytes()); }
        else { plain.extend_from_slice(b"\""); plain.extend_from_slice(surface.as_bytes()); plain.extend_from_slice(b"\""); }
      }
      if let Some(sources) = &source_seqs {
        plain.extend_from_slice(b",\"sourceEventSeqs\":");
        plain.extend_from_slice(sources.as_bytes());
      }
      if ignorable == Some(1) { plain.extend_from_slice(b",\"ignorable\":true"); }
      plain.extend_from_slice(b",\"data\":");
      if codec == 0 {
        plain.extend_from_slice(&data);
      } else {
        let decoded = zstd::bulk::decompress(&data, 1 << 26)
          .map_err(|e| napi::Error::from_reason(format!("payload 解压失败: {e}")))?;
        plain.extend_from_slice(&decoded);
      }
      plain.extend_from_slice(b"}");
      ends.push(plain.len() as u32);
      expected = seq + 1;
    }
  }
  let _ = expected;
  let mut ends_buf: Vec<u8> = Vec::with_capacity(ends.len() * 4);
  for end in &ends { ends_buf.extend_from_slice(&end.to_le_bytes()); }
  Ok(crate::store::Events { ends: Buffer::from(ends_buf), text: Buffer::from(plain) })
}
/// 异步全量读取：读库与解压在 Rust 线程池执行，不阻塞 Node 事件循环。
///
/// 与 read_events 返回相同形状；调用方拿到结果后自行分块解析（并按块让出）。
#[napi]
pub fn read_events_async(
  backend: String,
  target: String,
  id: String,
) -> AsyncTask<ReadEventsTask> {
  AsyncTask::new(ReadEventsTask { backend, target, id })
}

/// read_events_async 的异步任务体。
pub struct ReadEventsTask {
  backend: String,
  target: String,
  id: String,
}

impl Task for ReadEventsTask {
  type Output = crate::store::Events;
  type JsValue = crate::store::Events;

  fn compute(&mut self) -> Result<Self::Output> {
    crate::store::read_events(self.backend.clone(), self.target.clone(), self.id.clone())
  }

  fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
    Ok(output)
  }
}
