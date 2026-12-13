//! Surface 校验的原生复刻。
//!
//! 对应 `dsh-session-store` 的 `validateSessionLog`：结构校验 + surface 折叠。
//! 语义必须与 JS 版本逐条一致——任何放宽都意味着坏数据可能静默通过。
//!
//! 性能设计：payload 一律先以字节形态读入，不做无差别 JSON 解析。
//! 只有 image/offload 及其引用的消息需要内容，其余事件（assistant/message、
//! tool/call、step/* 等）的 payload 全程不解析。SIMD 解析器用于少量必要的解码。

use crate::store::sqlite::open_readonly;
use napi::bindgen_prelude::AsyncTask;
use napi::{Env, JsBoolean, JsUnknown, Result, Task};
use napi_derive::napi;
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;

/// 可进入模型可见 surface 的事件类型。
const SURFACE_EVENT_TYPES: [&str; 5] = [
    "system/message",
    "developer/message",
    "user/message",
    "assistant/message",
    "tool/result",
];

/// 需要消息投影的事件类型（当前只有 image/offload）。
const MESSAGE_PROJECTION_TYPES: [&str; 1] = ["image/offload"];

/// 校验时暂存的一行事件。payload 保持未解码的字节形态。
struct EventRow {
    ty: String,
    codec: i64,
    surface_op: Option<String>,
    source_seqs: Option<String>,
    ignorable: Option<i64>,
    data: Vec<u8>,
}

/// 一个可投影消息的原始内容。
struct EventMessage {
    message: Value,
}

/// surface 折叠状态。
struct FoldState {
    /// 当前 surface 上的事件序号（有序）。
    nodes: Vec<i64>,
    /// 被替换生成的内容映射（image/offload 用）。
    projected_messages: std::collections::HashMap<i64, Value>,
    /// image/offload 引用的原始消息，按 seq 索引。
    event_messages: std::collections::HashMap<i64, EventMessage>,
    /// 每个事件的类型，按 seq 索引（system head 保护用）。
    event_types: std::collections::HashMap<i64, String>,
}

/// 一个事件的 surface 操作。
enum SurfaceOp {
    /// 追加到 surface 末尾。
    Append,
    /// 用当前事件替换 [start, end] 这一段。
    Replace { start: i64, end: i64 },
}

/// 构造带前缀的错误。
fn err(message: String) -> napi::Error {
    napi::Error::from_reason(message)
}

/// 判断非负安全整数（对应 JS 的 isEventSeq / isIndex）。
fn is_index(value: &Value) -> Option<i64> {
    let n = value.as_i64()?;
    if n < 0 { return None; }
    Some(n)
}

/// 一个事件类型是否可进入 surface。
fn is_surface_eligible(ty: &str) -> bool {
    SURFACE_EVENT_TYPES.contains(&ty)
}

/// SIMD 解析；遇到孤立代理时先修复再解析。
fn parse_lenient(text: &str) -> Result<Value> {
    // simd-json 是 SIMD 加速的解析器，比 serde_json 快数倍。
    // 它要求可变字节（原地转义），所以先复制一份。
    let mut first = text.as_bytes().to_vec();
    if let Ok(value) = simd_json::serde::from_slice::<Value>(&mut first) {
        return Ok(value);
    }
    // 官方数据存在孤立代理：V8 宽容，SIMD 解析器严格。修复后再试。
    let mut repaired = repair_surrogates(text).into_bytes();
    simd_json::serde::from_slice::<Value>(&mut repaired)
        .map_err(|e| err(format!("payload 解析失败: {e}")))
}

/// 扫描 JSON 文本里的 `\uXXXX`，把不成对的代理替换为 `\ufffd`。
fn repair_surrogates(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 5 < bytes.len() && bytes[i + 1] == b'u' {
            let hex = std::str::from_utf8(&bytes[i + 2..i + 6]).unwrap_or("");
            if let Ok(code) = u32::from_str_radix(hex, 16) {
                if (0xD800..=0xDBFF).contains(&code) {
                    let paired = i + 11 < bytes.len()
                        && bytes[i + 6] == b'\\'
                        && bytes[i + 7] == b'u'
                        && std::str::from_utf8(&bytes[i + 8..i + 12])
                            .ok()
                            .and_then(|low| u32::from_str_radix(low, 16).ok())
                            .map(|low| (0xDC00..=0xDFFF).contains(&low))
                            .unwrap_or(false);
                    if !paired {
                        out.push_str("\\ufffd");
                        i += 6;
                        continue;
                    }
                } else if (0xDC00..=0xDFFF).contains(&code) {
                    out.push_str("\\ufffd");
                    i += 6;
                    continue;
                }
            }
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

// 32 核上每个线程复用一个解压器：zstd 的 Decompressor 内部有工作区分配，
// 逐事件新建会把并行收益吃掉。
thread_local! {
    static TLS_DECOMPRESSOR: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        std::cell::RefCell::new(None);
}

/// 用线程局部解压器解开一个 zstd 块。
fn decompress_block(bytes: &[u8]) -> Result<Vec<u8>> {
    TLS_DECOMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(zstd::bulk::Decompressor::new()
                .map_err(|e| err(format!("解压器初始化失败: {e}")))?);
        }
        let decompressor = slot.as_mut().expect("解压器已初始化");
        decompressor
            .decompress(bytes, 1 << 26)
            .map_err(|e| err(format!("payload 解压失败: {e}")))
    })
}

/// 解码一行事件的 payload（仅在被真正需要时调用）。
fn decode_payload(row: &EventRow) -> Result<Value> {
    let bytes = match row.codec {
        0 => row.data.clone(),
        1 => decompress_block(&row.data)?,
        254 | 255 => return Err(err("冷归档或不可读事件，需要先 warm".to_string())),
        other => return Err(err(format!("未知 codec {other}"))),
    };
    let text = String::from_utf8(bytes).map_err(|e| err(format!("payload 非 UTF-8: {e}")))?;
    parse_lenient(&text)
}

/// 读取并完整校验一个会话的 surface。
///
/// @param db_path SQLite 数据库路径
/// @param session_id 会话 id
/// @returns 校验通过的事件条数
/// 同步校验（兼容旧调用）。
#[napi]
pub fn validate_surface(db_path: String, session_id: String) -> Result<u32> {
    validate_surface_impl(&db_path, &session_id)
}

/// 异步校验：交给 napi 的线程池，不阻塞 JS 主线程。
///
/// 校验是 CPU 密集的（读行 + 并行解压 + 解析），同步调用会让事件循环停摆，
/// 多个会话请求只能串行；异步化之后它们可以并行吃满多核。
#[napi]
pub fn validate_surface_async(db_path: String, session_id: String) -> AsyncTask<ValidateSurfaceTask> {
    AsyncTask::new(ValidateSurfaceTask { db_path, session_id })
}

/// napi 异步任务：在 Rust 线程池里执行校验。
pub struct ValidateSurfaceTask {
    db_path: String,
    session_id: String,
}

impl Task for ValidateSurfaceTask {
    type Output = u32;
    type JsValue = u32;

    fn compute(&mut self) -> Result<Self::Output> {
        validate_surface_impl(&self.db_path, &self.session_id)
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }
}

fn validate_surface_impl(db_path: &str, session_id: &str) -> Result<u32> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
    let mut seg = conn
        .prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
        .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
    let segments: Vec<(i64, i64)> = seg
        .query_map([session_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
    // header 校验：id/version/createdAt/cwd 等字段必须与存储一致。
    let header_text: String = conn
        .query_row("select header from sessions where session_id = ?1", [session_id], |row| row.get(0))
        .map_err(|e| napi::Error::from_reason(format!("header: {e}")))?;
    let header_value = parse_lenient(&header_text)?;
    validate_session_header(session_id, &header_value)?;
    let mut stmt = conn
        .prepare("select seq, type, codec, surface_op, source_seqs, ignorable, data from events where segment_id = ?1 and seq < ?2 order by seq")
        .map_err(|e| napi::Error::from_reason(format!("ev stmt: {e}")))?;
    // 阶段一：只读原始行，不解析任何 payload。
    let mut rows: Vec<EventRow> = Vec::new();
    let mut expected: i64 = 0;
    for (segment_id, end_seq) in segments {
        let mut iter = stmt
            .query([segment_id, end_seq])
            .map_err(|e| napi::Error::from_reason(format!("ev query: {e}")))?;
        while let Some(row) = iter
            .next()
            .map_err(|e| napi::Error::from_reason(format!("ev next: {e}")))?
        {
            let seq: i64 = row.get(0).map_err(|e| napi::Error::from_reason(format!("seq: {e}")))?;
            if seq != expected {
                return Err(napi::Error::from_reason(format!("session event seq {seq} is not contiguous; expected {expected}")));
            }
            let ty: String = row.get(1).map_err(|e| napi::Error::from_reason(format!("type: {e}")))?;
            let codec: i64 = row.get(2).map_err(|e| napi::Error::from_reason(format!("codec: {e}")))?;
            let surface_op: Option<String> = row.get(3).map_err(|e| napi::Error::from_reason(format!("surface: {e}")))?;
            let source_seqs: Option<String> = row.get(4).map_err(|e| napi::Error::from_reason(format!("sources: {e}")))?;
            let ignorable: Option<i64> = row.get(5).map_err(|e| napi::Error::from_reason(format!("ignorable: {e}")))?;
            let data: Vec<u8> = match codec {
                0 => row.get::<_, String>(6)
                    .map_err(|e| napi::Error::from_reason(format!("payload: {e}")))?.into_bytes(),
                1 => row.get(6).map_err(|e| napi::Error::from_reason(format!("payload blob: {e}")))?,
                254 | 255 => return Err(napi::Error::from_reason("冷归档或不可读事件，需要先 warm".to_string())),
                other => return Err(napi::Error::from_reason(format!("未知 codec {other}"))),
            };
            rows.push(EventRow { ty, codec, surface_op, source_seqs, ignorable, data });
            expected += 1;
        }
    }
    // 阶段二：预扫描 image/offload，收集它引用的消息序号（只有这些 payload 会解析）。
    let mut needed: std::collections::HashSet<i64> = std::collections::HashSet::new();
    for row in rows.iter() {
        if row.ty != "image/offload" { continue; }
        let value = decode_payload(row)?;
        if let Some(targets) = value.get("targets").and_then(|value| value.as_array()) {
            for target in targets {
                if let Some(seq) = target.get("seq").and_then(is_index) {
                    needed.insert(seq);
                }
            }
        }
    }
    // 阶段三：只解析被引用的消息。
    let mut state = FoldState {
        nodes: Vec::new(),
        projected_messages: std::collections::HashMap::new(),
        event_messages: std::collections::HashMap::new(),
        event_types: std::collections::HashMap::new(),
    };
    for &seq in needed.iter() {
        let Some(row) = rows.get(seq as usize) else {
            return Err(err(format!("image/offload: target seq {seq} 越界")));
        };
        if row.ty != "user/message" && row.ty != "tool/result" {
            return Err(err(format!("image/offload: target seq {seq} must be user/message or tool/result")));
        }
        let value = decode_payload(row)?;
        let message = if row.ty == "user/message" {
            value
        } else {
            value.get("message").cloned()
                .ok_or_else(|| err(format!("tool/result at seq {seq} lacks message")))?
        };
        state.event_messages.insert(seq, EventMessage { message });
    }
    // 阶段三.五：并行校验需要 payload 的事件（surface 事件、request/header、tool/result）。
    // 每个事件彼此独立，rayon 摊开；阶段四不再重复解析。
    use rayon::prelude::*;
    (0..rows.len())
        .into_par_iter()
        .try_for_each(|index| {
            let row = &rows[index];
            if is_surface_eligible(&row.ty) || row.ty == "request/header" || row.ty == "tool/result" {
                let value = decode_payload(row)?;
                validate_session_event_data(index as i64, &row.ty, &value)?;
                // envelope 阶段还要求 LLM 形状：request/header 的 provider/model、
                // 消息的角色/来源/内容、assistant 的结算字段。
                if matches!(row.ty.as_str(),
                    "request/header" | "developer/message" | "system/message" | "user/message"
                    | "assistant/attempt" | "assistant/message" | "tool/result") {
                    assert_current_llm_shape(&row.ty, Some(&value), index as i64)?;
                }
            }
            Ok::<(), napi::Error>(())
        })?;
    // 阶段四：完整 surface 折叠。
    // 需要回看事件内容的深度校验（developer 头、tool/result 改写）先记账，循环后统一处理。
    let mut pending_checks: Vec<(i64, Vec<i64>, String)> = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let seq = index as i64;
        state.event_types.insert(seq, row.ty.clone());
        let op = surface_op_of(seq, &row.ty, row.surface_op.as_deref(), row.source_seqs.as_deref(), row.ignorable)?;
        assert_source_event_references(seq, &row.ty, row.source_seqs.as_deref(), &[])?;
        if MESSAGE_PROJECTION_TYPES.contains(&row.ty.as_str()) {
            let value = decode_payload(row)?;
            project_image_offload(seq, &value, &mut state)?;
            continue;
        }
        let Some(op) = op else { continue; };
        match op {
            SurfaceOp::Append => state.nodes.push(seq),
            SurfaceOp::Replace { start, end } => {
                let start_idx = state.nodes.iter().position(|value| *value == start)
                    .ok_or_else(|| err(format!("surface replace: start seq {start} not found in surface")))?;
                let end_idx = state.nodes.iter().position(|value| *value == end)
                    .ok_or_else(|| err(format!("surface replace: end seq {end} not found in surface")))?;
                if start_idx > end_idx {
                    return Err(err(format!("surface replace: start seq {start} (index {start_idx}) is after end seq {end} (index {end_idx})")));
                }
                let shadowed: Vec<i64> = state.nodes[start_idx..=end_idx].to_vec();
                assert_source_event_references(seq, &row.ty, row.source_seqs.as_deref(), &shadowed)?;
                if row.ty == "tool/result" || row.ty == "developer/message" {
                    pending_checks.push((seq, shadowed.clone(), row.ty.clone()));
                }
                if start_idx == 0 {
                    let head_is_system = state.nodes.first()
                        .and_then(|head| state.event_types.get(head))
                        .map(|head_ty| head_ty == "system/message")
                        .unwrap_or(false);
                    if head_is_system && (row.ty != "system/message" || shadowed.len() != 1) {
                        return Err(err("surface replace: node 0 holds the system prompt and may be rewritten only by a system/message over exactly that node".to_string()));
                    }
                }
                state.nodes.splice(start_idx..=end_idx, std::iter::once(seq));
            }
        }
    }
    // 深度校验：developer 头与 tool/result 改写需要回看事件内容。
    // 回看方需要完整事件（type + data），payload 单独解码不够。
    let read_event = |target: i64| -> Option<Value> {
        let row = rows.get(target as usize)?;
        let data = decode_payload(row).ok()?;
        Some(serde_json::json!({ "type": row.ty, "data": data }))
    };
    let read_header = |target: i64| -> Option<Value> {
        rows.get(target as usize)
            .filter(|row| row.ty == "request/header")
            .and_then(|row| decode_payload(row).ok())
    };
    for (seq, shadowed, ty) in pending_checks {
        let Some(row) = rows.get(seq as usize) else { continue; };
        let data = decode_payload(row)?;
        if ty == "tool/result" {
            assert_tool_result_rewrite(&ty, &data, &shadowed, &read_event)?;
        }
        if ty == "developer/message" {
            assert_developer_header(seq, &ty, &data, &read_header)?;
        }
    }
    Ok(rows.len() as u32)
}
/// 解析并校验一个事件的 surface 元数据（对应 surfaceOpOf + validateSurfaceMetadata）。
fn surface_op_of(
    seq: i64,
    ty: &str,
    surface_op: Option<&str>,
    source_seqs: Option<&str>,
    ignorable: Option<i64>,
) -> Result<Option<SurfaceOp>> {
    if !is_surface_eligible(ty) {
        // 未知事件 + ignorable：允许保留不透明元数据，不进入 surface。
        if ignorable == Some(1) && surface_op.is_none() && source_seqs.is_none() {
            return Ok(None);
        }
        if surface_op.is_some() {
            return Err(err(format!("session event \"{ty}\" is not surface-eligible and cannot carry surfaceOp")));
        }
        if source_seqs.is_some() {
            return Err(err(format!("session event \"{ty}\" is not surface-eligible and cannot carry sourceEventSeqs")));
        }
        return Ok(None);
    }
    let Some(raw) = surface_op else {
        return Err(err(format!("session event \"{ty}\" is surface-eligible and requires a surfaceOp marker")));
    };
    if raw == "append" {
        return Ok(Some(SurfaceOp::Append));
    }
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|e| err(format!("session event \"{ty}\" carries an invalid surfaceOp: {e}")))?;
    let Some(object) = parsed.as_object() else {
        return Err(err(format!("session event \"{ty}\" carries an invalid surfaceOp")));
    };
    if object.len() != 3 || object.get("op").and_then(|value| value.as_str()) != Some("replace") {
        return Err(err(format!("session event \"{ty}\" carries an invalid replace surface")));
    }
    let start = object.get("startSeq").and_then(is_index)
        .ok_or_else(|| err(format!("session event \"{ty}\" carries an invalid replace startSeq")))?;
    let end = object.get("endSeq").and_then(is_index)
        .ok_or_else(|| err(format!("session event \"{ty}\" carries an invalid replace endSeq")))?;
    if start >= seq || end >= seq {
        return Err(err(format!("surface replace at seq {seq}: startSeq and endSeq must reference earlier events")));
    }
    Ok(Some(SurfaceOp::Replace { start, end }))
}

/// 校验 sourceEventSeqs 引用（对应 assertSourceEventReferences）。
fn assert_source_event_references(seq: i64, ty: &str, sources: Option<&str>, shadowed: &[i64]) -> Result<()> {
    if ty == "assistant/message" && sources.is_some() {
        return Err(err("assistant/message embeds its source stream and cannot carry sourceEventSeqs".to_string()));
    }
    let mut set = std::collections::HashSet::new();
    if let Some(raw) = sources {
        let value: Value = serde_json::from_str(raw)
            .map_err(|e| err(format!("sourceEventSeqs 解析失败: {e}")))?;
        let Some(array) = value.as_array() else {
            return Err(err(format!("sourceEventSeqs on event at seq {seq} must be an array when present")));
        };
        if array.is_empty() {
            return Err(err("sourceEventSeqs must not be empty".to_string()));
        }
        for item in array {
            let source = is_index(item)
                .ok_or_else(|| err(format!("session event \"{ty}\" sourceEventSeqs must densely contain non-negative safe integers")))?;
            if !set.insert(source) {
                return Err(err("sourceEventSeqs must not contain duplicates".to_string()));
            }
            if source >= seq {
                return Err(err(format!("sourceEventSeqs must reference earlier events: {source} >= current seq {seq}")));
            }
        }
    }
    let missing: Vec<String> = shadowed
        .iter()
        .filter(|value| !set.contains(value))
        .map(|value| value.to_string())
        .collect();
    if !missing.is_empty() {
        return Err(err(format!(
            "surface replace: sourceEventSeqs must include every shadowed surface node; missing {}",
            missing.join(", ")
        )));
    }
    Ok(())
}

/// image/offload 投影：把指定消息里的图片标记为已卸载。
fn project_image_offload(seq: i64, data: &Value, state: &mut FoldState) -> Result<()> {
    let Some(object) = data.as_object() else {
        return Err(err("image/offload: data must contain a nonempty targets array".to_string()));
    };
    if object.len() != 1 {
        return Err(err("image/offload: data must contain a nonempty targets array".to_string()));
    }
    let Some(targets) = object.get("targets").and_then(|value| value.as_array()) else {
        return Err(err("image/offload: data must contain a nonempty targets array".to_string()));
    };
    if targets.is_empty() {
        return Err(err("image/offload: data must contain a nonempty targets array".to_string()));
    }
    let nodes: std::collections::HashSet<i64> = state.nodes.iter().copied().collect();
    let mut projected: std::collections::HashMap<i64, Value> = std::collections::HashMap::new();
    for target in targets {
        let Some(target_object) = target.as_object() else {
            return Err(err("image/offload: each target must contain a seq and nonempty imageIndexes".to_string()));
        };
        if target_object.len() != 2 {
            return Err(err("image/offload: each target must contain a seq and nonempty imageIndexes".to_string()));
        }
        let Some(target_seq) = target_object.get("seq").and_then(is_index) else {
            return Err(err("image/offload: each target must contain a seq and nonempty imageIndexes".to_string()));
        };
        let Some(indexes) = target_object.get("imageIndexes").and_then(|value| value.as_array()) else {
            return Err(err("image/offload: each target must contain a seq and nonempty imageIndexes".to_string()));
        };
        if indexes.is_empty() {
            return Err(err("image/offload: each target must contain a seq and nonempty imageIndexes".to_string()));
        }
        if projected.contains_key(&target_seq) {
            return Err(err(format!("image/offload: duplicate target seq {target_seq}")));
        }
        if !nodes.contains(&target_seq) {
            return Err(err(format!("image/offload: target seq {target_seq} is not a current surface node")));
        }
        let Some(source) = state.event_messages.get(&target_seq) else {
            return Err(err(format!("image/offload: target seq {target_seq} must be user/message or tool/result")));
        };
        let mut previous: i64 = -1;
        let mut numbers: Vec<i64> = Vec::with_capacity(indexes.len());
        for item in indexes {
            let Some(index) = is_index(item) else {
                return Err(err("image/offload: imageIndexes must be strictly increasing non-negative safe integers".to_string()));
            };
            if index <= previous {
                return Err(err("image/offload: imageIndexes must be strictly increasing non-negative safe integers".to_string()));
            }
            previous = index;
            numbers.push(index);
        }
        let base = state
            .projected_messages
            .get(&target_seq)
            .cloned()
            .unwrap_or_else(|| source.message.clone());
        projected.insert(target_seq, offload_message_images(&base, &numbers)?);
    }
    for (key, value) in projected {
        state.projected_messages.insert(key, value);
    }
    let _ = seq;
    Ok(())
}

/// 把一条消息里指定序号的图片标记为 offloaded。
fn offload_message_images(message: &Value, indexes: &[i64]) -> Result<Value> {
    let Some(content) = message.get("content").and_then(|value| value.as_array()) else {
        return Err(err("image/offload: message.content must be an array".to_string()));
    };
    let mut out: Vec<Value> = Vec::with_capacity(content.len());
    let mut image_index: i64 = 0;
    let mut selected = 0usize;
    for block in content {
        let mut projected = block.clone();
        if block.get("type").and_then(|value| value.as_str()) == Some("image") {
            if selected < indexes.len() && image_index == indexes[selected] {
                if block.get("offloaded").and_then(|value| value.as_bool()) == Some(true) {
                    return Err(err(format!("image/offload: image index {image_index} is already offloaded")));
                }
                if let Some(map) = projected.as_object_mut() {
                    map.insert("offloaded".to_string(), Value::Bool(true));
                }
                selected += 1;
            }
            image_index += 1;
        }
        out.push(projected);
    }
    if selected != indexes.len() {
        return Err(err(format!("image/offload: image index {} does not exist", indexes[selected])));
    }
    let mut result = message.clone();
    if let Some(map) = result.as_object_mut() {
        map.insert("content".to_string(), Value::Array(out));
    }
    Ok(result)
}
/// 校验事件的 data 形状（对应 validateSessionEventData）。
///
/// 覆盖 surface 事件的消息形状与角色规则、request/header 的头部约束、tool/result 的错误标记。
fn validate_session_event_data(seq: i64, ty: &str, data: &Value) -> Result<()> {
    let subject = format!("{ty} at seq {seq}");
    if is_surface_eligible(ty) && data.is_object() {
        let message = if ty == "user/message" {
            Some(data)
        } else {
            data.get("message")
        };
        if let Some(message) = message.filter(|value| value.is_object()) {
            let role = message.get("role").and_then(|value| value.as_str());
            let is_developer = ty == "developer/message";
            if is_developer != (role == Some("developer")) {
                return Err(err(format!("{subject} developer/message and developer role must occur together")));
            }
            let content = message.get("content").and_then(|value| value.as_array());
            if role != Some("developer") {
                if let Some(blocks) = content {
                    for block in blocks {
                        let ty = block.get("type").and_then(|value| value.as_str());
                        if ty == Some("tool-addition") || ty == Some("tool-removal") {
                            return Err(err(format!("{subject} tool-change blocks require developer role")));
                        }
                    }
                }
            }
            if is_developer {
                if let Some(blocks) = content {
                    let mut has_additions = false;
                    for block in blocks {
                        let block_ty = block.get("type").and_then(|value| value.as_str());
                        if block_ty != Some("tool-addition") && block_ty != Some("tool-removal") {
                            continue;
                        }
                        let tool_name = block.get("toolName").and_then(|value| value.as_str());
                        if tool_name.is_none() || tool_name == Some("") {
                            return Err(err(format!("{subject} tool-addition/tool-removal requires a nonempty toolName")));
                        }
                        if block_ty == Some("tool-addition") {
                            has_additions = true;
                            if block.get("tool").is_some() {
                                return Err(err(format!("{subject} tool-addition must omit inline tool definitions")));
                            }
                        }
                    }
                    let header_seq = data.get("headerSeq");
                    if has_additions {
                        if header_seq.and_then(is_index).is_none() {
                            return Err(err(format!("{subject} requires headerSeq exactly when tool additions are present")));
                        }
                    } else if header_seq.is_some() {
                        return Err(err(format!("{subject} requires headerSeq exactly when tool additions are present")));
                    }
                }
            }
        }
    }
    if ty == "request/header" {
        if !data.is_object() {
            return Err(err(format!("{subject} data must be an object")));
        }
        let Some(header) = data.get("header") else {
            return Err(err(format!("{subject} header must be an object")));
        };
        if !header.is_object() {
            return Err(err(format!("{subject} header must be an object")));
        }
        if header.get("system").is_some() {
            return Err(err(format!("{subject} must omit header.system; use system/message")));
        }
        if let Some(tools) = header.get("tools").and_then(|value| value.as_array()) {
            if tools.is_empty() {
                return Err(err(format!("{subject} must omit empty tools")));
            }
        }
        if let Some(defaults) = header.get("adapterDefaults").filter(|value| value.is_object()) {
            if defaults.as_object().map(|map| map.is_empty()).unwrap_or(false) {
                return Err(err(format!("{subject} must omit empty adapterDefaults")));
            }
        }
    } else if ty == "tool/result" {
        if !data.is_object() {
            return Err(err(format!("{subject} data must be an object")));
        }
        let Some(error) = data.get("error") else { return Ok(()); };
        if error.is_null() { return Ok(()); }
        let Some(message) = data.get("message") else {
            return Err(err(format!("{subject} error requires message.isError === true")));
        };
        if !message.is_object() || message.get("isError").and_then(|value| value.as_bool()) != Some(true) {
            return Err(err(format!("{subject} error requires message.isError === true")));
        }
    }
    Ok(())
}
/// 校验会话 header（对应 validateSessionHeader）。
fn validate_session_header(id: &str, input: &Value) -> Result<()> {
    let Some(record) = input.as_object() else {
        return Err(err("session header is not a plain JSON record".to_string()));
    };
    if record.contains_key("seedLength") {
        return Err(err("session header has invalid field \"seedLength\"".to_string()));
    }
    if record.get("version").and_then(|value| value.as_i64()) != Some(4) {
        return Err(err(format!(
            "session header version must be 4, got {}",
            record.get("version").map(|value| value.to_string()).unwrap_or_else(|| "undefined".to_string())
        )));
    }
    if record.get("id").and_then(|value| value.as_str()) != Some(id) {
        return Err(err(format!(
            "session header id \"{}\" does not match session id \"{id}\"",
            record.get("id").and_then(|value| value.as_str()).unwrap_or("undefined")
        )));
    }
    let created_at = record.get("createdAt").and_then(|value| value.as_i64());
    if created_at.is_none() || created_at.unwrap_or(-1) < 0 {
        return Err(err("session header createdAt must be a non-negative safe integer".to_string()));
    }
    if let Some(cwd) = record.get("cwd") {
        let Some(path) = cwd.as_str() else {
            return Err(err("session header cwd must be a string".to_string()));
        };
        if !is_absolute_path(path) {
            return Err(err(format!("session header cwd must be an absolute path, got \"{path}\"")));
        }
    }
    if record.get("parentSession").map(|value| !value.is_string()).unwrap_or(false) {
        return Err(err("session header parentSession must be a string".to_string()));
    }
    if !record.get("isSeeded").map(|value| value.is_boolean()).unwrap_or(false) {
        return Err(err("session header isSeeded must be a boolean".to_string()));
    }
    if let Some(origin) = record.get("origin") {
        let value = origin.as_str();
        if value != Some("subagent") && value != Some("side") && value != Some("rewind") {
            return Err(err("session header origin must be \"subagent\", \"side\", or \"rewind\"".to_string()));
        }
    }
    if let Some(depth) = record.get("delegationDepth") {
        let valid = depth.as_i64().map(|value| value >= 0).unwrap_or(false);
        if !valid {
            return Err(err("session header delegationDepth must be a non-negative safe integer".to_string()));
        }
    }
    if record.get("agentPreset").map(|value| !value.is_string()).unwrap_or(false) {
        return Err(err("session header agentPreset must be a string".to_string()));
    }
    Ok(())
}

/// 判断字符串是否是绝对路径（对应 node:path 的 isAbsolute）。
fn is_absolute_path(path: &str) -> bool {
    if path.starts_with('/') { return true; }
    // Windows 盘符或 UNC。
    let bytes = path.as_bytes();
    if bytes.len() >= 3 && bytes[1] == b':' && (bytes[2] == b'\\' || bytes[2] == b'/') {
        return bytes[0].is_ascii_alphabetic();
    }
    path.starts_with("\\\\")
}
/// 判断消息事件类型（对应 isMessageEventType）。
fn is_message_event_type(ty: &str) -> bool {
    matches!(ty, "developer/message" | "system/message" | "user/message" | "assistant/message" | "tool/result")
}

/// 消息类型到角色的映射。
fn message_role(ty: &str) -> &'static str {
    match ty {
        "system/message" => "system",
        "developer/message" => "developer",
        "user/message" => "user",
        "assistant/message" => "assistant",
        "tool/result" => "tool",
        _ => "",
    }
}

/// 配置里是否有 provider/model（对应 hasProviderModel）。
fn has_provider_model(value: Option<&Value>) -> bool {
    let Some(record) = value.and_then(|value| value.as_object()) else { return false; };
    let provider = record.get("provider").and_then(|value| value.as_str());
    let model = record.get("model").and_then(|value| value.as_str());
    provider.map(|text| !text.is_empty()).unwrap_or(false) && model.map(|text| !text.is_empty()).unwrap_or(false)
}

/// 校验 assistant/attempt 的结算字段（对应 assertAssistantSettlementShape）。
fn assert_assistant_settlement_shape(data: Option<&Value>, subject: &str) -> Result<()> {
    let Some(record) = data.and_then(|value| value.as_object()) else {
        return Err(err(format!("seed {subject} has invalid settlement fields")));
    };
    let turn = record.get("turn").and_then(|value| value.as_i64());
    let step = record.get("step").and_then(|value| value.as_i64());
    let stream = record.get("stream").map(|value| value.is_array()).unwrap_or(false);
    if turn.map(|value| value < 0).unwrap_or(true) || step.map(|value| value < 0).unwrap_or(true) || !stream {
        return Err(err(format!("seed {subject} has invalid settlement fields")));
    }
    Ok(())
}

/// 校验系统消息的段归属（对应 assertSystemSectionMetadata）。
fn assert_system_section_metadata(source: &Value, content: Option<&Value>, subject: &str) -> Result<()> {
    let Some(record) = source.as_object() else {
        return Err(err(format!("{subject} has invalid system section attribution")));
    };
    for marker in ["complete", "reset"] {
        if let Some(value) = record.get(marker) {
            if value.as_bool() != Some(true) {
                return Err(err(format!("{subject} has invalid {marker} system prompt marker")));
            }
        }
    }
    let Some(sections) = record.get("sections") else {
        if record.get("reset").is_some() {
            return Err(err(format!("{subject} requires system section attribution")));
        }
        return Ok(());
    };
    let Some(sections) = sections.as_array() else {
        return Err(err(format!("{subject} has invalid system section attribution")));
    };
    let Some(content) = content.and_then(|value| value.as_array()) else {
        return Err(err(format!("{subject} has invalid system section attribution")));
    };
    for block in content {
        let valid = block.get("type").and_then(|value| value.as_str()) == Some("text")
            && block.get("text").and_then(|value| value.as_str()).is_some();
        if !valid {
            return Err(err(format!("{subject} has invalid system section attribution")));
        }
    }
    let mut names: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut indices: std::collections::HashSet<i64> = std::collections::HashSet::new();
    for section in sections {
        let Some(entry) = section.as_object() else {
            return Err(err(format!("{subject} has invalid system section attribution")));
        };
        let Some(name) = entry.get("name").and_then(|value| value.as_str()).filter(|value| !value.is_empty()) else {
            return Err(err(format!("{subject} has invalid system section attribution")));
        };
        let state = entry.get("state").and_then(|value| value.as_str());
        if state != Some("active") && state != Some("retired") {
            return Err(err(format!("{subject} has invalid system section attribution")));
        }
        if state == Some("active") {
            let order = entry.get("order").and_then(|value| value.as_f64());
            if order.map(|value| !value.is_finite()).unwrap_or(true) {
                return Err(err(format!("{subject} has invalid system section attribution")));
            }
        }
        let content_index = entry.get("contentIndex");
        if state == Some("retired") && content_index.is_some() {
            return Err(err(format!("{subject} has invalid system section attribution")));
        }
        let mut references: Vec<&Value> = Vec::new();
        if state == Some("active") {
            if let Some(index) = content_index { references.push(index); }
        }
        if let Some(notices) = entry.get("noticeIndex") {
            let Some(notices) = notices.as_array() else {
                return Err(err(format!("{subject} has invalid system section attribution")));
            };
            references.extend(notices.iter());
        }
        if !names.insert(name.to_string()) {
            return Err(err(format!("{subject} has invalid system section attribution")));
        }
        for reference in references {
            let Some(index) = reference.as_i64().filter(|value| *value >= 0) else {
                return Err(err(format!("{subject} has invalid system section attribution")));
            };
            if index >= content.len() as i64 || !indices.insert(index) {
                return Err(err(format!("{subject} has invalid system section attribution")));
            }
        }
    }
    Ok(())
}

/// 校验消息事件的形状（对应 assertMessageEventShape）。
fn assert_message_event_shape(ty: &str, data: Option<&Value>, subject: &str) -> Result<()> {
    if !is_message_event_type(ty) { return Ok(()); }
    let message = if ty == "user/message" { data } else { data.and_then(|value| value.get("message")) };
    let Some(message) = message.filter(|value| value.is_object()) else {
        return Err(err(format!("{subject} lacks an identified message")));
    };
    let id = message.get("id").and_then(|value| value.as_str());
    if id.map(|value| value.is_empty()).unwrap_or(true) {
        return Err(err(format!("{subject} lacks an identified message")));
    }
    let role = message.get("role").and_then(|value| value.as_str());
    if role != Some(message_role(ty)) {
        return Err(err(format!("{subject} message must have role \"{}\"", message_role(ty))));
    }
    let Some(source) = message.get("source").filter(|value| value.is_object()) else {
        return Err(err(format!("{subject} message has invalid source")));
    };
    let kind = source.get("kind").and_then(|value| value.as_str());
    if kind.map(|value| value.is_empty()).unwrap_or(true) {
        return Err(err(format!("{subject} message has invalid source")));
    }
    if !message.get("content").map(|value| value.is_array()).unwrap_or(false) {
        return Err(err(format!("{subject} message has invalid content")));
    }
    if ty == "system/message" {
        if kind != Some("system-prompt") {
            return Err(err(format!("{subject} message must have system-prompt source")));
        }
        assert_system_section_metadata(source, message.get("content"), subject)?;
        return Ok(());
    }
    if ty == "assistant/message" {
        if kind != Some("model") || !has_provider_model(Some(source)) {
            return Err(err(format!("{subject} message must have model source")));
        }
        return Ok(());
    }
    if ty != "tool/result" { return Ok(()); }
    let call_id = source.get("callId").and_then(|value| value.as_str());
    if kind != Some("tool") || call_id.map(|value| value.is_empty()).unwrap_or(true) {
        return Err(err(format!("{subject} message must have tool source")));
    }
    if message.get("toolCallId").and_then(|value| value.as_str()) != call_id {
        return Err(err(format!("{subject} message has mismatched tool call ids")));
    }
    Ok(())
}

/// 校验 adapterDefaults（对应 assertAdapterDefaults）。
fn assert_adapter_defaults(value: Option<&Value>, config: &Value, subject: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()); };
    let Some(defaults) = value.as_object() else {
        return Err(err(format!("seed request/header at index {subject} has invalid adapterDefaults")));
    };
    let allowed = ["reasoningEffort", "maxTokens"];
    for (key, marker) in defaults {
        if !allowed.contains(&key.as_str()) || marker.as_bool() != Some(true) {
            return Err(err(format!("seed request/header at index {subject} has invalid adapterDefaults")));
        }
    }
    let config_object = config.as_object();
    if defaults.get("reasoningEffort").is_some() && config_object.and_then(|value| value.get("reasoningEffort")).is_none() {
        return Err(err(format!("seed request/header at index {subject} has invalid adapterDefaults")));
    }
    if defaults.get("maxTokens").is_some() && config_object.and_then(|value| value.get("maxTokens")).is_none() {
        return Err(err(format!("seed request/header at index {subject} has invalid adapterDefaults")));
    }
    Ok(())
}

/// 校验 LLM 形状（对应 assertCurrentLlmShape）。
fn assert_current_llm_shape(ty: &str, data: Option<&Value>, index: i64) -> Result<()> {
    let record = data.filter(|value| value.is_object());
    if ty == "request/header" {
        let Some(header) = record.and_then(|value| value.get("header")).filter(|value| value.is_object()) else {
            return Err(err(format!("seed request/header at index {index} lacks provider/model")));
        };
        let Some(config) = header.get("config") else {
            return Err(err(format!("seed request/header at index {index} lacks provider/model")));
        };
        if !has_provider_model(Some(config)) {
            return Err(err(format!("seed request/header at index {index} lacks provider/model")));
        }
        if let Some(effort) = config.get("reasoningEffort") {
            let valid = effort.as_str().map(|value| !value.is_empty()).unwrap_or(false);
            if !valid {
                return Err(err(format!("seed request/header at index {index} has an invalid reasoningEffort")));
            }
        }
        assert_adapter_defaults(header.get("adapterDefaults"), config, &index.to_string())?;
        let reason = record.and_then(|value| value.get("reason")).and_then(|value| value.as_str());
        if !matches!(reason, Some("initial") | Some("resume") | Some("change") | Some("series")) {
            return Err(err(format!("seed request/header at index {index} has an invalid reason")));
        }
        if let Some(starts) = record.and_then(|value| value.get("startsSeries")) {
            if starts.as_bool() != Some(true) {
                return Err(err(format!("seed request/header at index {index} has an invalid startsSeries marker")));
            }
        }
    }
    if ty == "assistant/attempt" {
        assert_assistant_settlement_shape(record, ty)?;
        return Ok(());
    }
    if !is_message_event_type(ty) { return Ok(()); }
    assert_message_event_shape(ty, record, &format!("seed {ty} at index {index}"))?;
    if ty == "assistant/message" {
        assert_assistant_settlement_shape(record, ty)?;
    }
    Ok(())
}
/// 校验 developer/message 的 headerSeq 与工具增删（对应 assertDeveloperHeader）。
///
/// 需要回看更早的 request/header 事件，因此由调用方提供按 seq 取事件类型与 header.tools 的闭包。
/// 这里只做结构判定：headerSeq 必须指向更早的 request/header，且 tool-addition 的 toolName
/// 必须在该 header 的 tools 里唯一命中。
fn assert_developer_header(
    seq: i64,
    ty: &str,
    data: &Value,
    read_header: &impl Fn(i64) -> Option<Value>,
) -> Result<()> {
    if ty != "developer/message" { return Ok(()); }
    let Some(header_seq) = data.get("headerSeq").and_then(is_index) else { return Ok(()); };
    if header_seq >= seq {
        return Err(err("developer/message headerSeq must reference an earlier request/header".to_string()));
    }
    let Some(header_event) = read_header(header_seq) else {
        return Err(err("developer/message headerSeq must reference an earlier request/header".to_string()));
    };
    let Some(blocks) = data.get("message").and_then(|value| value.get("content")).and_then(|value| value.as_array()) else {
        return Ok(());
    };
    for block in blocks {
        let Some(block) = block.as_object() else { continue; };
        if block.get("type").and_then(|value| value.as_str()) != Some("tool-addition") { continue; }
        let tool_name = block.get("toolName").and_then(|value| value.as_str()).unwrap_or("");
        let tools = header_event
            .get("header")
            .and_then(|value| value.get("tools"))
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default();
        let matches: Vec<&Value> = tools
            .iter()
            .filter(|tool| tool.get("name").and_then(|value| value.as_str()) == Some(tool_name))
            .collect();
        if matches.len() != 1 {
            return Err(err(format!(
                "developer/message tool-addition \"{tool_name}\" must name exactly one tool in headerSeq {header_seq}"
            )));
        }
        let description = matches[0].get("description").and_then(|value| value.as_str());
        if description.is_none() {
            return Err(err(format!(
                "developer/message tool-addition \"{tool_name}\" must reference a described tool in headerSeq {header_seq}"
            )));
        }
    }
    Ok(())
}

/// 校验 tool/result 的 surface 替换只能改内容（对应 assertToolResultRewrite）。
fn assert_tool_result_rewrite(
    ty: &str,
    data: &Value,
    shadowed: &[i64],
    read_event: &impl Fn(i64) -> Option<Value>,
) -> Result<()> {
    if ty != "tool/result" { return Ok(()); }
    if shadowed.len() != 1 {
        return Err(err("tool/result surface replacement must rewrite exactly one current node".to_string()));
    }
    let original_seq = shadowed[0];
    let Some(original) = read_event(original_seq) else {
        return Err(err("tool/result surface replacement must target a current tool/result".to_string()));
    };
    if original.get("type").and_then(|value| value.as_str()) != Some("tool/result") {
        return Err(err("tool/result surface replacement must target a current tool/result".to_string()));
    }
    let Some(original_data) = original.get("data") else {
        return Err(err("tool/result surface replacement must target a current tool/result".to_string()));
    };
    // 除 message.content 之外的所有字段必须一致（深比较）。
    let mut left = original_data.clone();
    let mut right = data.clone();
    if let Some(map) = left.get_mut("message").and_then(|value| value.as_object_mut()) {
        map.insert("content".to_string(), Value::Null);
    }
    if let Some(map) = right.get_mut("message").and_then(|value| value.as_object_mut()) {
        map.insert("content".to_string(), Value::Null);
    }
    if left != right {
        return Err(err("tool/result surface replacement may change only content".to_string()));
    }
    Ok(())
}
/// 校验继承切点（对应 validateInheritedCut）。
///
/// 规则：未 seeded 时必须为 0；seeded 时必须给出且不超过日志长度；
/// 切点处若不是末尾，则必须是 `session/end-seed { inherited: true }` 标记。
fn validate_inherited_cut(header: &Value, inherited_count: i64, rows: &[EventRow]) -> Result<()> {
    let seeded = header.get("isSeeded").and_then(|value| value.as_bool()) == Some(true);
    if !seeded && inherited_count != 0 {
        return Err(err("unseeded session inherited event count must be 0".to_string()));
    }
    if inherited_count < 0 || inherited_count > rows.len() as i64 {
        return Err(err("session inherited event count exceeds its event log".to_string()));
    }
    if !seeded {
        return Ok(());
    }
    if inherited_count == rows.len() as i64 {
        return Ok(());
    }
    // 切点处必须是继承标记；否则仅在切点等于日志末尾时合法（上面已处理）。
    let Some(row) = rows.get(inherited_count as usize) else {
        return Err(err("session inherited event count exceeds its event log".to_string()));
    };
    if row.ty != "session/end-seed" {
        return Err(err("seeded session constructor seed must equal its inherited prefix or mark its inherited cut".to_string()));
    }
    let data = decode_payload(row)?;
    if data.get("inherited").and_then(|value| value.as_bool()) != Some(true) {
        return Err(err("seeded session constructor seed must equal its inherited prefix or mark its inherited cut".to_string()));
    }
    Ok(())
}
/// 实验：读前 `limit` 条事件，逐条解析并构造 V8 对象。
///
/// 目的：实测「Rust 解析 + N-API 构造对象」与「返回文本 + JS JSON.parse」的耗时对比。
/// 构造走 napi 的 TypedArray/HiObject 路径，避免再次 JSON.parse。
#[napi]
pub fn read_objects_sample(
    db_path: String,
    session_id: String,
    limit: u32,
    env: Env,
) -> Result<Vec<JsUnknown>> {
    let conn = open_readonly(&db_path)?;
    let mut seg = conn
        .prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
        .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
    let segments: Vec<(i64, i64)> = seg
        .query_map([&session_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
    let mut stmt = conn
        .prepare("select codec, data from events where segment_id = ?1 and seq < ?2 order by seq limit ?3")
        .map_err(|e| napi::Error::from_reason(format!("ev stmt: {e}")))?;
    let mut out: Vec<JsUnknown> = Vec::new();
    for (segment_id, end_seq) in segments {
        let mut iter = stmt
            .query([segment_id, end_seq, limit as i64])
            .map_err(|e| napi::Error::from_reason(format!("ev query: {e}")))?;
        while let Some(row) = iter.next().map_err(|e| napi::Error::from_reason(format!("ev next: {e}")))? {
            let codec: i64 = row.get(0).map_err(|e| napi::Error::from_reason(format!("codec: {e}")))?;
            let data: Vec<u8> = match codec {
                0 => row.get::<_, String>(1).map_err(|e| napi::Error::from_reason(format!("data: {e}")))?.into_bytes(),
                1 => row.get(1).map_err(|e| napi::Error::from_reason(format!("data: {e}")))?,
                other => return Err(napi::Error::from_reason(format!("unexpected codec {other}"))),
            };
            let decoded = if codec == 1 { decompress_block(&data)? } else { data };
            let mut bytes = decoded;
            let value = simd_json::serde::from_slice::<Value>(&mut bytes)
                .map_err(|e| napi::Error::from_reason(format!("payload 解析失败: {e}")))?;
            out.push(value_to_js(&env, &value)?);
            if out.len() >= limit as usize { break; }
        }
        if out.len() >= limit as usize { break; }
    }
    Ok(out)
}

/// 把 serde_json::Value 转成 napi 的 JsUnknown（递归构造对象/数组）。
fn value_to_js(env: &Env, value: &Value) -> Result<JsUnknown> {
    use napi::bindgen_prelude::*;
    Ok(match value {
        Value::Null => env.get_null()?.into_unknown(),
        Value::Bool(b) => env.create_int32(i32::from(*b))?.into_unknown(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() { env.create_int64(i)?.into_unknown() }
            else { env.create_double(n.as_f64().unwrap_or(0.0))?.into_unknown() }
        }
        Value::String(s) => env.create_string(s)?.into_unknown(),
        Value::Array(items) => {
            let mut arr = env.create_array_with_length(items.len())?;
            for (index, item) in items.iter().enumerate() {
                arr.set_element(index as u32, value_to_js(env, item)?)?;
            }
            arr.into_unknown()
        }
        Value::Object(map) => {
            let mut obj = env.create_object()?;
            for (key, item) in map {
                obj.set_named_property(key, value_to_js(env, item)?)?;
            }
            obj.into_unknown()
        }
    })
}