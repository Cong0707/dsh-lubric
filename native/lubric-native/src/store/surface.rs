//! Surface 校验的原生复刻。
//!
//! 对应 `dsh-session-store` 的 `validateSessionLog`：结构校验 + surface 折叠。
//! 语义必须与 JS 版本逐条一致——任何放宽都意味着坏数据可能静默通过。
//!
//! 性能设计：payload 一律先以字节形态读入，不做无差别 JSON 解析。
//! 只有 image/offload 及其引用的消息需要内容，其余事件（assistant/message、
//! tool/call、step/* 等）的 payload 全程不解析。SIMD 解析器用于少量必要的解码。

use napi::Result;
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

/// 解码一行事件的 payload（仅在被真正需要时调用）。
fn decode_payload(row: &EventRow) -> Result<Value> {
    let bytes = match row.codec {
        0 => row.data.clone(),
        1 => zstd::bulk::decompress(&row.data, 1 << 26)
            .map_err(|e| err(format!("payload 解压失败: {e}")))?,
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
#[napi]
pub fn validate_surface(db_path: String, session_id: String) -> Result<u32> {
    let conn = Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
    let mut seg = conn
        .prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
        .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
    let segments: Vec<(i64, i64)> = seg
        .query_map([&session_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| napi::Error::from_reason(format!("seg query: {e}")))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| napi::Error::from_reason(format!("seg read: {e}")))?;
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
    // 阶段四：完整 surface 折叠。payload 已按需准备好，这里不再解析其它事件。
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