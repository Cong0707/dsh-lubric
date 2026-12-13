//! JSONL 后端：每个会话一个 zstd 帧序列文件。
//!
//! 读路径一次完成「读文件 → 扫帧 → 并行解压 → 切行」，返回每行结束偏移与明文。
//! JSONL 文件里的每一行本身就是完整事件，不需要额外拼装。

use crate::{decode_frames_parallel, line_ends, scan_frames};
use zefiro::Decoder;
use napi::bindgen_prelude::Buffer;
use napi::Result;
use napi_derive::napi;
use std::fs;

/// JSONL 全量读取的结果：偏移表与明文分开返回，调用方据此逐行解析。
#[napi(object)]
pub struct JsonlEvents {
  /// 每行结束偏移（u32 小端序列）。
  pub ends: Buffer,
  /// 拼接后的 UTF-8 明文。
  pub text: Buffer,
}

/// 读出一个 JSONL 会话的完整内容。
///
/// 末尾不完整的帧（崩溃留下的撕裂尾）会被截掉，调用方应据此重建写句柄。
/// @param path 会话日志路径
/// @returns 偏移表与明文
pub fn read_events(path: &str) -> Result<crate::store::Events> {
  let bytes = fs::read(path).map_err(|e| napi::Error::from_reason(format!("读文件失败: {e}")))?;
  if bytes.is_empty() {
    return Err(napi::Error::from_reason("会话日志为空".to_string()));
  }
  let (frames, _torn) = scan_frames(&bytes)?;
  if frames.is_empty() {
    return Err(napi::Error::from_reason("会话日志没有完整帧".to_string()));
  }
  // 撕裂尾不参与读取：物理上不完整，逻辑上尚未提交。
  let plain = decode_frames_parallel(&bytes, &frames)?;
  let ends = line_ends(&plain);
  Ok(crate::store::Events { ends, text: Buffer::from(plain) })
}
/// 一个 JSONL 会话的文件信息：完整帧覆盖的字节数与行数。
///
/// 写路径需要知道从哪里继续追加，读路径需要知道窗口落在哪个帧里。
#[napi(object)]
pub struct JsonlFileInfo {
  /// 完整帧覆盖到的字节位置（撕裂尾从这里开始）。
  pub complete_bytes: u32,
  /// 完整帧的帧数。
  pub frame_count: u32,
}

/// 扫描一个 JSONL 会话的文件结构，不解压。
/// @param path 会话日志路径
/// @returns 完整部分的字节长度与帧数
#[napi]
pub fn jsonl_scan_file(path: String) -> Result<JsonlFileInfo> {
  let bytes = fs::read(&path).map_err(|e| napi::Error::from_reason(format!("读文件失败: {e}")))?;
  let (frames, torn) = scan_frames(&bytes)?;
  let complete = match torn {
    Some(start) => start,
    None => bytes.len() as u32,
  };
  Ok(JsonlFileInfo { complete_bytes: complete, frame_count: frames.len() as u32 })
}

/// 追加一批事件到 JSONL 会话。
///
/// 一个批次写成一个独立帧：帧是 zstd 的独立解码单元，追加即新建，
/// 不必回填最后一帧。写入前先截掉崩溃留下的撕裂尾，写完 fsync。
/// 每行必须是完整事件 JSON，末尾有无换行都可以。
/// @param path 会话日志路径
/// @param lines 事件 JSON 行（以 \n 分隔）
/// @returns 写入的事件条数
pub fn append_events(path: &str, lines: &[u8]) -> Result<u32> {
  use std::fs::OpenOptions;
  use std::io::{Read, Seek, SeekFrom, Write};
  let mut file = OpenOptions::new()
    .read(true)
    .write(true)
    .open(path)
    .map_err(|e| napi::Error::from_reason(format!("打开会话日志失败: {e}")))?;
  let mut existing = Vec::new();
  file.read_to_end(&mut existing)
    .map_err(|e| napi::Error::from_reason(format!("读取会话日志失败: {e}")))?;
  let (_frames, torn) = scan_frames(&existing)?;
  // 撕裂帧里已经解出的事件必须先补写，否则它们会随截断永久丢失。
  let recovered = match torn {
    Some(start) => {
      let mut decoder = Decoder::new();
      decoder.set_threads(1);
      let input = &existing[start as usize..];
      let mut out: Vec<u8> = Vec::new();
      let mut buf = vec![0u8; 1 << 20];
      let mut ip = 0usize;
      loop {
        let progress = match decoder.decompress_stream(&input[ip..], &mut buf) {
          Ok(progress) => progress,
          Err(_) => break,
        };
        let written = progress.written();
        if written > 0 { out.extend_from_slice(&buf[..written]); }
        ip += progress.consumed();
        if progress.frame_done() || (ip >= input.len() && written == 0) { break; }
      }
      // 只保留到最后一个换行：最后一行是崩溃时写了一半的残行。
      match out.iter().rposition(|b| *b == b'\n') {
        Some(pos) => { out.truncate(pos + 1); out }
        None => Vec::new(),
      }
    }
    None => Vec::new(),
  };
  if let Some(start) = torn {
    file.set_len(start as u64)
      .map_err(|e| napi::Error::from_reason(format!("截断撕裂尾失败: {e}")))?;
    file.seek(SeekFrom::Start(start as u64))
      .map_err(|e| napi::Error::from_reason(format!("定位写入位置失败: {e}")))?;
  } else {
    file.seek(SeekFrom::Start(existing.len() as u64))
      .map_err(|e| napi::Error::from_reason(format!("定位写入位置失败: {e}")))?;
  }
  // 一帧之内：先补写恢复出的事件，再接新批次，保持顺序。
  let mut plain: Vec<u8> = Vec::with_capacity(recovered.len() + lines.len() + 64);
  let mut count = 0u32;
  plain.extend_from_slice(&recovered);
  for line in lines.split(|b| *b == b'\n') {
    let line = line.trim_ascii();
    if line.is_empty() { continue; }
    plain.extend_from_slice(line);
    plain.push(b'\n');
    count += 1;
  }
  if plain.is_empty() { return Ok(0); }
  let frame = zstd::bulk::compress(&plain, 3)
    .map_err(|e| napi::Error::from_reason(format!("压缩失败: {e}")))?;
  file.write_all(&frame)
    .map_err(|e| napi::Error::from_reason(format!("追加帧失败: {e}")))?;
  file.sync_all()
    .map_err(|e| napi::Error::from_reason(format!("fsync 失败: {e}")))?;
  Ok(count)
}
/// 从崩溃留下的撕裂帧里恢复完整事件。
///
/// 流式解码允许输入在帧内结束：能解出多少就解出多少，最后半行丢弃。
/// 返回的事件必须原样补写回日志（写路径的恢复语义依赖它）。
/// @param path 会话日志路径
/// @returns 恢复出的完整行；没有撕裂帧时为空
#[napi]
pub fn jsonl_recover_torn_events(path: String) -> Result<crate::store::Events> {
  let empty = || crate::store::Events { ends: Buffer::from(Vec::new()), text: Buffer::from(Vec::new()) };
  let bytes = fs::read(&path).map_err(|e| napi::Error::from_reason(format!("读文件失败: {e}")))?;
  let (_frames, torn) = scan_frames(&bytes)?;
  let start = match torn {
    Some(start) => start as usize,
    None => return Ok(empty()),
  };
  let input = &bytes[start..];
  if input.is_empty() { return Ok(empty()); }
  let mut decoder = Decoder::new();
  decoder.set_threads(1);
  let mut out: Vec<u8> = Vec::new();
  let mut buf = vec![0u8; 1 << 20];
  let mut ip = 0usize;
  loop {
    let progress = match decoder.decompress_stream(&input[ip..], &mut buf) {
      Ok(progress) => progress,
      // 撕裂帧本身不保证能解完：已经解出的部分仍然有效。
      Err(_) => break,
    };
    let written = progress.written();
    if written > 0 { out.extend_from_slice(&buf[..written]); }
    ip += progress.consumed();
    if progress.frame_done() { break; }
    if ip >= input.len() && written == 0 { break; }
  }
  // 最后一行可能不完整（崩溃发生在行中间），丢弃。
  let complete = match out.iter().rposition(|b| *b == b'\n') {
    Some(pos) => pos + 1,
    None => return Ok(empty()),
  };
  out.truncate(complete);
  let ends = line_ends(&out);
  Ok(crate::store::Events { ends, text: Buffer::from(out) })
}

/// 扫描一个存储根目录下的所有 JSONL 会话，读出各自的 header。
///
/// 遍历与头部解压都在原生侧：目录结构是 `<root>/<project>/session-<id>/session.v4.jsonl.zstd`。
/// 只解压首帧，不读正文——列表操作不应付全量读取的钱。
/// @param root 会话根目录
/// @returns 每行一个 `{path, header}` JSON
pub fn scan_directory_bytes(root: &str) -> Result<Vec<u8>> {
  use std::path::Path;
  let root_path = Path::new(root);
  let mut out: Vec<u8> = Vec::new();
  let projects = match std::fs::read_dir(root_path) {
    Ok(entries) => entries,
    Err(_) => return Ok(out),
  };
  let mut session_dirs: Vec<std::path::PathBuf> = Vec::new();
  for project in projects.flatten() {
    let project_path = project.path();
    if !project_path.is_dir() { continue; }
    let Ok(entries) = std::fs::read_dir(&project_path) else { continue };
    for entry in entries.flatten() {
      let path = entry.path();
      if !path.is_dir() { continue; }
      let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
      if name.starts_with('.') { continue; }
      session_dirs.push(path);
    }
  }
  let mut heads: Vec<(String, serde_json::Value)> = Vec::new();
  for dir in session_dirs {
    let candidates = [
      dir.join("session.v4.jsonl.zstd"),
      dir.join("session.v5.jsonl.zstd"),
    ];
    let log = candidates.iter().find(|p| p.exists());
    let Some(log) = log else { continue };
    let Some((_a, _b, text)) = crate::read_head(log.to_str().unwrap_or_default()) else { continue };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else { continue };
    heads.push((log.to_string_lossy().to_string(), value));
  }
  heads.sort_by(|left, right| {
    let la = left.1.get("createdAt").and_then(|v| v.as_f64()).unwrap_or(0.0);
    let ra = right.1.get("createdAt").and_then(|v| v.as_f64()).unwrap_or(0.0);
    ra.partial_cmp(&la).unwrap_or(std::cmp::Ordering::Equal)
  });
  for (path, header) in heads {
    let record = serde_json::json!({ "path": path, "header": header });
    out.extend_from_slice(record.to_string().as_bytes());
    out.push(b'\n');
  }
  Ok(out)
}
/// 读一个 JSONL 会话的 header。
/// @param path 会话日志路径
/// @returns header JSON；文件不存在或头部不可解时返回 null
pub fn stat_session(path: &str) -> Result<Option<String>> {
  if !std::path::Path::new(path).exists() {
    return Ok(None);
  }
  match crate::read_head(path) {
    Some((_size, _mtime, text)) => Ok(Some(text)),
    None => Ok(None),
  }
}

/// 读一个 JSONL 会话的窗口。
///
/// 行号必须基于整份日志：帧边界与行号无关，只解压命中帧会让行号错位。
/// 当前实现是「并行解压全部帧后按行号切窗口」，正确性优先；
/// 后续可以按帧索引优化成只解压命中帧。
/// @param path 会话日志路径
/// @param offset 起始事件序号（0 = 第一条事件，header 不算）
/// @param length 最多取多少条；负数表示到末尾
/// @returns 窗口内的完整事件
pub fn read_window(path: &str, offset: i64, length: i64) -> Result<crate::store::Events> {
  let bytes = fs::read(path).map_err(|e| napi::Error::from_reason(format!("读文件失败: {e}")))?;
  let (frames, _torn) = scan_frames(&bytes)?;
  if frames.is_empty() {
    return Err(napi::Error::from_reason("会话日志没有完整帧".to_string()));
  }
  let plain = decode_frames_parallel(&bytes, &frames)?;
  let all_ends = line_ends(&plain);
  let line_count = all_ends.len() / 4;
  // 事件 i 对应日志第 i+1 行（第 0 行是 header）。
  let from = ((offset.max(0) as usize) + 1).min(line_count);
  let to = if length < 0 { line_count } else { (from + length as usize).min(line_count) };
  if from >= to {
    return Ok(crate::store::Events { ends: Buffer::from(Vec::new()), text: Buffer::from(Vec::new()) });
  }
  let table = all_ends.as_ref();
  let read_end = |i: usize| u32::from_le_bytes([table[i * 4], table[i * 4 + 1], table[i * 4 + 2], table[i * 4 + 3]]) as usize;
  let start_byte = if from == 0 { 0 } else { read_end(from - 1) + 1 };
  let end_byte = read_end(to - 1) + 1;
  let window = &plain[start_byte..end_byte];
  let ends = line_ends(window);
  Ok(crate::store::Events { ends, text: Buffer::from(window.to_vec()) })
}
