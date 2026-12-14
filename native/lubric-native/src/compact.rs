//! JSONL 会话日志的碎帧合并（compact）：评估与重写全部在原生侧完成。
//!
//! 之前这一步在 Node 里用 node:zlib 的同步 zstd 做，评估一个 96MB 的文件主线程会停 2 秒。
//! 现在走 napi AsyncTask，在原生线程上读、解压、重压、校验、原子替换；JS 只负责调度。

use napi::bindgen_prelude::AsyncTask;
use napi::{Env, Result, Task};
use napi_derive::napi;
use serde_json::json;
use std::io::Write;
use zefiro::Decoder;

use crate::{decode_frames_parallel, scan_frames};

const DEFAULT_FRAGILE_EVENTS_PER_FRAME: u32 = 32;
const DEFAULT_MIN_FRAMES: u32 = 64;
const DEFAULT_PER_FRAME: u32 = 128;

fn err(msg: impl Into<String>) -> napi::Error {
  napi::Error::from_reason(msg.into())
}

fn split_nonempty_lines(plain: &[u8]) -> Vec<&[u8]> {
  let mut out: Vec<&[u8]> = Vec::new();
  let mut start = 0usize;
  for i in memchr::memchr_iter(b'\n', plain) {
    if i > start {
      out.push(&plain[start..i]);
    }
    start = i + 1;
  }
  if start < plain.len() {
    out.push(&plain[start..]);
  }
  out
}

fn compress_frame(plain: &[u8]) -> Result<Vec<u8>> {
  let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).map_err(|e| err(format!("zstd init: {e}")))?;
  encoder.include_checksum(true).map_err(|e| err(format!("zstd checksum: {e}")))?;
  encoder.write_all(plain).map_err(|e| err(format!("zstd write: {e}")))?;
  encoder.finish().map_err(|e| err(format!("zstd finish: {e}")))
}

fn assess_impl(path: &str, fragile: u32, min_frames: u32) -> Result<String> {
  let bytes = std::fs::read(path).map_err(|e| err(format!("read: {e}")))?;
  let size = bytes.len() as f64;
  let (frames, torn) = scan_frames(&bytes)?;
  let frames_len = frames.len();
  if torn.is_some() {
    return Ok(json!({
      "worth": false, "frames": frames_len, "compressedBytes": size, "reason": "有撕裂尾，交给原版恢复"
    }).to_string());
  }
  if frames_len < min_frames as usize {
    return Ok(json!({
      "worth": false, "frames": frames_len, "compressedBytes": size, "reason": "帧数太少"
    }).to_string());
  }
  let sample = frames_len.min(64);
  let mut events = 0usize;
  let mut decoder = Decoder::new();
  decoder.set_threads(1);
  let mut tmp: Vec<u8> = Vec::new();
  for i in 0..sample {
    let idx = (i * (frames_len - 1)) / std::cmp::max(1, sample - 1);
    let f = frames[idx];
    tmp.clear();
    decoder
      .decompress_into_vec(&bytes[f.start as usize..f.end as usize], &mut tmp)
      .map_err(|e| err(format!("zstd frame {i}: {e:?}")))?;
    events += split_nonempty_lines(&tmp).len();
  }
  let per_frame = events as f64 / sample as f64;
  let worth = per_frame < fragile as f64;
  let reason = if worth {
    format!("平均 {:.1} 事件/帧，碎帧严重", per_frame)
  } else {
    format!("平均 {:.1} 事件/帧，无需合并", per_frame)
  };
  Ok(json!({
    "worth": worth, "frames": frames_len, "compressedBytes": size, "reason": reason
  }).to_string())
}

fn verify_rewrite(path: &str, expected: &[&[u8]]) -> std::result::Result<(), String> {
  let bytes = std::fs::read(path).map_err(|e| format!("读不回：{e}"))?;
  let (frames, torn) = scan_frames(&bytes).map_err(|e| format!("帧结构损坏：{e}"))?;
  if torn.is_some() {
    return Err("出现撕裂尾".to_string());
  }
  let plain = decode_frames_parallel(&bytes, &frames).map_err(|e| format!("{e}"))?;
  let got = split_nonempty_lines(&plain);
  if got.len() != expected.len() {
    return Err(format!("行数不一致：{} != {}", got.len(), expected.len()));
  }
  for (i, line) in got.iter().enumerate() {
    if *line != expected[i] {
      return Err(format!("第 {i} 行内容不一致"));
    }
  }
  Ok(())
}

fn compact_impl(path: &str, per_frame: u32, verify: bool) -> Result<String> {
  let per_frame = if per_frame == 0 { DEFAULT_PER_FRAME } else { per_frame } as usize;
  let source = std::fs::read(path).map_err(|e| err(format!("read: {e}")))?;
  let bytes_before = source.len();
  let (frames, torn) = scan_frames(&source)?;
  let frames_before = frames.len();
  if torn.is_some() {
    return Ok(json!({
      "compacted": false, "reason": "有撕裂尾，不处理",
      "framesBefore": frames_before, "framesAfter": frames_before,
      "bytesBefore": bytes_before, "bytesAfter": bytes_before
    }).to_string());
  }
  let plain = decode_frames_parallel(&source, &frames)?;
  let lines = split_nonempty_lines(&plain);
  if lines.len() < 2 {
    return Ok(json!({
      "compacted": false, "reason": "没有事件",
      "framesBefore": frames_before, "framesAfter": frames_before,
      "bytesBefore": bytes_before, "bytesAfter": bytes_before
    }).to_string());
  }
  let header = lines[0];
  let events = &lines[1..];
  let mut merged_frames: Vec<Vec<u8>> = Vec::new();
  let mut header_plain = Vec::with_capacity(header.len() + 1);
  header_plain.extend_from_slice(header);
  header_plain.push(b'\n');
  merged_frames.push(compress_frame(&header_plain)?);
  for chunk in events.chunks(per_frame) {
    let mut buf: Vec<u8> = Vec::new();
    for line in chunk {
      buf.extend_from_slice(line);
      buf.push(b'\n');
    }
    merged_frames.push(compress_frame(&buf)?);
  }
  let frames_after = merged_frames.len();
  if frames_after >= frames_before {
    return Ok(json!({
      "compacted": false, "reason": "合并后帧数未减少",
      "framesBefore": frames_before, "framesAfter": frames_after,
      "bytesBefore": bytes_before, "bytesAfter": bytes_before
    }).to_string());
  }
  let mut merged: Vec<u8> = Vec::with_capacity(merged_frames.iter().map(|f| f.len()).sum());
  for f in &merged_frames {
    merged.extend_from_slice(f);
  }
  let tmp = format!("{path}.lubric-tmp-{}", std::process::id());
  let written = (|| -> std::io::Result<()> {
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&merged)?;
    f.sync_all()?;
    Ok(())
  })();
  if let Err(e) = written {
    let _ = std::fs::remove_file(&tmp);
    return Err(err(format!("write tmp: {e}")));
  }
  if verify {
    if let Err(reason) = verify_rewrite(&tmp, &lines) {
      let _ = std::fs::remove_file(&tmp);
      return Ok(json!({
        "compacted": false, "reason": format!("校验失败：{reason}"),
        "framesBefore": frames_before, "framesAfter": frames_after,
        "bytesBefore": bytes_before, "bytesAfter": merged.len()
      }).to_string());
    }
  }
  if let Err(e) = std::fs::rename(&tmp, path) {
    let _ = std::fs::remove_file(&tmp);
    return Err(err(format!("rename: {e}")));
  }
  Ok(json!({
    "compacted": true, "reason": "已合并",
    "framesBefore": frames_before, "framesAfter": frames_after,
    "bytesBefore": bytes_before, "bytesAfter": merged.len()
  }).to_string())
}

pub struct AssessTask {
  path: String,
  fragile: u32,
  min_frames: u32,
}

impl Task for AssessTask {
  type Output = String;
  type JsValue = String;
  fn compute(&mut self) -> Result<Self::Output> {
    assess_impl(&self.path, self.fragile, self.min_frames)
  }
  fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
    Ok(output)
  }
}

/// 评估一个 JSONL 会话文件是否值得合并（原生线程执行，不占主线程）。
#[napi]
pub fn jsonl_assess_async(
  path: String,
  fragile_events_per_frame: Option<u32>,
  min_frames: Option<u32>,
) -> AsyncTask<AssessTask> {
  AsyncTask::new(AssessTask {
    path,
    fragile: fragile_events_per_frame.unwrap_or(DEFAULT_FRAGILE_EVENTS_PER_FRAME),
    min_frames: min_frames.unwrap_or(DEFAULT_MIN_FRAMES),
  })
}

pub struct CompactTask {
  path: String,
  per_frame: u32,
  verify: bool,
}

impl Task for CompactTask {
  type Output = String;
  type JsValue = String;
  fn compute(&mut self) -> Result<Self::Output> {
    compact_impl(&self.path, self.per_frame, self.verify)
  }
  fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
    Ok(output)
  }
}

/// 合并一个 JSONL 会话文件（原生线程执行：读、解压、重压、校验、原子替换）。
#[napi]
pub fn jsonl_compact_async(
  path: String,
  per_frame: Option<u32>,
  verify: Option<bool>,
) -> AsyncTask<CompactTask> {
  AsyncTask::new(CompactTask {
    path,
    per_frame: per_frame.unwrap_or(DEFAULT_PER_FRAME),
    verify: verify.unwrap_or(true),
  })
}