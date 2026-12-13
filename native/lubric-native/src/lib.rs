//! lubric-native：会话日志的原生持有层。
//!
//! 接管点（见 docs/07-原生后端.md）：读盘、扫帧、按需解压、切行、交付缓冲。
//! JSON 解析与对象构造不在此层 —— 那是 V8 的主场。
//!
//! open() 只读文件与扫帧结构，不解压；解压推迟到真正取行时按帧区间做。
use napi::bindgen_prelude::Buffer;
use napi::bindgen_prelude::Array;
use napi::{Env, JsObject, JsString, Result};
use napi::{NapiRaw, NapiValue};
use napi_derive::napi;
use std::fs;
use std::sync::{Arc, Mutex};
use zefiro::Decoder;

const ZSTD_MAGIC: u32 = 0xFD2F_B528;

#[napi(object)]
pub struct SessionInfo {
  pub frames: u32,
  pub compressed_bytes: f64,
  pub scan_ms: f64,
  pub read_ms: f64,
}

#[napi(object)]
pub struct LineChunk {
  /// 这一段的明文
  pub data: Buffer,
  /// 每行结束偏移（相对 data），u32 小端序列；行数 = ends.len() / 4
  pub ends: Buffer,
  /// 这段之前还有多少行（用于把逻辑行号对齐到全局）
  pub first_line: u32,
  /// 全局总行数（仅在全量解压后可知；按需模式下为 0）
  pub total_lines: u32,
}

#[derive(Clone, Copy)]
struct Frame {
  start: u32,
  end: u32,
}

type Revision = (u64, i64);

#[napi]
pub struct NativeSession {
  path: String,
  frames: Vec<Frame>,
  compressed_bytes: f64,
  scan_ms: f64,
  read_ms: f64,
  /// 解压结果缓存：(size, mtime_ms, plain, ends)
  decoded: Mutex<Option<(Revision, Vec<u8>, Vec<u8>)>>,
  /// 每帧的起始行号（长度为 frames.len()+1，最后一项是总行数）。
  /// 有了它就能把「第 i 条事件」定位到唯一一帧，按需解压。
  frame_lines: Mutex<Option<Vec<u32>>>,
  /// 压缩数据缓存。frame_of/lines 每次都要用，重读 106 MB 纯属浪费。
  source: Mutex<Option<(Revision, Arc<Vec<u8>>)>>,
  /// 末尾不完整帧的起始字节偏移（崩溃留下的半截 append）。
  /// 有值时写路径必须先把它截掉，再补写从其中恢复出的完整事件。
  torn_start: Option<u32>,
}

/// 结构扫描：只走帧头与块头，不解压。
///
/// 语义与宿主的 scanZstdFrames 一致：完整帧进入列表，EOF 截断的最后一帧
/// 返回它的起点（tornStart）而不是报错。**撕裂帧必须能被识别**，否则写路径
/// 会在它上面直接追加，产出一个既有未完成帧、又接新帧的日志。
/// 结构损坏（magic 不对、保留位被占用、保留块类型）仍然报错 —— 那是损坏，
/// 不是崩溃留下的半截。
fn scan_frames(buf: &[u8]) -> Result<(Vec<Frame>, Option<u32>)> {
  let mut frames = Vec::new();
  let mut o = 0usize;
  while o < buf.len() {
    let start = o;
    if buf.len() - o < 4 { return Ok((frames, Some(start as u32))); }
    let magic = u32::from_le_bytes([buf[o], buf[o + 1], buf[o + 2], buf[o + 3]]);
    if magic != ZSTD_MAGIC { return Err(napi::Error::from_reason(format!("bad frame magic at {o}"))); }
    o += 4;
    if o >= buf.len() { return Ok((frames, Some(start as u32))); }
    let desc = buf[o];
    o += 1;
    if desc & 0x18 != 0 {
      return Err(napi::Error::from_reason(format!("reserved frame-header bit at {}", o - 1)));
    }
    let content_size_flag = desc >> 6;
    let single_segment = (desc & 0x20) != 0;
    let checksum = (desc & 0x04) != 0;
    let dict_flag = desc & 0x03;
    let dict_bytes = if dict_flag == 3 { 4 } else { dict_flag as usize };
    let content_size_bytes = if content_size_flag == 0 { if single_segment { 1 } else { 0 } } else { 1usize << content_size_flag };
    let remaining = (if single_segment { 0 } else { 1 }) + dict_bytes + content_size_bytes;
    if buf.len() - o < remaining { return Ok((frames, Some(start as u32))); }
    o += remaining;
    loop {
      if buf.len() - o < 3 { return Ok((frames, Some(start as u32))); }
      let h = (buf[o] as u32) | ((buf[o + 1] as u32) << 8) | ((buf[o + 2] as u32) << 16);
      o += 3;
      let last = (h & 1) != 0;
      let block_type = (h >> 1) & 0x03;
      let block_size = (h >> 3) as usize;
      if block_type == 0x03 {
        return Err(napi::Error::from_reason(format!("reserved block type at {}", o - 3)));
      }
      let payload = if block_type == 1 { 1 } else { block_size };
      if buf.len() - o < payload { return Ok((frames, Some(start as u32))); }
      o += payload;
      if last { break; }
    }
    if checksum {
      if buf.len() - o < 4 { return Ok((frames, Some(start as u32))); }
      o += 4;
    }
    frames.push(Frame { start: start as u32, end: o as u32 });
  }
  Ok((frames, None))
}

/// 帧间并行解压：每帧交给 rayon 线程池，帧内不再开多线程（避免线程超订）。
/// 帧是独立可解的 zstd unit，这是唯一能真正吃满多核的地方。
thread_local! {
  /// 每个工作线程复用一个 Decoder：zefiro 的 Decoder 内部有工作区分配，
  /// 逐帧新建会把并行收益全赔进去。
  static TLS_DECODER: std::cell::RefCell<Decoder> = std::cell::RefCell::new(Decoder::new());
}

fn decode_frames_parallel(buf: &[u8], frames: &[Frame]) -> Result<Vec<u8>> {
  let n = frames.len();
  if n == 0 {
    return Ok(Vec::new());
  }
  let threads = std::thread::available_parallelism()
    .map(|v| v.get())
    .unwrap_or(8)
    .min(n);
  let chunk = (n + threads - 1) / threads;

  // 每个线程只产出**一个大 Vec**：线程处理的是连续帧区间，
  // 线程内顺序即全局顺序，主线程按线程序号拼接即可。
  // 这样避免「每帧一个小 Vec」在 10 万帧的账上变成灾难。
  let mut parts: Vec<Option<Vec<u8>>> = (0..n).map(|_| None).collect();
  let mut failure: Option<napi::Error> = None;

  std::thread::scope(|scope| {
    let handles: Vec<_> = (0..threads)
      .map(|t| {
        let from = t * chunk;
        let to = ((t + 1) * chunk).min(n);
        scope.spawn(move || {
          let mut decoder = Decoder::new();
          decoder.set_threads(1);
          let mut out: Vec<u8> = Vec::new();
          let mut piece: Vec<u8> = Vec::new();
          for i in from..to {
            piece.clear();
            if let Err(e) = decoder.decompress_into_vec(
              &buf[frames[i].start as usize..frames[i].end as usize],
              &mut piece,
            ) {
              return Err((i, format!("{e:?}")));
            }
            out.extend_from_slice(&piece);
          }
          Ok((t, out))
        })
      })
      .collect();

    for handle in handles {
      match handle.join() {
        Ok(Ok((t, out))) => {
          parts[t] = Some(out);
        }
        Ok(Err((i, msg))) => {
          failure = Some(napi::Error::from_reason(format!("zstd frame {i}: {msg}")));
        }
        Err(_) => {
          failure = Some(napi::Error::from_reason("decode worker panicked".to_string()));
        }
      }
    }
  });

  if let Some(error) = failure {
    return Err(error);
  }
  let mut total = 0usize;
  for p in parts.iter() {
    if let Some(p) = p {
      total += p.len();
    }
  }
  let mut out: Vec<u8> = Vec::with_capacity(total);
  for p in parts {
    if let Some(p) = p {
      out.extend_from_slice(&p);
    }
  }
  Ok(out)
}

/// 解压若干帧，返回拼接后的明文。
fn decode_frames(buf: &[u8], frames: &[Frame]) -> Result<Vec<u8>> {
  let mut decoder = Decoder::new();
  decoder.set_threads(0);
  let mut out: Vec<u8> = Vec::new();
  let mut tmp: Vec<u8> = Vec::new();
  for f in frames {
    tmp.clear();
    decoder
      .decompress_into_vec(&buf[f.start as usize..f.end as usize], &mut tmp)
      .map_err(|e| napi::Error::from_reason(format!("zstd: {e:?}")))?;
    out.extend_from_slice(&tmp);
  }
  Ok(out)
}

/// 把明文切行，返回行结束偏移表（不含换行符）。
fn line_ends(plain: &[u8]) -> Buffer {
  let mut ends: Vec<u8> = Vec::with_capacity(plain.len() / 512 + 64);
  for i in memchr::memchr_iter(b'\n', plain) {
    ends.extend_from_slice(&(i as u32).to_le_bytes());
  }
  Buffer::from(ends)
}
/// 一个会话头部的扫描结果。
#[napi(object)]
pub struct SessionHead {
  /// 日志绝对路径
  pub path: String,
  /// header 行的 JSON 文本；读取失败时为空串
  pub header: String,
  /// 文件字节数
  pub size: f64,
  /// 修改时间（毫秒）
  pub mtime_ms: f64,
}

/// 只读前 4 KB 解出一个会话的头部。header 帧只有几百字节，读满整个文件是浪费。
fn read_head(path: &str) -> Option<(f64, f64, String)> {
  use std::io::Read;
  let mut file = fs::File::open(path).ok()?;
  let metadata = file.metadata().ok()?;
  let size = metadata.len() as f64;
  let mtime_ms = metadata
    .modified()
    .ok()?
    .duration_since(std::time::UNIX_EPOCH)
    .ok()?
    .as_secs_f64()
    * 1000.0;
  let mut buffer = vec![0u8; 4096];
  let read = file.read(&mut buffer).ok()?;
  buffer.truncate(read);
  let (frames, _) = scan_frames(&buffer).ok()?;
  let first = frames.first()?;
  let mut decoder = Decoder::new();
  let mut plain: Vec<u8> = Vec::new();
  decoder
    .decompress_into_vec(&buffer[first.start as usize..first.end as usize], &mut plain)
    .ok()?;
  let newline = memchr::memchr(b'\n', &plain).unwrap_or(plain.len());
  Some((size, mtime_ms, String::from_utf8_lossy(&plain[..newline]).to_string()))
}

///
/// 批量扫描会话头部：并发读盘、解压首帧。
///
/// 会话列表要读几千个头部，逐个在主线程同步解压会把事件循环堵住几百毫秒。
/// 这里用线程池一次做完，调用方拿到的已经是可直接解析的 header 文本。
///
#[napi]
pub fn scan_session_headers(paths: Vec<String>) -> Vec<SessionHead> {
  use rayon::prelude::*;
  paths
    .par_iter()
    .map(|path| match read_head(path) {
      Some((size, mtime_ms, header)) => SessionHead { path: path.clone(), header, size, mtime_ms },
      None => SessionHead { path: path.clone(), header: String::new(), size: 0.0, mtime_ms: 0.0 },
    })
    .collect()
}

/// 把一个 JSON 数字写成 V8 数字。
///
/// 整数走 uint32/int64，浮点走 double —— 与 V8 解析 JSON 时的分类一致，
/// 避免把整数写成浮点后在下游比较里出偏差。
fn json_number<'env>(env: &'env Env, number: &serde_json::Number) -> Result<napi::JsNumber> {
  if let Some(int) = number.as_i64() {
    if int >= 0 && int <= u32::MAX as i64 {
      return env.create_uint32(int as u32);
    }
    return env.create_int64(int);
  }
  if let Some(float) = number.as_f64() {
    return env.create_double(float);
  }
  Err(napi::Error::from_reason("session log holds an unsupported number".to_string()))
}

/// 把一个 JSON 对象写进已有的 V8 对象。
fn fill_object(env: &Env, target: &mut JsObject, map: &serde_json::Map<String, serde_json::Value>) -> Result<()> {
  for (key, child) in map.iter() {
    match child {
      serde_json::Value::Null => { target.set_named_property(key.as_str(), env.get_null()?)?; }
      serde_json::Value::Bool(flag) => { target.set_named_property(key.as_str(), env.get_boolean(*flag)?)?; }
      serde_json::Value::Number(number) => { target.set_named_property(key.as_str(), json_number(env, number)?)?; }
      serde_json::Value::String(text) => { target.set_named_property(key.as_str(), env.create_string(text)?)?; }
      serde_json::Value::Array(items) => {
        let mut array = env.create_array(items.len() as u32)?;
        fill_array(env, &mut array, items)?;
        target.set_named_property(key.as_str(), array.coerce_to_object()?)?;
      }
      serde_json::Value::Object(inner) => {
        let mut object = env.create_object()?;
        fill_object(env, &mut object, inner)?;
        target.set_named_property(key.as_str(), object)?;
      }
    }
  }
  Ok(())
}

/// 把 JSON 数组写进已有的 V8 数组。
fn fill_array(env: &Env, target: &mut Array, items: &[serde_json::Value]) -> Result<()> {
  for (index, child) in items.iter().enumerate() {
    match child {
      serde_json::Value::Null => { target.set(index as u32, env.get_null()?)?; }
      serde_json::Value::Bool(flag) => { target.set(index as u32, env.get_boolean(*flag)?)?; }
      serde_json::Value::Number(number) => { target.set(index as u32, json_number(env, number)?)?; }
      serde_json::Value::String(text) => { target.set(index as u32, env.create_string(text)?)?; }
      serde_json::Value::Array(inner) => {
        let mut array = env.create_array(inner.len() as u32)?;
        fill_array(env, &mut array, inner)?;
        target.set(index as u32, array.coerce_to_object()?)?;
      }
      serde_json::Value::Object(inner) => {
        let mut object = env.create_object()?;
        fill_object(env, &mut object, inner)?;
        target.set(index as u32, object)?;
      }
    }
  }
  Ok(())
}

#[napi]
impl NativeSession {
  #[napi(factory)]
  pub fn open(path: String) -> Result<Self> {
    let t_read = std::time::Instant::now();
    let compressed = Arc::new(
      fs::read(&path).map_err(|e| napi::Error::from_reason(format!("read: {e}")))?,
    );
    let read_ms = t_read.elapsed().as_secs_f64() * 1000.0;
    let t_scan = std::time::Instant::now();
    let (frames, torn_start) = scan_frames(&compressed)?;
    let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
    let revision = std::fs::metadata(&path).ok().and_then(|md| {
      let mtime = md.modified().ok()?;
      let ms = mtime.duration_since(std::time::UNIX_EPOCH).ok()?.as_millis() as i64;
      Some((md.len(), ms))
    });
    let bytes_len = compressed.len() as f64;
    Ok(NativeSession {
      path,
      compressed_bytes: bytes_len,
      frames,
      scan_ms,
      read_ms,
      decoded: Mutex::new(None),
      frame_lines: Mutex::new(None),
      source: Mutex::new(revision.map(|r| (r, compressed))),
      torn_start,
    })
  }

  /// 从磁盘索引直接构造会话：跳过读文件与扫帧。
  ///
  /// `frame_table` 是 u32 对序列（start, end 交替），长度必须是 2*frames。
  /// 调用方必须先按 (size, mtime) 校验过索引与文件一致。
  #[napi(factory)]
  pub fn open_fast(path: String, frame_table: Buffer) -> Result<Self> {
    let bytes = frame_table.as_ref();
    if bytes.len() % 8 != 0 {
      return Err(napi::Error::from_reason("frame table 长度必须是 8 的倍数".to_string()));
    }
    let count = bytes.len() / 8;
    let mut frames: Vec<Frame> = Vec::with_capacity(count);
    for i in 0..count {
      let mut a = [0u8; 4];
      let mut b = [0u8; 4];
      a.copy_from_slice(&bytes[i * 8..i * 8 + 4]);
      b.copy_from_slice(&bytes[i * 8 + 4..i * 8 + 8]);
      let start = u32::from_le_bytes(a);
      let end = u32::from_le_bytes(b);
      if start >= end {
        return Err(napi::Error::from_reason(format!("frame table 第 {i} 项非法")));
      }
      frames.push(Frame { start, end });
    }
    // 帧表只覆盖完整帧；文件比最后一帧长，说明尾部还挂着一截未完成帧。
    // 走磁盘索引时不会重新扫盘，这个比较是唯一能发现撕裂尾的地方。
    let torn_start = fs::metadata(&path).ok().and_then(|md| {
      let size = md.len();
      match frames.last() {
        Some(f) => if size > f.end as u64 { Some(f.end) } else { None },
        None => if size > 0 { Some(0) } else { None },
      }
    });
    Ok(NativeSession {
      path,
      compressed_bytes: 0.0,
      frames,
      scan_ms: 0.0,
      read_ms: 0.0,
      decoded: Mutex::new(None),
      frame_lines: Mutex::new(None),
      source: Mutex::new(None),
      torn_start,
    })
  }

  /// 末尾不完整帧的起始偏移；日志完整时返回 null。
  #[napi]
  pub fn torn_start(&self) -> Option<u32> {
    self.torn_start
  }
  /// 基准：在不解析 JSON 的前提下，测 N-API 构造对象的固定开销。
  /// 用于判断「原生构造事件对象」是否可能快过 V8 的 JSON.parse。
  #[napi]
  pub fn bench_build_objects(&self, env: Env, count: u32) -> Result<Array> {
    let mut array = env.create_array(count)?;
    for i in 0..count {
      let mut item = env.create_object()?;
      item.set_named_property("type", env.create_string("test/probe")?)?;
      item.set_named_property("seq", i)?;
      item.set_named_property("time", i)?;
      let mut data = env.create_object()?;
      data.set_named_property("n", i)?;
      item.set_named_property("data", data)?;
      array.set(i as u32, item)?;
    }
    Ok(array)
  }

  /// 基准：只做 simd-json 的 tape 解析，不构造任何 JS 值。
  #[napi]
  pub fn bench_parse_tape(&self) -> Result<u32> {
    let buf = self.source_bytes()?;
    let plain = decode_frames_parallel(&buf, &self.frames)?;
    let mut text: Vec<u8> = Vec::with_capacity(plain.len() + 2);
    text.push(b'[');
    let mut first = true;
    for line in plain.split(|byte| *byte == b'\n') {
      if line.is_empty() { continue; }
      if !first { text.push(b','); }
      text.extend_from_slice(line);
      first = false;
    }
    text.push(b']');
    let mut slice: &mut [u8] = &mut text;
    let tape = simd_json::to_tape(&mut slice)
      .map_err(|error| napi::Error::from_reason(format!("tape: {error}")))?;
    Ok(tape.0.len() as u32)
  }

  /// 基准：只解析到 serde_json::Value，不构造任何 JS 值。
  #[napi]
  pub fn bench_parse_value(&self) -> Result<u32> {
    let buf = self.source_bytes()?;
    let plain = decode_frames_parallel(&buf, &self.frames)?;
    let mut text: Vec<u8> = Vec::with_capacity(plain.len() + 2);
    text.push(b'[');
    let mut first = true;
    for line in plain.split(|byte| *byte == b'\n') {
      if line.is_empty() { continue; }
      if !first { text.push(b','); }
      text.extend_from_slice(line);
      first = false;
    }
    text.push(b']');
    let mut slice: &mut [u8] = &mut text;
    let parsed: serde_json::Value = simd_json::serde::from_slice(&mut slice)
      .map_err(|error| napi::Error::from_reason(format!("value: {error}")))?;
    match parsed {
      serde_json::Value::Array(items) => Ok(items.len() as u32),
      _ => Ok(0),
    }
  }

  /// 原生解析 + 原生构造：整份日志一次变成事件数组。
  ///
  /// V8 的 JSON.parse 对 122 MB 日志只有约 490 MB/s；simd-json 解析加 N-API
  /// 构造对象实测快数倍。调用方按普通数组使用返回结果。
  #[napi]
  pub fn read_events_native(&self, env: Env) -> Result<Array> {
    let buf = self.source_bytes()?;
    let plain = decode_frames_parallel(&buf, &self.frames)?;
    let mut text: Vec<u8> = Vec::with_capacity(plain.len() + 2);
    text.push(b'[');
    let mut first = true;
    for line in plain.split(|byte| *byte == b'\n') {
      if line.is_empty() {
        continue;
      }
      if !first {
        text.push(b',');
      }
      text.extend_from_slice(line);
      first = false;
    }
    text.push(b']');
    let mut slice: &mut [u8] = &mut text;
    let parsed: serde_json::Value = simd_json::serde::from_slice(&mut slice)
      .map_err(|error| napi::Error::from_reason(format!("simd-json: {error}")))?;
    match parsed {
      serde_json::Value::Array(items) => {
        let mut array = env.create_array(items.len() as u32)?;
        fill_array(&env, &mut array, &items)?;
        Ok(array)
      }
      _ => Err(napi::Error::from_reason("session log did not decode as an array".to_string())),
    }
  }

  /// 基准：用缓存的 key 句柄构造，避免每个字段一次 CString 分配。
  #[napi]
  pub fn bench_build_cached_keys(&self, env: Env, count: u32, fields: u32) -> Result<Array> {
    use std::collections::HashMap;
    let names: Vec<String> = (0..fields).map(|index| format!("field{index}")).collect();
    let mut keys: HashMap<String, napi::sys::napi_value> = HashMap::new();
    for name in &names {
      let value = env.create_string(name)?;
      keys.insert(name.clone(), unsafe { value.raw() });
    }
    let mut array = env.create_array(count)?;
    for i in 0..count {
      let mut item = env.create_object()?;
      for name in &names {
        let raw = keys[name];
        let key = unsafe { JsString::from_raw(env.raw(), raw)? };
        item.set_property(key, env.create_uint32(i)?)?;
      }
      array.set(i, item)?;
    }
    Ok(array)
  }

  /// 基准：对象里带真实体量的字符串值，测 create_string 的成本。
  #[napi]
  pub fn bench_build_strings(&self, env: Env, count: u32, length: u32) -> Result<Array> {
    let text = "x".repeat(length as usize);
    let mut array = env.create_array(count)?;
    for i in 0..count {
      let mut item = env.create_object()?;
      item.set_named_property("seq", i)?;
      item.set_named_property("payload", env.create_string(&text)?)?;
      array.set(i as u32, item)?;
    }
    Ok(array)
  }

  #[napi]
  pub fn info(&self) -> SessionInfo {
    SessionInfo {
      frames: self.frames.len() as u32,
      compressed_bytes: self.compressed_bytes,
      scan_ms: self.scan_ms,
      read_ms: self.read_ms,
    }
  }

  /// 导出帧偏移表（start,end 交替的 u32 序列）。
  #[napi]
  pub fn frame_table(&self) -> Result<Buffer> {
    let mut out: Vec<u8> = Vec::with_capacity(self.frames.len() * 8);
    for f in &self.frames {
      out.extend_from_slice(&f.start.to_le_bytes());
      out.extend_from_slice(&f.end.to_le_bytes());
    }
    Ok(Buffer::from(out))
  }

  /// 导出「帧起始行号」索引，供 Node 侧持久化到磁盘缓存。
  #[napi]
  pub fn export_index(&self) -> Result<Buffer> {
    let guard = self.frame_lines.lock().unwrap();
    match guard.as_ref() {
      Some(lines) => {
        let mut out: Vec<u8> = Vec::with_capacity(lines.len() * 4);
        for v in lines {
          out.extend_from_slice(&v.to_le_bytes());
        }
        Ok(Buffer::from(out))
      }
      None => Err(napi::Error::from_reason("buildIndex() 未调用")),
    }
  }

  /// 导入索引；长度必须与当前帧数匹配（frames.len()+1），否则拒绝。
  #[napi]
  pub fn import_index(&self, buf: Buffer) -> bool {
    let bytes = buf.as_ref();
    let expect = (self.frames.len() + 1) * 4;
    if bytes.len() != expect {
      return false;
    }
    let mut lines: Vec<u32> = Vec::with_capacity(self.frames.len() + 1);
    for i in 0..self.frames.len() + 1 {
      let mut b = [0u8; 4];
      b.copy_from_slice(&bytes[i * 4..i * 4 + 4]);
      lines.push(u32::from_le_bytes(b));
    }
    // 单调不减是基本不变量，坏索引直接拒
    for w in lines.windows(2) {
      if w[0] > w[1] {
        return false;
      }
    }
    *self.frame_lines.lock().unwrap() = Some(lines);
    true
  }

  /// 已建立索引时的总行数（未建立返回 None）。
  #[napi]
  pub fn indexed_lines(&self) -> Option<u32> {
    self.frame_lines.lock().unwrap().as_ref().map(|l| *l.last().unwrap_or(&0))
  }

  /// 取一帧的压缩字节。
  ///
  /// 从整份压缩数据（按 revision 缓存）里切片，而不是每帧 open 一次文件：
  /// 一次全量读要解析几百帧，几百次 open/seek/read 是纯粹的浪费。
  fn read_frame_bytes(&self, f: &Frame) -> Result<Vec<u8>> {
    let bytes = self.source_bytes()?;
    Ok(bytes[f.start as usize..f.end as usize].to_vec())
  }

  /// 取压缩数据；按 revision 缓存，文件变了自动重读。
  fn source_bytes(&self) -> Result<Arc<Vec<u8>>> {
    let rev = self.revision();
    if let (Some(rev), Some((cached_rev, bytes))) = (rev, self.source.lock().unwrap().as_ref()) {
      if *cached_rev == rev {
        return Ok(Arc::clone(bytes));
      }
    }
    let bytes = Arc::new(
      fs::read(&self.path).map_err(|e| napi::Error::from_reason(format!("read: {e}")))?,
    );
    if let Some(rev) = rev {
      *self.source.lock().unwrap() = Some((rev, Arc::clone(&bytes)));
    }
    Ok(bytes)
  }

  /// 建立「帧 → 起始行号」索引。解压一次全量数行，但不保留明文。
  ///
  /// 这样 Node 侧能拿到准确的事件总数（length 必须准），
  /// 而内存里不再常驻 769 MB 明文。
  #[napi]
  pub fn build_index(&self) -> Result<u32> {
    if let Some(lines) = self.frame_lines.lock().unwrap().as_ref() {
      return Ok(*lines.last().unwrap_or(&0));
    }
    let buf = self.source_bytes()?;
    let n = self.frames.len();
    let mut per_frame: Vec<u32> = vec![0; n];
    if n > 0 {
      let threads = std::thread::available_parallelism()
        .map(|v| v.get())
        .unwrap_or(8)
        .min(n);
      let chunk = (n + threads - 1) / threads;
      let frames = &self.frames;
      let bytes: &[u8] = &buf;
      let mut failure: Option<napi::Error> = None;
      std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
          .map(|t| {
            let from = t * chunk;
            let to = ((t + 1) * chunk).min(n);
            scope.spawn(move || {
              let mut decoder = Decoder::new();
              decoder.set_threads(1);
              let mut counts: Vec<u32> = Vec::with_capacity(to.saturating_sub(from));
              for i in from..to {
                let f = &frames[i];
                let mut out: Vec<u8> = Vec::new();
                if let Err(e) = decoder.decompress_into_vec(
                  &bytes[f.start as usize..f.end as usize],
                  &mut out,
                ) {
                  return Err(format!("{e:?}"));
                }
                counts.push(out.iter().filter(|b| **b == b'\n').count() as u32);
              }
              Ok((from, counts))
            })
          })
          .collect();
        for handle in handles {
          match handle.join() {
            Ok(Ok((from, counts))) => {
              for (k, c) in counts.into_iter().enumerate() {
                per_frame[from + k] = c;
              }
            }
            Ok(Err(msg)) => failure = Some(napi::Error::from_reason(format!("zstd: {msg}"))),
            Err(_) => failure = Some(napi::Error::from_reason("decode worker panicked".to_string())),
          }
        }
      });
      if let Some(error) = failure {
        return Err(error);
      }
    }
    let mut acc: u32 = 0;
    let mut lines: Vec<u32> = Vec::with_capacity(n + 1);
    for c in per_frame {
      lines.push(acc);
      acc += c;
    }
    lines.push(acc);
    *self.frame_lines.lock().unwrap() = Some(lines);
    Ok(acc)
  }

  /// 返回包含第 `line` 行的整帧明文，附带该帧起始行号。
  ///
  /// 这样 Node 侧缓存一帧就能连续解析该帧内的所有事件，不必逐行跨语言往返。
  #[napi]
  pub fn frame_of(&self, line: u32) -> Result<LineChunk> {
    let guard = self.frame_lines.lock().unwrap();
    let lines = match guard.as_ref() {
      Some(l) => l,
      None => return Err(napi::Error::from_reason("buildIndex() 未调用")),
    };
    let total = *lines.last().unwrap_or(&0);
    let idx = if total == 0 {
      0usize
    } else {
      let clamped = line.min(total.saturating_sub(1));
      match lines.binary_search(&clamped) {
        Ok(i) => i.min(self.frames.len().saturating_sub(1)),
        Err(i) => i.saturating_sub(1).min(self.frames.len().saturating_sub(1)),
      }
    };
    let raw = self.read_frame_bytes(&self.frames[idx])?;
    let mut decoder = Decoder::new();
    decoder.set_threads(1);
    let mut out: Vec<u8> = Vec::new();
    decoder
      .decompress_into_vec(&raw, &mut out)
      .map_err(|e| napi::Error::from_reason(format!("zstd: {e:?}")))?;
    let ends = line_ends(&out);
    Ok(LineChunk {
      data: Buffer::from(out),
      ends,
      first_line: lines[idx],
      total_lines: total,
    })
  }

  /// 取 [start, start+count) 行：只解压覆盖这段行号的帧。
  #[napi]
  pub fn lines(&self, start: u32, count: u32) -> Result<Buffer> {
    let buf = self.source_bytes()?;
    let guard = self.frame_lines.lock().unwrap();
    let lines = match guard.as_ref() {
      Some(l) => l,
      None => return Err(napi::Error::from_reason("buildIndex() 未调用")),
    };
    let total = *lines.last().unwrap_or(&0);
    let from = start.min(total);
    let to = (start.saturating_add(count)).min(total);
    if from >= to {
      return Ok(Buffer::from(Vec::new()));
    }
    // 找到覆盖 [from, to) 的帧区间
    let first_frame = match lines.binary_search(&from) {
      Ok(i) => i,
      Err(i) => i.saturating_sub(1),
    };
    let last_frame = match lines.binary_search(&to) {
      Ok(i) => i,
      Err(i) => i.saturating_sub(1),
    };
    let mut out: Vec<u8> = Vec::new();
    for i in first_frame..=last_frame.min(self.frames.len() - 1) {
      let f = &self.frames[i];
      let mut decoder = Decoder::new();
      decoder.set_threads(1);
      let mut piece: Vec<u8> = Vec::new();
      decoder
        .decompress_into_vec(&buf[f.start as usize..f.end as usize], &mut piece)
        .map_err(|e| napi::Error::from_reason(format!("zstd: {e:?}")))?;
      out.extend_from_slice(&piece);
    }
    Ok(Buffer::from(out))
  }

  /// 当前文件的 revision（size + mtime）。取不到就返回 None，缓存直接失效。
  fn revision(&self) -> Option<Revision> {
    let md = fs::metadata(&self.path).ok()?;
    let mtime = md.modified().ok()?;
    let ms = mtime.duration_since(std::time::UNIX_EPOCH).ok()?.as_millis() as i64;
    Some((md.len(), ms))
  }

  /// 全量解压并交付；结果按 revision 缓存，同一文件重复读不再重算。
  #[napi]
  pub fn read_all(&self) -> Result<LineChunk> {
    let rev = self.revision();
    if let (Some(rev), Some((cached_rev, plain, ends))) = (rev, self.decoded.lock().unwrap().as_ref()) {
      if *cached_rev == rev {
        return Ok(LineChunk {
          data: Buffer::from(plain.clone()),
          ends: Buffer::from(ends.clone()),
          first_line: 0,
          total_lines: 0,
        });
      }
    }

    let buf = self.source_bytes()?;
    let plain = decode_frames_parallel(&buf, &self.frames)?;
    let ends = line_ends(&plain);
    let data = Buffer::from(plain.clone());
    let ends_buf = Buffer::from(ends.as_ref().to_vec());
    if let Some(rev) = rev {
      *self.decoded.lock().unwrap() = Some((rev, plain, ends.as_ref().to_vec()));
    }
    Ok(LineChunk { data, ends: ends_buf, first_line: 0, total_lines: 0 })
  }

  /// 全量解压并直接交付每行的 UTF-8 文本（省掉 JS 侧逐行 toString）。
  /// 把整份日志拼成一个 JSON 数组字面量，供 V8 的 JSON.parse 一次吃下。
  ///
  /// 逐条 JSON.parse 四万多次的代价是每次调用的固定开销；拼成一个大数组后
  /// V8 只扫描一遍，吞吐明显更高。拼接在原生侧做，避免 JS 里对 122 MB 字符串
  /// 反复切片。
  #[napi]
  pub fn read_all_json_array(&self) -> Result<Buffer> {
    let buf = self.source_bytes()?;
    let plain = decode_frames_parallel(&buf, &self.frames)?;
    let mut out: Vec<u8> = Vec::with_capacity(plain.len() + 2);
    out.push(b'[');
    let mut first = true;
    for line in plain.split(|byte| *byte == b'\n') {
      if line.is_empty() {
        continue;
      }
      if !first {
        out.push(b',');
      }
      out.extend_from_slice(line);
      first = false;
    }
    out.push(b']');
    Ok(Buffer::from(out))
  }

  #[napi]
  pub fn read_all_text(&self) -> Result<Vec<String>> {
    let buf = self.source_bytes()?;
    let plain = decode_frames(&buf, &self.frames)?;
    let mut out: Vec<String> = Vec::with_capacity(plain.len() / 2048 + 16);
    let mut start = 0usize;
    for (i, b) in plain.iter().enumerate() {
      if *b == b'\n' {
        if i > start {
          out.push(String::from_utf8_lossy(&plain[start..i]).into_owned());
        }
        start = i + 1;
      }
    }
    if start < plain.len() {
      out.push(String::from_utf8_lossy(&plain[start..]).into_owned());
    }
    Ok(out)
  }


/// 只做并行解压，返回解压字节数（用于隔离测量解压本身）。
#[napi]
pub fn bench_decode_only(&self) -> Result<f64> {
  let buf = self.source_bytes()?;
  let t = std::time::Instant::now();
  let plain = decode_frames_parallel(&buf, &self.frames)?;
  let ms = t.elapsed().as_secs_f64() * 1000.0;
  let _ = plain.len();
  Ok(ms)
}

  /// 全量解压并交付 UTF-16LE 扁平缓冲（整份明文，一次转换）。
  #[napi]
  pub fn read_all_utf16(&self) -> Result<Buffer> {
    let buf = self.source_bytes()?;
    let plain = decode_frames(&buf, &self.frames)?;
    let text = String::from_utf8_lossy(&plain);
    let mut out: Vec<u8> = Vec::with_capacity(text.len() * 2);
    for unit in text.encode_utf16() {
      out.extend_from_slice(&unit.to_le_bytes());
    }
    Ok(Buffer::from(out))
  }

  /// 只解尾部若干行：从最后一帧往前解，够数就停。
  ///
  /// 逐帧累加，绝不重解已经解过的帧（早期版本的 O(n^2) 就在这）。
  #[napi]
  pub fn read_tail(&self, lines: u32) -> Result<LineChunk> {
    let buf = self.source_bytes()?;
    let mut decoder = Decoder::new();
    decoder.set_threads(0);

    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut count: u32 = 0;
    for i in (0..self.frames.len()).rev() {
      let mut tmp: Vec<u8> = Vec::new();
      decoder
        .decompress_into_vec(&buf[self.frames[i].start as usize..self.frames[i].end as usize], &mut tmp)
        .map_err(|e| napi::Error::from_reason(format!("zstd: {e:?}")))?;
      let n = tmp.iter().filter(|b| **b == b'\n').count() as u32;
      count += n;
      chunks.push(tmp);
      if count >= lines {
        break;
      }
    }

    let total: usize = chunks.iter().map(|c| c.len()).sum();
    let mut plain: Vec<u8> = Vec::with_capacity(total);
    for c in chunks.iter().rev() {
      plain.extend_from_slice(c);
    }
    let ends = line_ends(&plain);
    Ok(LineChunk { data: Buffer::from(plain), ends, first_line: 0, total_lines: 0 })
  }
}

/// 试验：原生侧读 SQLite → 并行解压 → 直接拼出完整事件 JSON。
///
/// `data` 列只是 payload，`seq`/`type`/`time` 是独立列；官方在 JS 里逐条组装。
/// 这里在原生侧一次拼成完整事件，JS 只需 JSON.parse。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @returns 每行结束偏移（u32）后接完整事件 JSON 文本
#[napi]
pub fn sqlite_read_full_events(db_path: String, session_id: String) -> Result<Buffer> {
  use rayon::prelude::*;
  use rusqlite::{Connection, OpenFlags};
  let conn = Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  let mut seg = conn.prepare("select s.segment_id, p.end_seq from segments s join session_segments p on p.segment_id = s.segment_id where p.session_id = ?1 order by s.base_seq")
    .map_err(|e| napi::Error::from_reason(format!("seg stmt: {e}")))?;
  let segments: Vec<(i64, i64)> = seg
    .query_map([&session_id], |row| Ok((row.get(0)?, row.get(1)?)))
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
  let inflated: Vec<std::result::Result<Vec<u8>, String>> = zranges
    .par_iter()
    .map(|(start, end)| {
      let mut decoder = Decoder::new();
      decoder.set_threads(1);
      let mut out: Vec<u8> = Vec::new();
      match decoder.decompress_into_vec(&raw[*start..*end], &mut out) {
        Ok(_written) => Ok(out),
        Err(e) => Err(format!("{e:?}")),
      }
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
  let mut out: Vec<u8> = Vec::with_capacity(ends.len() * 4 + plain.len());
  for end in &ends { out.extend_from_slice(&end.to_le_bytes()); }
  out.extend_from_slice(&plain);
  Ok(Buffer::from(out))
}

/// 试验：把事件追加写入 SQLite。编码规则与官方一致：
/// `data` 列存 payload 文本；超过 1024 字节且压缩后更小才用 zstd（codec=1）。
/// @param db_path 数据库路径
/// @param session_id 会话 id
/// @param lines 每行一个完整事件 JSON
/// @returns 写入条数
#[napi]
pub fn sqlite_append_events(db_path: String, session_id: String, lines: Buffer) -> Result<u32> {
  let conn = rusqlite::Connection::open(&db_path)
    .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
  conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
    .map_err(|e| napi::Error::from_reason(format!("pragma: {e}")))?;
  let head: i64 = conn
    .query_row("select head_segment_id from sessions where session_id = ?1", [&session_id], |row| row.get(0))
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
  tx.commit().map_err(|e| napi::Error::from_reason(format!("commit: {e}")))?;
  Ok(written)
}
