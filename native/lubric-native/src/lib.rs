//! lubric-native：会话日志的原生持有层。
//!
//! 接管点（见 docs/07-原生后端.md）：读盘、扫帧、按需解压、切行、交付缓冲。
//! JSON 解析与对象构造不在此层 —— 那是 V8 的主场。
//!
//! open() 只读文件与扫帧结构，不解压；解压推迟到真正取行时按帧区间做。
use napi::bindgen_prelude::Buffer;
use napi::Result;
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
}

/// 结构扫描：只走帧头与块头，不解压。
fn scan_frames(buf: &[u8]) -> Result<Vec<Frame>> {
  let mut frames = Vec::new();
  let mut o = 0usize;
  while o < buf.len() {
    let start = o;
    if buf.len() - o < 4 { break; }
    let magic = u32::from_le_bytes([buf[o], buf[o + 1], buf[o + 2], buf[o + 3]]);
    if magic != ZSTD_MAGIC { return Err(napi::Error::from_reason(format!("bad frame magic at {o}"))); }
    o += 4;
    if o >= buf.len() { break; }
    let desc = buf[o];
    o += 1;
    let content_size_flag = desc >> 6;
    let single_segment = (desc & 0x20) != 0;
    let checksum = (desc & 0x04) != 0;
    let dict_flag = desc & 0x03;
    let dict_bytes = if dict_flag == 3 { 4 } else { dict_flag as usize };
    let content_size_bytes = if content_size_flag == 0 { if single_segment { 1 } else { 0 } } else { 1usize << content_size_flag };
    o += (if single_segment { 0 } else { 1 }) + dict_bytes + content_size_bytes;
    loop {
      if buf.len() - o < 3 { return Err(napi::Error::from_reason("torn frame".to_string())); }
      let h = (buf[o] as u32) | ((buf[o + 1] as u32) << 8) | ((buf[o + 2] as u32) << 16);
      o += 3;
      let last = (h & 1) != 0;
      let block_type = (h >> 1) & 0x03;
      let block_size = (h >> 3) as usize;
      o += if block_type == 1 { 1 } else { block_size };
      if last { break; }
    }
    if checksum { o += 4; }
    frames.push(Frame { start: start as u32, end: o as u32 });
  }
  Ok(frames)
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
    let frames = scan_frames(&compressed)?;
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
    Ok(NativeSession {
      path,
      compressed_bytes: 0.0,
      frames,
      scan_ms: 0.0,
      read_ms: 0.0,
      decoded: Mutex::new(None),
      frame_lines: Mutex::new(None),
      source: Mutex::new(None),
    })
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

  /// 只读一帧的压缩字节（seek 定位），不把整个文件拉进内存。
  fn read_frame_bytes(&self, f: &Frame) -> Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(&self.path)
      .map_err(|e| napi::Error::from_reason(format!("open: {e}")))?;
    file.seek(SeekFrom::Start(f.start as u64))
      .map_err(|e| napi::Error::from_reason(format!("seek: {e}")))?;
    let len = (f.end - f.start) as usize;
    let mut buf: Vec<u8> = vec![0u8; len];
    file.read_exact(&mut buf)
      .map_err(|e| napi::Error::from_reason(format!("read: {e}")))?;
    Ok(buf)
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