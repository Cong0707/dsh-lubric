/**
 * 原地合并（compact）：把碎帧会话重封装成合并帧。
 *
 * 铁律（见 docs/03-架构.md）：磁盘上只能有一种东西 —— 原版兼容的会话日志。
 * 因此这里不产出 .bak/.merged，流程是「临时文件 → 校验 → 原子替换 → 临时文件消失」。
 * 校验不过绝不替换，最坏结果是「没合并」，不存在「读不了」。
 *
 * 读文件、zstd 解压/重压、校验、原子替换都在原生 Rust 模块里做（napi AsyncTask，
 * 跑在原生线程，不占 Node 主线程）；这里只做参数转发。之前用 node:zlib 的同步
 * zstd 评估一个 96MB 的碎帧文件，主线程一次会停 2 秒多。
 *
 * @module dsh-lubric/compact
 */
import { openSync, readSync, closeSync, statSync } from 'node:fs';
import { scanFrames, decodeFrame, splitLines } from './format.js';
import { loadNative } from './native.js';

/** 默认参数。 */
export const DEFAULT_COMPACT = {
  /** 目标帧大小（事件数）。64–256 区间在实测里最平衡。 */
  perFrame: 128,
  /** 平均每帧事件数低于该值时认为「碎帧严重」，值得合并。 */
  fragileEventsPerFrame: 32,
  /** 最少帧数，太小不值得动。 */
  minFrames: 64,
};

function requireNative() {
  const native = loadNative();
  if (native === null || typeof native.jsonlAssessAsync !== 'function' || typeof native.jsonlCompactAsync !== 'function') {
    throw new Error('dsh-lubric: 原生模块缺少压缩接口（jsonlAssessAsync / jsonlCompactAsync）');
  }
  return native;
}

/**
 * 估算合并收益，不改任何文件（原生线程执行）。
 * @param {string} path 会话日志路径
 * @param {{fragileEventsPerFrame?: number, minFrames?: number}} [options]
 * @returns {Promise<{worth: boolean, frames: number, compressedBytes: number, reason: string}>}
 */
export async function assess(path, options = {}) {
  const raw = await requireNative().jsonlAssessAsync(path, options.fragileEventsPerFrame, options.minFrames);
  return JSON.parse(raw);
}

/**
 * 合并一个会话文件（原生线程执行：读、解压、重压、校验、原子替换）。
 * @param {string} path 会话日志路径
 * @param {{perFrame?: number, signal?: AbortSignal, verify?: boolean}} [options]
 * @returns {Promise<{compacted: boolean, reason: string, framesBefore: number, framesAfter: number, bytesBefore: number, bytesAfter: number}>}
 */
export async function compactSessionFile(path, options = {}) {
  options.signal?.throwIfAborted();
  const raw = await requireNative().jsonlCompactAsync(path, options.perFrame, options.verify !== false);
  const result = JSON.parse(raw);
  options.signal?.throwIfAborted();
  return result;
}

function readAll(path) {
  const size = statSync(path).size;
  const buf = Buffer.allocUnsafe(size);
  const fd = openSync(path, 'r');
  try { readSync(fd, buf, 0, size, 0); } finally { closeSync(fd); }
  return buf;
}

/**
 * 逐字节校验重写结果：重新扫描、解压、切行，与源明文行严格比对（测试用辅助）。
 * @param {string} path 待校验文件
 * @param {Buffer[]} expectedLines 源明文行（含 header）
 * @returns {{ok: true} | {ok: false, reason: string}}
 */
export function verifyRewrite(path, expectedLines) {
  let buf;
  try { buf = readAll(path); } catch (e) { return { ok: false, reason: `读不回：${String(e)}` }; }

  let frames;
  let tornStart;
  try { ({ frames, tornStart } = scanFrames(buf)); } catch (e) { return { ok: false, reason: `帧结构损坏：${String(e)}` }; }
  if (tornStart !== undefined) return { ok: false, reason: '出现撕裂尾' };

  let got;
  try {
    const chunks = [];
    let total = 0;
    for (const f of frames) { const p = decodeFrame(buf, f); chunks.push(p); total += p.length; }
    got = splitLines(Buffer.concat(chunks, total)).filter((b) => b.length > 0);
  } catch (e) {
    return { ok: false, reason: `解压失败：${String(e)}` };
  }

  if (got.length !== expectedLines.length) {
    return { ok: false, reason: `行数不一致 ${got.length} vs ${expectedLines.length}` };
  }
  for (let i = 0; i < expectedLines.length; i++) {
    if (!got[i].equals(expectedLines[i])) return { ok: false, reason: `第 ${i} 行不一致` };
  }
  return { ok: true };
}