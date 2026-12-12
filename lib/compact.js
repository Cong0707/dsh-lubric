/**
 * 原地合并（compact）：把碎帧会话重封装成合并帧。
 *
 * 铁律（见 docs/03-架构.md）：磁盘上只能有一种东西 —— 原版兼容的会话日志。
 * 因此这里不产出 .bak/.merged，流程是「临时文件 → 校验 → 原子替换 → 临时文件消失」。
 * 校验不过绝不替换，最坏结果是「没合并」，不存在「读不了」。
 *
 * @module dsh-lubric/compact
 */
import { openSync, readSync, closeSync, writeSync, fsyncSync, renameSync, unlinkSync, statSync, existsSync } from 'node:fs';
import { scanFrames, decodeFrame, splitLines, encodeMergedFrames } from './format.js';

/** 默认参数。 */
export const DEFAULT_COMPACT = {
  /** 目标帧大小（事件数）。64–256 区间在实测里最平衡。 */
  perFrame: 128,
  /** 平均每帧事件数低于该值时认为「碎帧严重」，值得合并。 */
  fragileEventsPerFrame: 32,
  /** 最少帧数，太小不值得动。 */
  minFrames: 64,
};

/**
 * 估算合并收益，不改任何文件。
 * @param {string} path 会话日志路径
 * @param {{fragileEventsPerFrame?: number, minFrames?: number}} [options]
 * @returns {{worth: boolean, frames: number, compressedBytes: number, reason: string}}
 */
export function assess(path, options = {}) {
  const { fragileEventsPerFrame = DEFAULT_COMPACT.fragileEventsPerFrame, minFrames = DEFAULT_COMPACT.minFrames } = options;
  const size = statSync(path).size;
  const buf = readAll(path);
  const { frames, tornStart } = scanFrames(buf);
  if (tornStart !== undefined) {
    return { worth: false, frames: frames.length, compressedBytes: size, reason: '有撕裂尾，交给原版恢复' };
  }
  if (frames.length < minFrames) {
    return { worth: false, frames: frames.length, compressedBytes: size, reason: '帧数太少' };
  }
  // 用抽样估算事件密度，避免为评估付全量解压代价
  const sample = Math.min(frames.length, 64);
  let events = 0;
  for (let i = 0; i < sample; i++) {
    const idx = Math.floor((i * (frames.length - 1)) / Math.max(1, sample - 1));
    events += splitLines(decodeFrame(buf, frames[idx])).filter((l) => l.length > 0).length;
  }
  const perFrame = events / sample;
  const worth = perFrame < fragileEventsPerFrame;
  return {
    worth,
    frames: frames.length,
    compressedBytes: size,
    reason: worth ? `平均 ${perFrame.toFixed(1)} 事件/帧，碎帧严重` : `平均 ${perFrame.toFixed(1)} 事件/帧，无需合并`,
  };
}

function readAll(path) {
  const size = statSync(path).size;
  const buf = Buffer.allocUnsafe(size);
  const fd = openSync(path, 'r');
  try { readSync(fd, buf, 0, size, 0); } finally { closeSync(fd); }
  return buf;
}

/**
 * 合并一个会话文件。
 * @param {string} path 会话日志路径
 * @param {{perFrame?: number, signal?: AbortSignal, verify?: boolean}} [options]
 * @returns {Promise<{compacted: boolean, reason: string, framesBefore: number, framesAfter: number, bytesBefore: number, bytesAfter: number}>}
 */
export async function compactSessionFile(path, options = {}) {
  const { perFrame = DEFAULT_COMPACT.perFrame, signal, verify = true } = options;
  signal?.throwIfAborted();

  const bytesBefore = statSync(path).size;
  const source = readAll(path);
  const { frames, tornStart } = scanFrames(source);
  if (tornStart !== undefined) {
    return { compacted: false, reason: '有撕裂尾，不处理', framesBefore: frames.length, framesAfter: frames.length, bytesBefore, bytesAfter: bytesBefore };
  }

  // 全量解出明文行
  const chunks = [];
  let total = 0;
  for (const f of frames) {
    signal?.throwIfAborted();
    const p = decodeFrame(source, f);
    chunks.push(p);
    total += p.length;
  }
  const plain = Buffer.concat(chunks, total);
  const lines = splitLines(plain).filter((b) => b.length > 0);
  if (lines.length < 2) {
    return { compacted: false, reason: '没有事件', framesBefore: frames.length, framesAfter: frames.length, bytesBefore, bytesAfter: bytesBefore };
  }

  const headerLine = lines[0];
  const mergedFrames = encodeMergedFrames(headerLine, lines.slice(1), { perFrame });
  if (mergedFrames.length >= frames.length) {
    return { compacted: false, reason: '合并后帧数未减少', framesBefore: frames.length, framesAfter: mergedFrames.length, bytesBefore, bytesAfter: bytesBefore };
  }
  const merged = Buffer.concat(mergedFrames);

  // 写同目录临时文件
  const tmp = `${path}.lubric-tmp-${process.pid}`;
  try {
    const fd = openSync(tmp, 'w');
    try {
      writeSync(fd, merged, 0, merged.length);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }

    if (verify) {
      const check = verifyRewrite(tmp, lines);
      if (!check.ok) {
        return { compacted: false, reason: `校验失败：${check.reason}`, framesBefore: frames.length, framesAfter: mergedFrames.length, bytesBefore, bytesAfter: merged.length };
      }
    }

    signal?.throwIfAborted();
    renameSync(tmp, path);
  } catch (error) {
    try { if (existsSync(tmp)) unlinkSync(tmp); } catch { /* 忽略清理失败 */ }
    throw error;
  }

  return {
    compacted: true,
    reason: '已合并',
    framesBefore: frames.length,
    framesAfter: mergedFrames.length,
    bytesBefore,
    bytesAfter: merged.length,
  };
}

/**
 * 逐字节校验重写结果：重新扫描、解压、切行，与源明文行严格比对。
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
