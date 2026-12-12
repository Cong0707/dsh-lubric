/**
 * 帧索引的进程内缓存。
 *
 * 会话文件的帧偏移表要扫一遍文件才能得到；建过一次就够整个进程用。
 * **只存在于内存**：本插件不允许在磁盘上留下任何原版没有的东西——
 * 卸载之后宿主的会话目录、缓存目录都必须和装之前一个样。
 *
 * 失效靠文件的 (size, mtimeMs)：文件被追加过就重扫，没变就复用。
 * @module dsh-lubric/index-cache
 */
import { statSync } from 'node:fs';

/** 最多保留多少个会话的索引；超出淘汰最早写入的。 */
const MAX_ENTRIES = 512;

/** path -> { size, mtimeMs, value }。 */
const entries = new Map();

/**
 * 读取一个会话的帧索引。
 * @param {string} sessionPath 会话文件路径
 * @returns {{frameTable: Buffer, lines: Buffer, frameCount: number} | null}
 */
export function readIndex(sessionPath) {
  const entry = entries.get(sessionPath);
  if (entry === undefined) return null;
  let stat;
  try {
    stat = statSync(sessionPath);
  } catch {
    entries.delete(sessionPath);
    return null;
  }
  if (entry.size !== stat.size || entry.mtimeMs !== Math.floor(stat.mtimeMs)) {
    entries.delete(sessionPath);
    return null;
  }
  // 命中即刷新到最新位置：Map 的插入顺序就是淘汰顺序。
  entries.delete(sessionPath);
  entries.set(sessionPath, entry);
  return entry.value;
}

/**
 * 记录一个会话的帧索引。
 * @param {string} sessionPath 会话文件路径
 * @param {Buffer} frameTable (start,end) u32 对序列
 * @param {Buffer} lines 帧起始行号 u32 序列
 */
export function writeIndex(sessionPath, frameTable, lines) {
  let stat;
  try {
    stat = statSync(sessionPath);
  } catch {
    return;
  }
  entries.delete(sessionPath);
  entries.set(sessionPath, {
    size: stat.size,
    mtimeMs: Math.floor(stat.mtimeMs),
    value: { frameTable, lines, frameCount: frameTable.length / 8 },
  });
  for (const oldest of entries.keys()) {
    if (entries.size <= MAX_ENTRIES) break;
    entries.delete(oldest);
  }
}

/** 丢弃某个会话的索引（已知内容变化时用）。 */
export function dropIndex(sessionPath) {
  entries.delete(sessionPath);
}