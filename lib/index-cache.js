/**
 * 帧索引的磁盘缓存（格式 v2：含帧偏移表）。
 *
 * 有了帧表，打开会话可以完全跳过「读 106 MB + 扫帧」——只读几 KB 索引
 * 就能构造出一个可用的 NativeSession，帧数据等到真正要解析时再 seek 读。
 *
 * 缓存位置 ~/.dsh/cache/lubric/ —— **不在会话目录里**，删掉毫无影响，
 * 会话文件本身一个字节都不动（见 docs/03 铁律）。
 *
 * @module dsh-lubric/index-cache
 */
import { existsSync, mkdirSync, readFileSync, writeFileSync, statSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { homedir } from 'node:os';
import { createHash } from 'node:crypto';

const MAGIC = 0x4c425849; // "LBXI"
const VERSION = 2;
const HEAD = 32; // magic(4) + version(4) + size(8) + mtime(8) + frameCount(4) + reserved(4)

function cacheRoot() {
  const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
  return join(home, 'cache', 'lubric');
}

/**
 * 规范化会话路径再哈希。
 * Windows 上同一个文件可能以 D:\\x 或 D:/x 两种形式出现，不归一化会导致
 * 存进去的缓存永远读不出来。
 */
function normalizePath(p) {
  return resolve(p).replace(/\\/g, '/').toLowerCase();
}

function cachePath(sessionPath) {
  const h = createHash('sha1').update(normalizePath(sessionPath)).digest('hex').slice(0, 20);
  return join(cacheRoot(), h + '.idx');
}

/**
 * 读索引。校验失败一律返回 null，调用方回退到常规 open。
 * @param {string} sessionPath 会话文件路径
 * @returns {{frameTable: Buffer, lines: Buffer, frameCount: number} | null}
 */
export function readIndex(sessionPath) {
  try {
    const p = cachePath(sessionPath);
    if (!existsSync(p)) return null;
    const st = statSync(sessionPath);
    const buf = readFileSync(p);
    if (buf.length < HEAD) return null;
    if (buf.readUInt32LE(0) !== MAGIC) return null;
    if (buf.readUInt32LE(4) !== VERSION) return null;
    if (Number(buf.readBigUInt64LE(8)) !== st.size) return null;
    if (Number(buf.readBigUInt64LE(16)) !== Math.floor(st.mtimeMs)) return null;
    const frameCount = buf.readUInt32LE(24);
    const frameBytes = frameCount * 8;
    const tail = buf.length - HEAD - frameBytes;
    if (tail < 0 || tail % 4 !== 0) return null;
    const frameTable = buf.subarray(HEAD, HEAD + frameBytes);
    const lines = buf.subarray(HEAD + frameBytes);
    return { frameTable, lines, frameCount };
  } catch {
    return null;
  }
}

/**
 * 写索引。失败静默——缓存只是加速，不是数据。
 * @param {string} sessionPath 会话文件路径
 * @param {Buffer} frameTable (start,end) u32 对序列
 * @param {Buffer} lines 帧起始行号 u32 序列
 */
export function writeIndex(sessionPath, frameTable, lines) {
  try {
    const st = statSync(sessionPath);
    const head = Buffer.allocUnsafe(HEAD);
    head.writeUInt32LE(MAGIC, 0);
    head.writeUInt32LE(VERSION, 4);
    head.writeBigUInt64LE(BigInt(st.size), 8);
    head.writeBigUInt64LE(BigInt(Math.floor(st.mtimeMs)), 16);
    head.writeUInt32LE(frameTable.length / 8, 24);
    head.writeUInt32LE(0, 28);
    mkdirSync(cacheRoot(), { recursive: true });
    writeFileSync(cachePath(sessionPath), Buffer.concat([head, frameTable, lines]));
  } catch {
    /* 缓存写失败不影响任何东西 */
  }
}

/** 丢弃某个会话的索引（内容变了时用）。 */
export function dropIndex(sessionPath) {
  try {
    const { rmSync } = require('node:fs');
    rmSync(cachePath(sessionPath), { force: true });
  } catch { /* 忽略 */ }
}