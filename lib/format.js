/**
 * 会话日志的物理层：帧扫描、合并编码、旁路索引。
 *
 * 设计前提（见 docs/01-事实基线.md）：会话文件是 checksummed zstd 帧的
 * 顺序拼接，首帧必须是恰好一行的 header。原后端只依赖这两点，所以
 * 「一批一帧」改成「N 事件一帧」仍是合法文件。
 *
 * 本模块不含任何 DSH 运行时依赖，可独立单测。
 *
 * @module dsh-lubric/format
 */
import { zstdCompressSync, zstdDecompressSync, constants } from 'node:zlib';

/** zstd 帧魔数（小端读取 0xFD2FB528）。 */
export const ZSTD_MAGIC = 0xfd2fb528;

/** 旁路索引的文件魔数。 */
export const INDEX_MAGIC = 0x4c425231; // "LBR1"

/** 索引版本；布局变更时递增。 */
export const INDEX_VERSION = 1;

/**
 * 结构扫描：只走帧头与块头，不解压。
 * @param {Buffer} buffer 完整文件内容
 * @param {number} [maxFrames] 只扫前 N 帧（元数据读取用）
 * @returns {{frames: {start: number, end: number}[], tornStart?: number}}
 */
export function scanFrames(buffer, maxFrames = Infinity) {
  const frames = [];
  let offset = 0;
  while (offset < buffer.length) {
    const start = offset;
    if (buffer.length - offset < 4) return { frames, tornStart: start };
    if (buffer.readUInt32LE(offset) !== ZSTD_MAGIC) {
      throw new Error(`corrupt Zstandard session log: invalid frame magic at byte ${offset}`);
    }
    offset += 4;
    if (offset === buffer.length) return { frames, tornStart: start };

    const descriptor = buffer.readUInt8(offset);
    offset += 1;
    if ((descriptor & 0x18) !== 0) {
      throw new Error(`corrupt Zstandard session log: reserved frame-header bit at byte ${offset - 1}`);
    }
    const contentSizeFlag = descriptor >>> 6;
    const singleSegment = (descriptor & 0x20) !== 0;
    const checksum = (descriptor & 0x04) !== 0;
    const dictionaryFlag = descriptor & 0x03;
    const dictionaryBytes = dictionaryFlag === 3 ? 4 : dictionaryFlag;
    const contentSizeBytes = contentSizeFlag === 0 ? (singleSegment ? 1 : 0) : 1 << contentSizeFlag;
    const remainingHeaderBytes = (singleSegment ? 0 : 1) + dictionaryBytes + contentSizeBytes;
    if (buffer.length - offset < remainingHeaderBytes) return { frames, tornStart: start };
    offset += remainingHeaderBytes;

    for (;;) {
      if (buffer.length - offset < 3) return { frames, tornStart: start };
      const blockHeader = buffer.readUIntLE(offset, 3);
      offset += 3;
      const lastBlock = (blockHeader & 1) !== 0;
      const blockType = (blockHeader >>> 1) & 0x03;
      const blockSize = blockHeader >>> 3;
      if (blockType === 0x03) {
        throw new Error(`corrupt Zstandard session log: reserved block type at byte ${offset - 3}`);
      }
      const payloadBytes = blockType === 0x01 ? 1 : blockSize;
      if (buffer.length - offset < payloadBytes) return { frames, tornStart: start };
      offset += payloadBytes;
      if (lastBlock) break;
    }
    if (checksum) {
      if (buffer.length - offset < 4) return { frames, tornStart: start };
      offset += 4;
    }
    frames.push({ start, end: offset });
    if (frames.length === maxFrames) return { frames };
  }
  return { frames };
}

/**
 * 解压一个完整帧。
 * @param {Buffer} buffer 文件内容
 * @param {{start: number, end: number}} range 帧区间
 * @returns {Buffer} 明文
 */
export function decodeFrame(buffer, range) {
  return zstdDecompressSync(buffer.subarray(range.start, range.end));
}

/**
 * 压一个帧。
 * @param {Buffer|string} plaintext 明文
 * @param {{level?: number, checksum?: boolean}} [options]
 * @returns {Buffer}
 */
export function encodeFrame(plaintext, options = {}) {
  const { level = 3, checksum = true } = options;
  /** @type {import('node:zlib').ZstdOptions} */
  const opts = { level };
  if (checksum) opts.params = { [constants.ZSTD_c_checksumFlag]: 1 };
  return zstdCompressSync(plaintext, opts);
}

/** 按字节切行，保留末尾无换行的最后一段。 */
export function splitLines(buffer) {
  const out = [];
  let i = 0;
  while (i < buffer.length) {
    const j = buffer.indexOf(10, i);
    if (j < 0) { out.push(buffer.subarray(i)); break; }
    out.push(buffer.subarray(i, j));
    i = j + 1;
  }
  return out;
}

/**
 * 把「header + 事件行」重新封装成帧序列：header 独占首帧，事件按 perFrame 分组。
 * @param {Buffer|string} headerLine 不含换行
 * @param {(Buffer|string)[]} eventLines 每条不含换行
 * @param {{perFrame?: number, level?: number}} [options]
 * @returns {Buffer[]}
 */
export function encodeMergedFrames(headerLine, eventLines, options = {}) {
  const { perFrame = 256, level = 3 } = options;
  const frames = [];
  const headerBuf = typeof headerLine === 'string' ? Buffer.from(headerLine, 'utf8') : headerLine;
  frames.push(encodeFrame(Buffer.concat([headerBuf, Buffer.from('\n')]), { level }));
  for (let i = 0; i < eventLines.length; i += perFrame) {
    const group = eventLines.slice(i, i + perFrame);
    const parts = [];
    for (const line of group) {
      parts.push(typeof line === 'string' ? Buffer.from(line, 'utf8') : line);
      parts.push(Buffer.from('\n'));
    }
    frames.push(encodeFrame(Buffer.concat(parts), { level }));
  }
  return frames;
}

/**
 * 打包帧索引：魔数 + 版本 + 源文件大小 + 帧数 + (start,end) 对。
 * @param {{start: number, end: number}[]} frames
 * @param {{sourceSize?: number, sourceMtimeMs?: number}} [meta]
 * @returns {Buffer}
 */
export function packFrameIndex(frames, meta = {}) {
  const buf = Buffer.allocUnsafe(32 + frames.length * 16);
  let o = 0;
  buf.writeUInt32LE(INDEX_MAGIC, o); o += 4;
  buf.writeUInt32LE(INDEX_VERSION, o); o += 4;
  buf.writeBigUInt64LE(BigInt(meta.sourceSize ?? 0), o); o += 8;
  buf.writeBigUInt64LE(BigInt(frames.length), o); o += 8;
  buf.writeBigUInt64LE(BigInt(meta.sourceMtimeMs ?? 0), o); o += 8;
  for (const f of frames) {
    buf.writeBigUInt64LE(BigInt(f.start), o); o += 8;
    buf.writeBigUInt64LE(BigInt(f.end), o); o += 8;
  }
  return buf;
}

/**
 * 解包帧索引；魔数/版本/结构不符时返回 undefined（调用方回退全量扫描）。
 * @param {Buffer} buffer
 * @returns {{frames: {start: number, end: number}[], sourceSize: number, sourceMtimeMs: number} | undefined}
 */
export function unpackFrameIndex(buffer) {
  if (buffer.length < 24) return undefined;
  if (buffer.readUInt32LE(0) !== INDEX_MAGIC) return undefined;
  if (buffer.readUInt32LE(4) !== INDEX_VERSION) return undefined;
  const sourceSize = Number(buffer.readBigUInt64LE(8));
  const count = Number(buffer.readBigUInt64LE(16));
  const sourceMtimeMs = Number(buffer.readBigUInt64LE(24));
  const need = 32 + count * 16;
  if (buffer.length < need) return undefined;
  const frames = new Array(count);
  let o = 32;
  for (let i = 0; i < count; i++) {
    const start = Number(buffer.readBigUInt64LE(o)); o += 8;
    const end = Number(buffer.readBigUInt64LE(o)); o += 8;
    frames[i] = { start, end };
  }
  return { frames, sourceSize, sourceMtimeMs };
}
