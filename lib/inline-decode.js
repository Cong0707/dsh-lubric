/**
 * 单线程解码路径：并行度为 1 时使用，省掉 worker 启动与整包序列化。
 * @module dsh-lubric/inline-decode
 */
import { openSync, readSync, closeSync } from 'node:fs';
import { zstdDecompressSync } from 'node:zlib';

/**
 * @param {string} file
 * @param {number[][]} ranges
 * @param {boolean} parse
 * @returns {Promise<{events: any[], bytes: number}>}
 */
export default async function runInline(file, ranges, parse) {
  const fd = openSync(file, 'r');
  const events = [];
  let bytes = 0;
  try {
    for (const [start, end] of ranges) {
      const compressed = Buffer.allocUnsafe(end - start);
      readSync(fd, compressed, 0, compressed.length, start);
      const plain = zstdDecompressSync(compressed);
      bytes += plain.length;
      let i = 0;
      while (i < plain.length) {
        const j = plain.indexOf(10, i);
        if (j < 0) break;
        if (j > i) {
          if (parse) {
            try { events.push(JSON.parse(plain.toString('utf8', i, j))); } catch { /* 跳过 */ }
          } else {
            events.push(Buffer.from(plain.subarray(i, j)));
          }
        }
        i = j + 1;
      }
    }
  } finally {
    closeSync(fd);
  }
  return { events, bytes };
}
