/**
 * 解码 worker：读一段帧区间，解压、切行、解析成事件对象，回传主线程。
 *
 * 只做「把自己的那份干完」，不关心整体策略。
 * @module dsh-lubric/worker-decode
 */
import { openSync, readSync, closeSync } from 'node:fs';
import { parentPort, workerData } from 'node:worker_threads';
import { decodeFrame } from './format.js';

const { file, ranges, parse } = workerData;
const fd = openSync(file, 'r');
const events = [];
let bytes = 0;

try {
  for (const [start, end] of ranges) {
    const compressed = Buffer.allocUnsafe(end - start);
    readSync(fd, compressed, 0, compressed.length, start);
    const plain = decodeFrame(compressed, { start: 0, end: compressed.length });
    bytes += plain.length;
    let i = 0;
    while (i < plain.length) {
      const j = plain.indexOf(10, i);
      if (j < 0) break;
      if (j > i) {
        if (parse) {
          try { events.push(JSON.parse(plain.toString('utf8', i, j))); } catch { /* 跳过坏行 */ }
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

parentPort.postMessage({ events, bytes });
