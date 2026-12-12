/**
 * 并行读取管线：扫描 → 均分 → 全并行解压/解析 → 按序合并。
 *
 * 不探测、不择优。并行度直接用 `availableParallelism()`：
 * 核多自然快，核少自然慢，换机器不用改代码。
 *
 * @module dsh-lubric/pipeline
 */
import { openSync, readSync, closeSync, statSync } from 'node:fs';
import { Worker } from 'node:worker_threads';
import { performance } from 'node:perf_hooks';
import { scanFrames } from './format.js';
import { parallelism } from './caps.js';

const WORKER_URL = new URL('./worker-decode.js', import.meta.url);

/**
 * 整个文件读进内存。
 * @param {string} path
 * @returns {Buffer}
 */
export function readWholeFile(path) {
  const size = statSync(path).size;
  const buf = Buffer.allocUnsafe(size);
  const fd = openSync(path, 'r');
  try { readSync(fd, buf, 0, size, 0); } finally { closeSync(fd); }
  return buf;
}

/**
 * 把帧均分成 n 段。
 * @param {{start:number,end:number}[]} frames
 * @param {number} n
 */
export function splitRanges(frames, n) {
  const count = Math.max(1, Math.min(n, frames.length));
  const per = Math.ceil(frames.length / count);
  const out = [];
  for (let i = 0; i < count; i++) {
    const slice = frames.slice(i * per, (i + 1) * per);
    if (slice.length) out.push(slice.map((f) => [f.start, f.end]));
  }
  return out;
}

/**
 * 并行解码整个会话文件。
 * @param {string} path
 * @param {{workers?: number, parse?: boolean, signal?: AbortSignal}} [options]
 * @returns {Promise<{events: any[], frames: number, plainBytes: number, workers: number, ms: number}>}
 */
export async function readSessionLog(path, options = {}) {
  const { workers = parallelism(), parse = true, signal } = options;
  const t0 = performance.now();

  const source = readWholeFile(path);
  const { frames, tornStart } = scanFrames(source);
  if (tornStart !== undefined) {
    // 撕裂尾交给原版的恢复逻辑，这里不猜
    throw new Error('会话日志存在撕裂尾，交由原版恢复');
  }

  const chunks = splitRanges(frames, workers);
  if (chunks.length === 0) {
    return { events: [], frames: 0, plainBytes: 0, workers: 0, ms: performance.now() - t0 };
  }

  // 单段时不开 worker：省掉一次线程启动与整包序列化
  if (chunks.length === 1) {
    const { events, bytes } = await runInline(path, chunks[0], parse);
    return { events, frames: frames.length, plainBytes: bytes, workers: 1, ms: performance.now() - t0 };
  }

  const results = await Promise.all(chunks.map((ranges) => runWorker(path, ranges, parse, signal)));
  signal?.throwIfAborted();
  const events = [];
  let plainBytes = 0;
  for (const r of results) {
    for (const e of r.events) events.push(e);
    plainBytes += r.bytes;
  }
  return { events, frames: frames.length, plainBytes, workers: chunks.length, ms: performance.now() - t0 };
}

/** 起一个 worker 处理一段帧。 */
function runWorker(file, ranges, parse, signal) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(WORKER_URL, { workerData: { file, ranges, parse } });
    const onAbort = () => { worker.terminate(); reject(signal?.reason ?? new Error('aborted')); };
    signal?.addEventListener('abort', onAbort, { once: true });
    worker.once('message', (msg) => {
      signal?.removeEventListener('abort', onAbort);
      worker.terminate();
      resolve(msg);
    });
    worker.once('error', (err) => {
      signal?.removeEventListener('abort', onAbort);
      reject(err);
    });
  });
}

/** 并行度为 1 时的同步路径。 */
async function runInline(file, ranges, parse) {
  const { default: runSync } = await import('./inline-decode.js');
  return runSync(file, ranges, parse);
}
