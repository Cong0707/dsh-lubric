/**
 * 会话读取 Worker。
 *
 * 主线程的打开会话会连续发生（列表加载、连续点开），而「读库 + 解压 + 解析」
 * 全是 CPU 密集且同步的活。放在主线程就是卡顿，放在 napi 的 libuv 线程池就是排队。
 * 每个会话丢给一个 Worker：读、解压、解析都在 Worker 线程完成，回传事件数组。
 *
 * @module dsh-lubric/read-worker
 */
import { parentPort, workerData } from 'node:worker_threads';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const native = require('../native/lubric-native/lubric_native.node');

/**
 * 读取一个会话的全部事件并解析成对象数组。
 * @param {object} job { dbPath, id }
 * @returns {{ events: object[] }}
 */
function readSession(job) {
  const { ends, text } = native.readEvents('sqlite', job.dbPath, job.id);
  const buffer = Buffer.from(text);
  const table = new Uint32Array(ends.buffer, ends.byteOffset, ends.byteLength / 4);
  const events = new Array(table.length);
  let start = 0;
  for (let index = 0; index < table.length; index++) {
    events[index] = JSON.parse(buffer.subarray(start, table[index]).toString('utf8'));
    start = table[index];
  }
  return { events };
}

try {
  const result = readSession(workerData);
  parentPort.postMessage({ ok: true, events: result.events });
} catch (error) {
  parentPort.postMessage({ ok: false, error: error && error.stack ? error.stack : String(error) });
}