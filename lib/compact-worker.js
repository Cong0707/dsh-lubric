/**
 * 后台压缩的 Worker 入口。
 *
 * 压缩单个文件是同步读/解压/写（1–2 秒），放在主线程就是页面卡顿。
 * 这里把整批压缩丢进 worker_threads，主线程只负责收发消息。
 * @module dsh-lubric/compact-worker
 */
import { parentPort, workerData } from 'node:worker_threads';
import { assess, compactSessionFile } from './compact.js';

/**
 * 逐个压缩 workerData 里的文件，每条结果回传主线程。
 */
async function run() {
  const { paths, perFrame } = workerData;
  for (const path of paths) {
    try {
      // 评估也在 Worker 里做：读文件、解压抽样都是同步重活。
      const verdict = assess(path, { fragileEventsPerFrame: perFrame });
      if (!verdict.worth) {
        parentPort.postMessage({ kind: 'skipped', path, reason: verdict.reason });
        continue;
      }
      const result = await compactSessionFile(path, { perFrame });
      parentPort.postMessage({ kind: 'compacted', path, ...result });
    } catch (error) {
      parentPort.postMessage({ kind: 'failed', path, error: String(error).slice(0, 160) });
    }
  }
  parentPort.postMessage({ kind: 'done' });
}

run().catch((error) => {
  parentPort.postMessage({ kind: 'failed', error: String(error).slice(0, 160) });
});