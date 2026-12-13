/**
 * 启动补偿合并：进程起来后，把上次崩溃/未关闭留下的碎帧会话慢慢吃掉。
 *
 * 为什么要在启动之后做（docs/09）：会话 close 时已经触发过合并，
 * 剩下没合的都是「没走到 close」的（崩溃、强杀、迁移遗留）。
 *
 * 三条纪律：
 *   1. 绝不在启动路径上等它 —— 延迟一段时间再跑
 *   2. 绝不动最近活跃的文件 —— mtime 在窗口内的跳过
 *   3. 一次只合一个 —— 合并是重活，串行就够
 *
 * @module dsh-lubric/compactor
 */
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { Worker } from 'node:worker_threads';

/** 默认参数。 */
export const DEFAULT_COMPACTOR = {
  /** 启动后延迟多久开始第一轮（毫秒）。 */
  startupDelayMs: 20_000,
  /** 之后每隔多久跑一轮（毫秒）。循环清理，不靠重启。 */
  intervalMs: 5 * 60_000,
  /** 最近多少毫秒内修改过的文件跳过（认为会话可能还活着）。 */
  activeWindowMs: 5 * 60_000,
  /** 单轮最多处理几个会话：每个压缩本身同步 1–2 秒，8 个已经是 16 秒量级。 */
  maxPerRound: 8,
};

/** 递归找出所有会话日志文件。 */
async function findSessionLogs(root, signal) {
  const out = [];
  async function walk(dir) {
    signal?.throwIfAborted();
    let entries;
    try { entries = await readdir(dir, { withFileTypes: true }); } catch { return; }
    for (const e of entries) {
      const p = join(dir, e.name);
      if (e.isDirectory()) { await walk(p); continue; }
      // 只合并当前格式。session.jsonl.zstd 是 v3 等历史 generation，
    // 帧布局与当前格式不同，按当前规则合并会把它改坏。
    if (e.name === 'session.v4.jsonl.zstd') out.push(p);
    }
  }
  await walk(root);
  return out;
}

/**
 * 启动后台补偿合并。
 * @param {object} ctx cordis context（用于注册 disposer）
 * @param {{root: string, frameEvents?: number, startupDelayMs?: number, activeWindowMs?: number, maxPerRound?: number, onEvent?: (e: object) => void}} options
 * @returns {{stop: () => void, runNow: () => Promise<object[]>}}
 */
export function startBackgroundCompaction(ctx, options) {
  const {
    root,
    frameEvents = 512,
    startupDelayMs = DEFAULT_COMPACTOR.startupDelayMs,
    intervalMs = DEFAULT_COMPACTOR.intervalMs,
    activeWindowMs = DEFAULT_COMPACTOR.activeWindowMs,
    maxPerRound = DEFAULT_COMPACTOR.maxPerRound,
    onEvent,
  } = options;

  const controller = new AbortController();
  let timer = null;
  let running = false;

  async function runOnce() {
    if (running) return [];
    running = true;
    const results = [];
    try {
      const signal = controller.signal;
      const logs = await findSessionLogs(root, signal);
      const now = Date.now();
      // 主线程只做轻量筛选：目录遍历 + stat + 活跃窗口过滤。
      const candidates = [];
      for (const path of logs) {
        if (candidates.length >= maxPerRound) break;
        let info;
        try { info = await stat(path); } catch { continue; }
        if (now - info.mtimeMs < activeWindowMs) continue;
        candidates.push(path);
      }
      if (candidates.length === 0) return results;
      // 重活（读文件、解压、合并、原子替换）全部丢进 Worker：
      // 这些操作同步且单个文件就要 1–2 秒，放主线程就是页面卡顿的元凶。
      const messages = await new Promise((resolve, reject) => {
        const worker = new Worker(new URL('./compact-worker.js', import.meta.url), {
          workerData: { paths: candidates, perFrame: frameEvents },
        });
        const collected = [];
        worker.on('message', (message) => {
          if (message.kind === 'done') { worker.terminate(); resolve(collected); return; }
          if (message.kind === 'compacted') {
            results.push({ path: message.path, ...message });
            onEvent?.({ kind: 'compacted', path: message.path, ...message });
          } else if (message.kind === 'failed') {
            onEvent?.({ kind: 'failed', path: message.path, error: message.error });
          }
          collected.push(message);
        });
        worker.on('error', reject);
        worker.on('exit', (code) => { if (code !== 0) reject(new Error('compact worker exit ' + code)); });
      });
      return results;
    } finally {
      running = false;
    }
  }
  // 循环清理：启动延迟后跑第一轮，之后按 interval 持续跑。
  // 只在启动时跑一次会让用户以为「必须反复重启才有效果」。
  const fire = () => {
    if (running) return;
    void runOnce().catch(() => {});
  };
  timer = setTimeout(() => {
    fire();
    timer = setInterval(fire, intervalMs);
    timer.unref?.();
  }, startupDelayMs);
  // 定时器不该拖住进程退出
  timer.unref?.();

  const stop = () => {
    controller.abort();
    // timer 可能是 setTimeout 也可能是 setInterval，两种都清。
    if (timer !== null) { clearTimeout(timer); clearInterval(timer); timer = null; }
  };

  ctx?.effect?.(() => stop, 'dsh-lubric background compaction');
  return { stop, runNow: runOnce };
}