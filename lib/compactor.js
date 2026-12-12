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
import { assess, compactSessionFile } from './compact.js';

/** 默认参数。 */
export const DEFAULT_COMPACTOR = {
  /** 启动后延迟多久开始扫（毫秒）。 */
  startupDelayMs: 20_000,
  /** 最近多少毫秒内修改过的文件跳过（认为会话可能还活着）。 */
  activeWindowMs: 5 * 60_000,
  /** 单轮最多处理几个会话，避免一次吃掉太多 IO。 */
  maxPerRound: 4,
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
      let handled = 0;
      for (const path of logs) {
        signal.throwIfAborted();
        if (handled >= maxPerRound) break;
        let info;
        try { info = await stat(path); } catch { continue; }
        // 最近活跃的文件不动
        if (now - info.mtimeMs < activeWindowMs) continue;
        let verdict;
        try { verdict = assess(path, { perFrame: frameEvents }); } catch (e) {
          results.push({ path, compacted: false, reason: String(e).slice(0, 120) });
          continue;
        }
        if (!verdict.worth) continue;
        try {
          const r = await compactSessionFile(path, { perFrame: frameEvents, signal });
          results.push({ path, ...r });
          handled += 1;
          onEvent?.({ kind: 'compacted', path, ...r });
        } catch (e) {
          results.push({ path, compacted: false, reason: String(e).slice(0, 120) });
          onEvent?.({ kind: 'failed', path, error: String(e).slice(0, 120) });
        }
      }
    } finally {
      running = false;
    }
    return results;
  }

  timer = setTimeout(() => {
    timer = null;
    void runOnce().catch(() => {});
  }, startupDelayMs);
  // 定时器不该拖住进程退出
  timer.unref?.();

  const stop = () => {
    controller.abort();
    if (timer !== null) { clearTimeout(timer); timer = null; }
  };

  ctx?.effect?.(() => stop, 'dsh-lubric background compaction');
  return { stop, runNow: runOnce };
}