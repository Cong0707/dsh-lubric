/**
 * 运行环境描述。
 *
 * 不做性能探测，不做候选择优。硬件有多少并行能力就直接用多少 ——
 * 像游戏引擎拿到显卡就用，不会先跑个跑分再决定用不用。
 *
 * @module dsh-lubric/caps
 */
import os from 'node:os';

/**
 * 可用并行度。
 * `availableParallelism` 会尊重 CPU 亲和性与 cgroup 限制，
 * 比 `os.cpus().length` 更接近「真能跑多少」。
 * @returns {number}
 */
export function parallelism() {
  const n = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
  return Math.max(1, n);
}

/** 仅用于日志与诊断，不参与任何决策。 */
export function describe() {
  const cpus = os.cpus();
  return {
    model: cpus[0]?.model?.trim() ?? '',
    logicalCpus: cpus.length,
    parallelism: parallelism(),
    totalMemoryBytes: os.totalmem(),
  };
}
