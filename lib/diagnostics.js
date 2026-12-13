/**
 * 运行期诊断：事件循环延迟监控。
 *
 * 卡顿的根因永远是「同步操作占住主线程」，外部看到的 whale pending 只是症状。
 * 这里直接观测事件循环本身：每 5 秒采样最大延迟，超过阈值就写日志，
 * 把「什么时候卡、卡多久」变成我们自己的数据，不再依赖外部指标反推。
 *
 * 采样用的是 Node 内置的 monitorEventLoopDelay（nanosecond 精度直方图）。
 * @module dsh-lubric/diagnostics
 */
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { appendFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

/** 运行期诊断：追加到 ~/.dsh/lubric-runtime.log。 */
function runtimeLog(message) {
  try {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    appendFileSync(join(home, 'lubric-runtime.log'), new Date().toISOString() + ' ' + message + '\n');
  } catch { /* 诊断失败不影响主流程 */ }
}

/**
 * 启动事件循环延迟监控。
 * @param {object} options
 * @param {number} [options.warnMs=120] 单次阻塞超过多少毫秒算一次卡顿
 * @param {number} [options.sampleMs=5000] 采样间隔
 * @returns {object} 句柄（含 stop）
 */
export function startLoopDiagnostics(options = {}) {
  const { warnMs = 120, sampleMs = 5000 } = options;
  const histogram = monitorEventLoopDelay({ resolution: 10 });
  histogram.enable();
  let quiet = 0;
  const timer = setInterval(() => {
    const maxMs = histogram.max / 1e6;
    const meanMs = histogram.mean / 1e6;
    const count = histogram.count;
    histogram.reset();
    if (!Number.isFinite(maxMs)) return;
    if (maxMs >= warnMs) {
      quiet = 0;
      runtimeLog('[卡顿] 事件循环最长阻塞 ' + maxMs.toFixed(0) + ' 毫秒（均值 ' + meanMs.toFixed(1)
        + ' 毫秒，采样 ' + count + ' 次）');
    } else {
      quiet += 1;
      // 安静时每 6 个周期（30 秒）记一条心跳，便于确认监控本身活着。
      if (quiet % 6 === 0) {
        runtimeLog('[卡顿] 最近 30 秒最长阻塞 ' + maxMs.toFixed(0) + ' 毫秒（正常）');
      }
    }
  }, sampleMs);
  timer.unref?.();
  const stop = () => {
    clearInterval(timer);
    histogram.disable();
  };
  return { stop };
}