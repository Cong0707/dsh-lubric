/**
 * Sodium 路线：接管 `sessionData` 的读取路径。
 *
 * `sessionData.openRead` 在 `handle.read(0)` 之后会对整份日志做两遍校验和一遍 surface 回放
 * （checkSessionLog 两次 + replaySurfaceEvents），63 万条要 8–10 秒。
 * 数据本身来自我们的存储实现，读取时已按 seq 顺序展开；这里用一次原生校验替代，
 * 跳过重复的两遍 JS 遍历。写路径（openWrite）完全保持原样。
 * @module dsh-lubric/fast-open
 */
import { appendFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { join } from 'node:path';

/** 运行期诊断：追加到 ~/.dsh/lubric-runtime.log。 */
function runtimeLog(message) {
  try {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    appendFileSync(join(home, 'lubric-runtime.log'), new Date().toISOString() + ' ' + message + '\n');
  } catch { /* 诊断失败不影响持久化 */ }
}

/**
 * 只读事件缓存：会话 id -> { revision, header, inheritedEventCount, events }。
 *
 * 打开同一会话时（列表预览 + 正式打开常见）revision 未变就跳过读库与校验，
 * 直接复用已读事件。按 LRU 保留少量会话，避免大会话把内存撑爆。
 */
const eventCache = new Map();
const EVENT_CACHE_LIMIT = 3;

/** 已解析的 DSH 内部模块缓存。 */
const resolved = new Map();

/**
 * 解析 DSH 安装里的内部包。
 *
 * 插件自身不依赖这些包，所以先试插件位置，再试进程入口（DSH 的 bin.js），
 * 两条都不行就明确报错——静默降级会让加速看起来“生效”但其实没生效。
 * @param {string} name 包名
 * @returns {string} 解析到的绝对路径
 */
function resolveDshPackage(name) {
  if (resolved.has(name)) return resolved.get(name);
  const errors = [];
  const anchors = [import.meta.url, process.argv[1], join(process.cwd(), 'index.js')];
  for (const anchor of anchors) {
    if (typeof anchor !== 'string' || anchor.length === 0) continue;
    try {
      const path = createRequire(anchor).resolve(name);
      resolved.set(name, path);
      return path;
    } catch (error) {
      errors.push(anchor + ': ' + (error instanceof Error ? error.message : String(error)));
    }
  }
  throw new Error('dsh-lubric: 无法定位 ' + name + '\n' + errors.join('\n'));
}

/** 按需加载一个 DSH 内部模块。 */
const loads = new Map();
async function loadDshModule(name) {
  if (!loads.has(name)) {
    loads.set(name, import(pathToFileURL(resolveDshPackage(name)).href));
  }
  return loads.get(name);
}

/**
 * 接管 `sessionData.open`：只读打开走原生校验，写打开保持原样。
 * @param {object} ctx 插件上下文
 * @returns {Promise<object>} 状态（用于诊断）
 */
export async function installFastOpen(ctx) {
  const service = ctx.get('sessionData');
  if (service === undefined) throw new Error('dsh-lubric: 没有 sessionData 服务可接管');
  // 多实例/重复注入时只接管一次：重复包装会让快速路径套娃，排查时极难定位。
  if (service.open && service.open.__lubricFast === true) return { installed: false, reason: 'already' };
  const sessionData = await loadDshModule('@deepseek-ai/dsh-session-data');
  const session = await loadDshModule('@deepseek-ai/dsh-session');
  const ReadonlyArraySessionData = sessionData.ReadonlyArraySessionData;
  const interruptedTurnClosers = session.interruptedTurnClosers;
  if (typeof ReadonlyArraySessionData !== 'function') throw new Error('dsh-lubric: 取不到 ReadonlyArraySessionData');
  if (typeof interruptedTurnClosers !== 'function') throw new Error('dsh-lubric: 取不到 interruptedTurnClosers');

  const originalOpen = service.open;
  /**
   * 快速只读打开：读一次事件，做一次结构校验，构造会话数据，恢复投影缓存。
   * @param {string} id 会话 id
   * @param {AbortSignal|undefined} signal 取消信号
   */
  async function fastOpenRead(id, signal) {
    const persistence = ctx.get('sessionPersistence');
    if (persistence === undefined) throw new Error('dsh-lubric: 没有 sessionPersistence 服务');
    const beganAt = Date.now();
    const phases = { stat: 0, read: 0, validate: 0, rows: 0, cached: false };
    /**
     * 用一份事件构造只读会话数据（含投影缓存恢复）。
     * @param {object} header 会话头
     * @param {number} inheritedEventCount 继承事件数
     * @param {object[]} stored 已读事件
     */
    function build(header, inheritedEventCount, stored) {
      const events = [...stored, ...interruptedTurnClosers(stored)];
      const data = new ReadonlyArraySessionData({
        header: structuredClone(header),
        inheritedEventCount,
        events,
      }, service);
      const rows = ctx.get('sessionProjectionCache')?.checkpointRowsFor?.(data) ?? {};
      service.states.restoreFromCheckpoint(data, rows);
      return data;
    }
    /** 输出分阶段报告：让人一眼看出慢在哪一步。 */
    function report(total) {
      const short = id.slice(0, 24);
      const rows = phases.rows;
      const perEvent = rows > 0 ? (phases.read / rows).toFixed(4) : '0';
      const lines = [];
      lines.push('[打开会话] ' + short + '（' + rows.toLocaleString('zh-CN') + ' 条事件）');
      if (phases.cached) {
        lines.push('  · 命中缓存，跳过读取与校验');
        lines.push('  · 合计：' + total + ' 毫秒');
      } else {
        lines.push('  · 查询元数据：' + phases.stat + ' 毫秒');
        lines.push('  · 读取事件：' + phases.read + ' 毫秒（平均每条 ' + perEvent + ' 毫秒）');
        lines.push('  · 校验完整性：' + phases.validate + ' 毫秒');
        lines.push('  · 合计：' + total + ' 毫秒');
        const slowest = phases.read > phases.validate ? '读取事件' : '校验完整性';
        if (total > 1000) {
          lines.push('  → 最耗时的是「' + slowest + '」');
        }
      }
      runtimeLog(lines.join('\n'));
    }
    // 先看缓存：同一会话的 revision（事件条数）没变就直接复用。
    const cached = eventCache.get(id);
    if (cached !== undefined) {
      const stat = await persistence.stat(id);
      if (stat !== undefined && stat.revision === cached.revision) {
        phases.cached = true;
        phases.rows = cached.events.length;
        report(Date.now() - beganAt);
        return build(cached.header, cached.inheritedEventCount, cached.events);
      }
      eventCache.delete(id);
    }
    const statAt = Date.now();
    const stat = await persistence.stat(id);
    if (stat === undefined) {
      const error = new Error('Session not found: ' + id);
      error.name = 'SessionPersistenceNotFoundError';
      throw error;
    }
    phases.stat = Date.now() - statAt;
    const handle = await persistence.open(id, 'read');
    try {
      const readAt = Date.now();
      const read = await handle.read(0);
      phases.read = Date.now() - readAt;
      phases.rows = read.events.length;
      signal?.throwIfAborted();
      const stored = read.events;
      // 完整 surface 校验由原生侧完成：seq 连续性、surfaceOp、sourceEventSeqs 引用、
      // 消息投影与 system head 保护，语义与核心的 validateSessionLog 对齐。
      const native = handle.owner?.native;
      if (native === undefined || typeof native.validateSurfaceAsync !== 'function') {
        throw new Error('dsh-lubric: 原生模块缺少 validateSurfaceAsync，无法替代核心校验');
      }
      const validateAt = Date.now();
      await native.validateSurfaceAsync(handle.target, id);
      phases.validate = Date.now() - validateAt;
      report(Date.now() - beganAt);
      // 缓存（LRU 上限 3 个会话），冻结事件数组避免被调用方改动。
      if (eventCache.size >= EVENT_CACHE_LIMIT) {
        const oldest = eventCache.keys().next().value;
        if (oldest !== undefined) eventCache.delete(oldest);
      }
      eventCache.set(id, {
        revision: stat.revision,
        header: structuredClone(handle.header),
        inheritedEventCount: handle.inheritedEventCount,
        events: Object.freeze([...stored]),
      });
      return build(handle.header, handle.inheritedEventCount, stored);
    } catch (error) {
      runtimeLog('[打开会话失败] ' + id.slice(0, 24) + '：' + (error && error.stack ? error.stack : String(error)));
      throw error;
    } finally {
      await handle.close().catch(() => {});
    }
  }
  service.open = async function open(id, options) {
    if (options?.mode === 'write') return originalOpen.call(this, id, options);
    return fastOpenRead(id, options?.signal);
  };
  service.open.__lubricFast = true;
  return { installed: true };
}