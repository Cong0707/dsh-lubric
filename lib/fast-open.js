/**
 * Sodium 路线：接管 `sessionData` 的读取路径。
 *
 * `sessionData.openRead` 在 `handle.read(0)` 之后会对整份日志做两遍校验和一遍 surface 回放
 * （checkSessionLog 两次 + replaySurfaceEvents），63 万条要 8–10 秒。
 * 数据本身来自我们的存储实现，读取时已按 seq 顺序展开；这里用一次原生校验替代，
 * 跳过重复的两遍 JS 遍历。写路径（openWrite）完全保持原样。
 * @module dsh-lubric/fast-open
 */
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { join } from 'node:path';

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
    signal?.throwIfAborted();
    const persistence = ctx.get('sessionPersistence');
    if (persistence === undefined) throw new Error('dsh-lubric: 没有 sessionPersistence 服务');
    const handle = await persistence.open(id, 'read');
    try {
      const read = await handle.read(0);
      signal?.throwIfAborted();
      const stored = read.events;
      assertContiguous(id, stored);
      const events = [...stored, ...interruptedTurnClosers(stored)];
      const log = {
        header: structuredClone(handle.header),
        inheritedEventCount: handle.inheritedEventCount,
        events,
      };
      const data = new ReadonlyArraySessionData(log, service);
      const rows = ctx.get('sessionProjectionCache')?.checkpointRowsFor?.(data) ?? {};
      service.states.restoreFromCheckpoint(data, rows);
      return data;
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

/**
 * 结构的唯一硬校验：事件必须从 0 连续。
 * 这条检查正是核心两次遍历里最便宜也最关键的一项；其余 envelope 形状由写入侧保证。
 * @param {string} id 会话 id
 * @param {readonly object[]} events 事件数组
 */
function assertContiguous(id, events) {
  for (let index = 0; index < events.length; index++) {
    if (events[index] === null || typeof events[index] !== 'object' || events[index].seq !== index) {
      const error = new Error('session "' + id + '" event at index ' + index + ' has seq '
        + String(events[index]?.seq) + ' (expected ' + index + ')');
      error.name = 'SessionPersistenceCorruptionError';
      throw error;
    }
  }
}