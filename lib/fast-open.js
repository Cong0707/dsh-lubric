/**
 * Sodium 路线：接管 `sessionData` 的只读打开。
 *
 * 核心的 `openRead` 在 `handle.read(0)` 之后对整份日志做两遍校验和一遍 surface 回放，
 * 63 万条要 8–10 秒。这里换成：
 *
 * - **开屏只读窗口**：构造时不读全量，只预读末尾一小段，事件按下标懒加载。
 * - **后台预载**：打开后立刻分片把全量读进来（让出事件循环，不阻塞首屏）。
 * - **原生校验**：surface 语义校验由 Rust 完成（与核心 validateSessionLog 对齐）。
 * - **closers 延迟**：中断恢复的合成事件等后台预载完成后补上。
 *
 * 这样首屏是毫秒级，发送消息时（通常远晚于预载完成）能直接命中缓存瞬间发送。
 * @module dsh-lubric/fast-open
 */
import { appendFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { join } from 'node:path';

/** 运行期诊断：追加到 ~/.dsh/lubric-runtime.log。 */
/** 运行期日志缓冲：同步 appendFileSync 会拖慢事件循环，改成定时异步落盘。 */
const logBuffer = [];
let logTimer = null;

/** 运行期诊断：先放内存，定时异步刷到 ~/.dsh/lubric-runtime.log。 */
function runtimeLog(message) {
  logBuffer.push(new Date().toISOString() + ' ' + message);
  if (logTimer !== null) return;
  logTimer = setTimeout(() => {
    logTimer = null;
    if (logBuffer.length === 0) return;
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    const text = logBuffer.splice(0, logBuffer.length).join('\n') + '\n';
    import('node:fs/promises').then((fs) => fs.appendFile(join(home, 'lubric-runtime.log'), text)).catch(() => {});
  }, 1000);
  logTimer.unref?.();
}

/**
 * 后台校验队列：串行执行。
 *
 * napi 的 AsyncTask 共用 libuv 线程池（默认 4 线程）。后台校验如果并发发起，
 * 会把线程池占满，后续的会话读取只能排队（实测 27 秒）。
 */
let validationQueue = Promise.resolve();

/**
 * 排队执行一次后台校验。
 * @param {Function} task 校验任务（返回 Promise）
 */
function enqueueValidation(task) {
  validationQueue = validationQueue.then(task, task).catch(() => {});
  return validationQueue;
}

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
 * 懒加载事件数组。
 *
 * 对外表现为类数组：length 是总数，下标、slice、展开、迭代都可用。
 * 未命中的下标会同步读一个窗口（500 条），保证调用方拿到完整语义；
 * 后台预载则会分片把窗口填满，让后续访问变成纯内存命中。
 */
class LazyEvents {
  /**
   * @param {object} options
   * @param {object} options.native 原生模块
   * @param {string} options.dbPath 数据库路径
   * @param {string} options.id 会话 id
   * @param {number} options.total 事件总条数
   * @param {object[]} options.window 已预读的事件（末尾窗口）
   */
  constructor(options) {
    this.native = options.native;
    this.dbPath = options.dbPath;
    this.id = options.id;
    this.count = options.total;
    /** @type {Map<number, object>} 已解析事件 */
    this.cache = new Map();
    /** @type {Set<number>} 预载中跳过标记 */
    this.loading = new Set();
    const base = options.total - options.window.length;
    for (let index = 0; index < options.window.length; index++) {
      this.cache.set(base + index, options.window[index]);
    }
  }

  get length() { return this.count; }

  /**
   * 取一条事件。
   * @param {number} index 下标
   * @returns {object|undefined} 事件
   */
  at(index) {
    if (typeof index !== 'number' || index < 0 || index >= this.count) return undefined;
    const hit = this.cache.get(index);
    if (hit !== undefined) return hit;
    this.loadWindow(Math.max(0, index - 250), Math.min(this.count, index + 250));
    return this.cache.get(index);
  }

  /**
   * 读一个窗口并解析。
   * @param {number} from 起始（含）
   * @param {number} to 结束（不含）
   */
  loadWindow(from, to) {
    if (to <= from) return;
    const { ends, text } = this.native.sqliteReadWindow(this.dbPath, this.id, from, to);
    const buffer = Buffer.from(text);
    const table = new Uint32Array(ends.buffer, ends.byteOffset, ends.byteLength / 4);
    let start = 0;
    for (let index = 0; index < table.length; index++) {
      this.cache.set(from + index, JSON.parse(buffer.subarray(start, table[index]).toString('utf8')));
      start = table[index];
    }
  }

  /**
   * 切片：只读需要的范围，不展开全量。
   * @param {number} from 起始（含）
   * @param {number} to 结束（不含）
   * @returns {object[]} 该范围的事件
   */
  slice(from = 0, to = this.count) {
    const out = [];
    for (let index = from; index < to; index++) {
      const hit = this.cache.get(index);
      if (hit !== undefined) { out.push(hit); continue; }
      // 缺一段就补一段，避免逐条查询。
      this.loadWindow(index, Math.min(this.count, index + 500));
      out.push(this.cache.get(index));
    }
    return out;
  }

  /**
   * 后台分片预载：把全量读进缓存，期间让出事件循环。
   * @param {number} chunk 每片条数
   */
  async preload(chunk = 1000) {
    // 一次让 Rust 把全量读成文本（SQL 只查一遍，约几百毫秒），
    // 再分块解析并让出事件循环。逐块 SQL 查询会把预载拖到十几秒。
    let ends;
    let text;
    try {
      // 异步读：同步读会占住主线程 1.8 秒，连续打开多个会话时页面 JS 都加载不动。
      ({ ends, text } = await this.native.readEventsAsync('sqlite', this.dbPath, this.id));
    } catch (error) {
      // 后端不是 SQLite 时退回逐块窗口读取。
      for (let from = 0; from < this.count; from += chunk) {
        const to = Math.min(this.count, from + chunk);
        this.loadWindow(from, to);
        await new Promise((resolve) => setImmediate(resolve));
      }
      return;
    }
    const buffer = Buffer.from(text);
    const table = new Uint32Array(ends.buffer, ends.byteOffset, ends.byteLength / 4);
    let start = 0;
    let index = 0;
    while (index < table.length) {
      const blockEnd = Math.min(table.length, index + chunk);
      for (; index < blockEnd; index++) {
        if (!this.cache.has(index)) {
          this.cache.set(index, JSON.parse(buffer.subarray(start, table[index]).toString('utf8')));
        }
        start = table[index];
      }
      await new Promise((resolve) => setImmediate(resolve));
    }
  }

  /**
   * 追加合成事件（中断恢复的 closers 在预载完成后补上）。
   * @param {object[]} events 合成事件
   */
  append(events) {
    for (const event of events) {
      this.cache.set(this.count, event);
      this.count += 1;
    }
  }

  /**
   * 迭代器：展开（[...events]）与 for-of 都要它。
   * 未命中的下标会按窗口同步补读，后台预载完成后则全部命中。
   */
  *[Symbol.iterator]() {
    let index = 0;
    while (index < this.count) {
      if (this.cache.has(index)) { yield this.cache.get(index); index += 1; continue; }
      // 一次补一大块，避免逐条查询把展开拖到十几秒。
      const blockEnd = Math.min(this.count, index + 5000);
      this.loadWindow(index, blockEnd);
      while (index < blockEnd) {
        yield this.cache.get(index);
        index += 1;
      }
    }
  }

  /**
   * 追加一条事件（可变数据类会调用 events.push）。
   * @param {object} event 事件
   */
  push(event) {
    this.cache.set(this.count, event);
    this.count += 1;
  }

  /** 全量数组（仅在需要快照时调用）。 */
  toArray() {
    const out = new Array(this.count);
    let index = 0;
    while (index < this.count) {
      if (this.cache.has(index)) { out[index] = this.cache.get(index); index += 1; continue; }
      const blockEnd = Math.min(this.count, index + 5000);
      this.loadWindow(index, blockEnd);
      while (index < blockEnd) {
        out[index] = this.cache.get(index);
        index += 1;
      }
    }
    return out;
  }
}

/**
 * 读一段窗口并解析成普通数组。
 * @param {object} native 原生模块
 * @param {string} dbPath 数据库路径
 * @param {string} id 会话 id
 * @param {number} from 起始（含）
 * @param {number} to 结束（不含）
 * @returns {object[]} 事件
 */
function readWindowEvents(native, dbPath, id, from, to) {
  const { ends, text } = native.sqliteReadWindow(dbPath, id, from, to);
  const buffer = Buffer.from(text);
  const table = new Uint32Array(ends.buffer, ends.byteOffset, ends.byteLength / 4);
  const events = new Array(table.length);
  let start = 0;
  for (let index = 0; index < table.length; index++) {
    events[index] = JSON.parse(buffer.subarray(start, table[index]).toString('utf8'));
    start = table[index];
  }
  return events;
}

/**
 * 只扫尾部求中断恢复 closers。
 *
 * 核心的 interruptedTurnClosers 会 `for (const event of events)` 遍历全量；
 * 懒加载迭代器在预载完成前每 5000 条同步查一次库，63 万条要十几秒，
 * 打开会话就把主线程钉死，正在跑的 agent 流式接收一起停住。
 *
 * 语义等价的做法：先倒着找最后一个 turn 边界。
 * - 最后一个边界是 turn/end：没有 open turn，closers 必然为空；
 * - 是 turn/start：只把从它到末尾的事件交给核心函数（函数从空状态开始，
 *   turn/start 会重置 pending 状态，截断不改变结果）。
 * @param {object} native 原生模块
 * @param {string} dbPath 数据库路径
 * @param {string} id 会话 id
 * @param {number} total 事件总数
 * @param {Function} interruptedTurnClosers 核心的 closers 构造函数
 * @returns {object[]} 合成的收尾事件
 */
function tailClosers(native, dbPath, id, total, interruptedTurnClosers) {
  let high = total;
  let span = 500;
  while (high > 0) {
    const from = Math.max(0, high - span);
    const events = readWindowEvents(native, dbPath, id, from, high);
    for (let index = events.length - 1; index >= 0; index--) {
      const type = events[index].type;
      if (type === 'turn/end') return [];
      if (type === 'turn/start') {
        const tail = readWindowEvents(native, dbPath, id, from + index, total);
        return interruptedTurnClosers(tail);
      }
    }
    high = from;
    span *= 4;
  }
  return [];
}

/**
 * 把 LazyEvents 包装成可下标访问的类数组。
 * @param {LazyEvents} lazy 懒加载实例
 * @returns {LazyEvents & { [n: number]: object }} 代理数组
 */
function asArray(lazy) {
  return new Proxy(lazy, {
    get(target, prop, receiver) {
      if (prop === 'slice') return (from, to) => target.slice(from, to);
      if (prop === 'push') return (event) => target.push(event);
      if (prop === 'length') return target.length;
      if (typeof prop === 'string' && /^(0|[1-9][0-9]*)$/.test(prop)) return target.at(Number(prop));
      return Reflect.get(target, prop, receiver);
    },
  });
}

/**
 * 接管 `sessionData.open`：只读打开走懒加载，写打开保持原样。
 * @param {object} ctx 插件上下文
 * @returns {Promise<object>} 状态（用于诊断）
 */
export async function installFastOpen(ctx) {
  const service = ctx.get('sessionData');
  if (service === undefined) throw new Error('dsh-lubric: 没有 sessionData 服务可接管');
  if (service.open && service.open.__lubricFast === true) return { installed: false, reason: 'already' };

  const sessionData = await loadDshModule('@deepseek-ai/dsh-session-data');
  const session = await loadDshModule('@deepseek-ai/dsh-session');
  const ReadonlyArraySessionData = sessionData.ReadonlyArraySessionData;
  const interruptedTurnClosers = session.interruptedTurnClosers;
  if (typeof ReadonlyArraySessionData !== 'function') throw new Error('dsh-lubric: 取不到 ReadonlyArraySessionData');
  if (typeof interruptedTurnClosers !== 'function') throw new Error('dsh-lubric: 取不到 interruptedTurnClosers');

  const originalOpen = service.open;

  /**
   * 快速只读打开：只读窗口 + 后台预载。
   * @param {string} id 会话 id
   * @param {AbortSignal|undefined} signal 取消信号
   * @returns {Promise<object>} 会话数据
   */
  async function fastOpen(id, signal, write) {
    const persistence = ctx.get('sessionPersistence');
    const impl = persistence?.__lubricImpl;
    if (impl === undefined) throw new Error('dsh-lubric: 没有接管实例可用的持久化实现');
    const beganAt = Date.now();

    const stat = await impl.stat(id);
    if (stat === undefined) {
      const error = new Error('Session not found: ' + id);
      error.name = 'SessionPersistenceNotFoundError';
      throw error;
    }
    let total = typeof stat.eventCount === 'number'
      ? stat.eventCount
      : Number(String(stat.revision ?? '').split(':')[1] ?? 0);
    const dbPath = impl.targetOf?.(id);
    if (dbPath === undefined) {
      const error = new Error('Session not found: ' + id);
      error.name = 'SessionPersistenceNotFoundError';
      throw error;
    }
    const native = impl.native;
    if (native === undefined || typeof native.readEvents !== 'function') {
      throw new Error('dsh-lubric: 原生模块缺少读取接口');
    }

    if (impl.backend !== 'sqlite') {
      // JSONL 后端没有 SQLite 分段索引，窗口读用不了：直接全量读成全量数组。
      const handle = write ? await impl.open(id, 'write') : await impl.open(id, 'read');
      let read;
      try {
        read = await handle.read(0);
      } catch (error) {
        if (!write) await handle.close().catch(() => {});
        throw error;
      }
      if (!write) await handle.close().catch(() => {});
      const events = read.events;
      const closers = interruptedTurnClosers(events);
      for (const closer of closers) events.push(closer);
      if (write && closers.length > 0) await handle.append(closers);
      const log = { header: structuredClone(handle.header), inheritedEventCount: handle.inheritedEventCount ?? 0, events };
      let data;
      if (write) {
        data = new sessionData.ArraySessionData(log, service);
        let storedCount = events.length;
        data.handle = handle;
        data.storedCount = storedCount;
        data.flush = function flush() {
          const target = handle;
          if (target === undefined) return Promise.resolve();
          return this.serial(async () => {
            const suffix = this.snapshotEvents(storedCount);
            if (suffix.length > 0) await target.append(suffix);
            storedCount += suffix.length;
          });
        };
        data.close = function close() { return this.closing ??= this.serial(() => handle.close()); };
        data.serial = function serial(operation) {
          const queue = this.queue ?? (this.queue = Promise.resolve());
          const run = queue.then(operation);
          this.queue = run.then(() => void 0, () => void 0);
          return run;
        };
      } else {
        data = new ReadonlyArraySessionData(log, service);
      }
      const rows = ctx.get('sessionProjectionCache')?.checkpointRowsFor?.(data) ?? {};
      service.states.restoreFromCheckpoint(data, rows);
      runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 首屏就绪（JSONL ' + events.length.toLocaleString('zh-CN')
        + ' 条，总计 ' + (Date.now() - beganAt) + ' 毫秒）');
      signal?.throwIfAborted();
      return data;
    }

    const readAt = Date.now();
    // 该会话若已有全量解析缓存（之前的打开预载过 / 冷读过），直接复用事件对象、只拷引用。
    // 同一会话常被反复打开（读 + 写多次）；每次整段 JSON.parse 会让堆翻倍、GC 卡顿。
    const cached = impl._eventCache instanceof Map ? impl._eventCache.get(id) : undefined;
    const cachedUsable = cached !== undefined && cached.count > 0 && cached.count <= total
      && cached.events[cached.count - 1]?.seq === cached.count - 1;
    let lazy = null;
    let events;
    if (cachedUsable && cached.count === total) {
      events = cached.events.slice();
    } else if (cachedUsable) {
      // 有解析缓存但磁盘多出新事件：走句柄读，内部只解析新增后缀并更新缓存。
      const handle0 = await impl.open(id, 'read');
      try {
        events = (await handle0.read(0)).events;
      } finally {
        await handle0.close().catch(() => {});
      }
      total = events.length;
    } else {
      // 两种打开都只读末尾窗口；首屏几十毫秒返回，全量在后台预载。
      const windowSize = Math.min(total, 200);
      lazy = new LazyEvents({ native, dbPath, id, total, window: [] });
      if (total > 0) {
        const window = readWindowEvents(native, dbPath, id, total - windowSize, total);
        // 键用事件自己的 seq：窗口返回条数少于预期时（统计与磁盘不一致）也不会错位。
        for (const event of window) lazy.cache.set(event.seq, event);
      }
      events = asArray(lazy);
    }
    const readMs = Date.now() - readAt;
    const parseMs = 0;

    // 中断恢复 closers：必须在返回前同步合并。
    // seq 与 events.length 绑定，异步补齐会让第一批新事件先占号，closers 再 push 就撞 seq，
    // 投影推进时报 missing seq（历史加载失败）。
    // 核心的 interruptedTurnClosers 走全量，63 万条十几秒；tailClosers 只扫尾部 turn，毫秒级。
    const closersAt = Date.now();
    const closers = tailClosers(native, dbPath, id, total, interruptedTurnClosers);
    for (const closer of closers) events.push(closer);
    const closersMs = Date.now() - closersAt;

    // 写句柄：append/close 需要它（写路径）。
    const handle = write ? await impl.open(id, 'write') : undefined;
    // 写路径的 closers 必须落盘（官方 openWrite 语义），否则磁盘与内存长度永久错位。
    if (write && closers.length > 0) await handle.append(closers);
    const log = { header: structuredClone(stat.header), inheritedEventCount: stat.inheritedEventCount ?? 0, events };
    let data;
    if (write) {
      data = new sessionData.ArraySessionData(log, service);
      // 起始落盘位置含刚补/刚写的 closers：flush 只取这之后的新事件。
      let storedCount = events.length;
      data.handle = handle;
      data.storedCount = storedCount;
      data.flush = function flush() {
        const target = handle;
        if (target === undefined) return Promise.resolve();
        return this.serial(async () => {
          const suffix = this.snapshotEvents(storedCount);
          if (suffix.length > 0) await target.append(suffix);
          storedCount += suffix.length;
        });
      };
      data.close = function close() {
        return this.closing ??= this.serial(() => handle.close());
      };
      data.serial = function serial(operation) {
        const queue = this.queue ?? (this.queue = Promise.resolve());
        const run = queue.then(operation);
        this.queue = run.then(() => void 0, () => void 0);
        return run;
      };
    } else {
      data = new ReadonlyArraySessionData(log, service);
    }

    const rowsAt = Date.now();
    const rows = ctx.get('sessionProjectionCache')?.checkpointRowsFor?.(data) ?? {};
    const rowsMs = Date.now() - rowsAt;
    service.states.restoreFromCheckpoint(data, rows);
    const restoreMs = Date.now() - rowsAt;

    // 后台预载：读完后把懒加载数组换成真数组。
    // 之前发送消息时第一个全量快照要逐窗口查库（63 万条数秒），换成数组后
    // 全量展开变成普通数组复制，流式接收期间不再被这种同步大操作顶住。
    void (async () => {
      if (lazy === null) return;
      try {
        await lazy.preload();
        const snapshot = lazy.toArray();
        data.events = snapshot;
        data.eventsSnapshot = void 0;
        lazy.cache.clear();
        if (impl._eventCache instanceof Map) {
          // 只缓存持久化前缀（closers 是合成事件，不入缓存）。
          impl._eventCache.delete(id);
          impl._eventCache.set(id, { count: total, events: snapshot.slice(0, total) });
          let totalCached = 0;
          for (const entry of impl._eventCache.values()) totalCached += entry.count;
          while (totalCached > 500000 && impl._eventCache.size > 1) {
            const firstKey = impl._eventCache.keys().next().value;
            const first = impl._eventCache.get(firstKey);
            impl._eventCache.delete(firstKey);
            totalCached -= first.count;
          }
        }
        runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 后台预载完成（' + snapshot.length.toLocaleString('zh-CN') + ' 条，' + (Date.now() - readAt) + ' 毫秒）');
      } catch (error) {
        runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 后台预载失败：' + (error && error.stack ? error.stack : String(error)));
      }
    })();

    // 后台：原生校验（不阻塞）。
    void (async () => {
      try {
        await enqueueValidation(() => native.validateSurfaceAsync(dbPath, id));
        runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 校验完成（总计 ' + (Date.now() - beganAt) + ' 毫秒）');
      } catch (error) {
        runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 后台校验失败：' + (error && error.stack ? error.stack : String(error)));
      }
    })();

    runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 首屏就绪（' + total.toLocaleString('zh-CN') + ' 条，读取 '
      + readMs + ' 毫秒，closers ' + closers.length + ' 条 ' + closersMs + ' 毫秒，投影行 ' + rowsMs
      + ' 毫秒 + 恢复 ' + restoreMs + ' 毫秒，总计 ' + (Date.now() - beganAt) + ' 毫秒）');
    signal?.throwIfAborted();
    return data;
  }
  service.open = async function open(id, options) {
    return fastOpen(id, options?.signal, options?.mode === 'write');
  };
  service.open.__lubricFast = true;
  return { installed: true };
}
