/**
 * 统一存储后端：JSONL 与 SQLite 共用同一套接口。
 *
 * 区别只在 `this.backend`：它由原生侧的 detectBackend 决定，
 * 之后所有读写都走同一组原生入口（readEvents / appendEvents / listSessions / statSession），
 * 后端差异不再泄漏到 JS。
 * @module dsh-lubric/backend
 */
import { appendFileSync, existsSync, mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { loadNative } from './native.js';

/**
 * 运行期诊断：追加到 ~/.dsh/lubric-runtime.log。
 *
 * 只在排查「加载慢/没落盘」时用：谁被调用、耗时多少、抛了什么，
 * 全都落文件，不依赖终端能不能看见。
 * @param {string} message 诊断内容
 */
/** 运行期日志缓冲：同步 appendFileSync 会在每个事件上做磁盘写，拖慢流式接收。 */
const logBuffer = [];
let logTimer = null;

/**
 * 运行期诊断：先放内存，定时异步刷到 ~/.dsh/lubric-runtime.log。
 * @param {string} message 诊断内容
 */
function runtimeLog(message) {
  logBuffer.push(new Date().toISOString() + ' ' + message);
  if (logTimer !== null) return;
  logTimer = setTimeout(() => {
    logTimer = null;
    if (logBuffer.length === 0) return;
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    const text = logBuffer.splice(0, logBuffer.length).join('\n') + '\n';
    // 异步落盘：不阻塞事件循环。
    import('node:fs/promises').then((fs) => fs.appendFile(join(home, 'lubric-runtime.log'), text)).catch(() => {});
  }, 1000);
  logTimer.unref?.();
}

// 读出的数组是新构造的，没有冻结；如实声明 detached，不冒充 shared-frozen。
const EVENT_STATE = 'detached';

/**
 * 把原生返回的偏移表与明文解成事件数组。
 * 必须逐行 toString：整块转字符串会撞 V8 的 512 MB 上限。
 * @param {Buffer} ends 每行结束偏移（u32 小端）
 * @param {Buffer} text 拼接明文
 * @returns {object[]}
 */
/** 单个路径段里可以原样保留的字符。 */
const SAFE_SEGMENT = /^[A-Za-z0-9._-]$/;

/**
 * 把一个字符串编码成单个安全路径段，与宿主后端逐字一致。
 * 规则不能自创：路径算错一个字节就找不到会话。
 * @param {string} raw 原始字符串（不能为空）
 * @returns {string}
 */
function encodeSegment(raw) {
  if (raw.length === 0) throw new Error('cannot encode an empty path segment');
  if (raw === '.') return '~002E';
  if (raw === '..') return '~002E~002E';
  let out = '';
  for (let i = 0; i < raw.length; i++) {
    const code = raw.charCodeAt(i);
    const ch = String.fromCharCode(code);
    out += ch !== '~' && SAFE_SEGMENT.test(ch) ? ch : '~' + code.toString(16).toUpperCase().padStart(4, '0');
  }
  return out;
}

/**
 * 项目路径对应的可读目录名：分隔符压成 `-`，其余不安全字符 `~XXXX`，首尾各两个连字符。
 * 与宿主后端逐字一致。
 * @param {string} cwd 项目目录
 * @returns {string}
 */
function projectKey(cwd) {
  if (cwd.length === 0) throw new Error('cannot encode an empty project path');
  let readable = '';
  let separatorRun = false;
  for (let i = 0; i < cwd.length; i++) {
    const code = cwd.charCodeAt(i);
    const ch = String.fromCharCode(code);
    if (ch === '/' || ch === '\\' || ch === ':') {
      if (!separatorRun) readable += '-';
      separatorRun = true;
    } else if (ch !== '~' && SAFE_SEGMENT.test(ch)) {
      readable += ch;
      separatorRun = false;
    } else {
      readable += '~' + code.toString(16).toUpperCase().padStart(4, '0');
      separatorRun = false;
    }
  }
  const slug = readable.replace(/^-+/, '') || 'root';
  return '--' + slug.slice(0, 251) + '--';
}

/** header 行的物理形态（与宿主编码逐字段一致）。 */
function headerLine(header) {
  const line = { type: 'session', version: 4, id: header.id, createdAt: header.createdAt };
  if (header.cwd !== undefined) line.cwd = header.cwd;
  if (header.parentSession !== undefined) line.parentSession = header.parentSession;
  line.isSeeded = header.isSeeded === true;
  if (header.origin !== undefined) line.origin = header.origin;
  line.delegationDepth = header.delegationDepth ?? 0;
  if (header.agentPreset !== undefined) line.agentPreset = header.agentPreset;
  return JSON.stringify(line);
}

/**
 * 快照的变更令牌。官方定义为 opaque：同一实例内可比即可。
 * 事件数变了就说明日志变了，这已足够支撑派生缓存失效。
 * @param {{eventCount?: number}} record 原生返回的记录
 * @returns {string}
 */
function revisionOf(record) {
  return typeof record.eventCount === 'number' ? 'events:' + String(record.eventCount) : 'unknown';
}

/**
 * 解析原生 statSession 的返回值。
 *
 * SQLite 返回 `{header, eventCount, inheritedEventCount}`；
 * JSONL 直接返回 header 对象本身（没有包装）。之前都按 SQLite 的格式解析，
 * JSONL 下 header 变成 undefined，后续 `snapshot.header.id` 直接 TypeError。
 * @param {string} raw 原生返回的 JSON 文本
 * @param {string} backend 后端类型
 * @returns {{header: object, eventCount: number|undefined, inheritedEventCount: number}}
 */
function parseStat(raw, backend) {
  const parsed = JSON.parse(raw);
  if (backend !== 'sqlite') {
    return { header: parsed, eventCount: undefined, inheritedEventCount: 0 };
  }
  const header = typeof parsed.header === 'string' ? JSON.parse(parsed.header) : parsed.header;
  return {
    header,
    eventCount: typeof parsed.eventCount === 'number' ? parsed.eventCount : undefined,
    inheritedEventCount: parsed.inheritedEventCount ?? 0,
  };
}

/** 句柄已关闭：官方约定所有操作都以这个错误拒绝。 */
function closedError() {
  const error = new Error('session handle is closed');
  error.name = 'SessionHandleClosedError';
  return error;
}

/** 只读句柄上的写操作。 */
function readOnlyError(id) {
  const error = new Error('session "' + id + '" was opened for reading');
  error.name = 'SessionReadOnlyError';
  return error;
}

function decodeEvents(ends, text) {
  const count = ends.length / 4;
  const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
  const events = new Array(count);
  let start = 0;
  for (let i = 0; i < count; i++) {
    events[i] = JSON.parse(text.toString('utf8', start, table[i]));
    start = table[i];
  }
  return events;
}

/**
 * 每让出一次事件循环之前解析的事件条数。
 * 官方 SQLite 后端在 store.read 里每 CODEC_GROUP_EVENTS（256）条 await setImmediate() 一次；
 * 这里保持同样的让出节奏，全量读不会长时间占住主线程。
 */
const DECODE_YIELD_EVERY = 256;

/** 全量解析缓存的总事件数上限（超过按 LRU 淘汰）。 */
const EVENT_CACHE_LIMIT = 500000;

/**
 * 分块解析事件，定期让出事件循环（与官方 SQLite 后端的让出节奏一致）。
 * @param {Buffer} ends 偏移表（每事件 u32 结束偏移）
 * @param {Buffer} text 事件 JSON 文本
 * @param {AbortSignal|undefined} signal 取消信号
 * @returns {Promise<object[]>}
 */
async function decodeEventsChunked(ends, text, signal) {
  const count = ends.length / 4;
  const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
  const events = new Array(count);
  let start = 0;
  for (let i = 0; i < count; i++) {
    events[i] = JSON.parse(text.toString('utf8', start, table[i]));
    start = table[i];
    if ((i + 1) % DECODE_YIELD_EVERY === 0) {
      signal?.throwIfAborted();
      await new Promise((resolve) => setImmediate(resolve));
    }
  }
  signal?.throwIfAborted();
  return events;
}

/**
 * 写入事件解析缓存（总事件数上限 EVENT_CACHE_LIMIT，LRU 淘汰）。
 * @param {Map} cache 缓存表
 * @param {string} key 会话 key
 * @param {number} count 事件数
 * @param {object[]} events 事件数组（存一份自己的数组，调用方那份可自由改动）
 */
function storeEventCache(cache, key, count, events) {
  if (!(cache instanceof Map)) return;
  cache.delete(key);
  cache.set(key, { count, events: events.slice() });
  let totalCached = 0;
  for (const entry of cache.values()) totalCached += entry.count;
  while (totalCached > EVENT_CACHE_LIMIT && cache.size > 1) {
    const firstKey = cache.keys().next().value;
    const first = cache.get(firstKey);
    cache.delete(firstKey);
    totalCached -= first.count;
  }
}

/**
 * 创建一个后端无关的持久化实现。
 * @param {object} config 插件配置
 * @param {{provide?: boolean}} options 是否注册服务
 * @returns {Function}
 */
export function createBackend(config, options = {}) {
  const provide = options.provide !== false;
  return class LubricPersistence {
    constructor(ctx) {
      this.ctx = ctx;
      this.config = config;
      this.root = config.root;
      const native = loadNative();
      if (native === null) throw new Error('dsh-lubric: 需要原生模块');
      this.native = native;
      // 后端类型只探测一次：它是部署形态，不是每个会话的差异。
      this.backend = native.detectBackend(this.root);
      this.dbPath = join(this.root, '.segments', 'sessions.sqlite');
      this.writers = new Map();
      /** 全量解析缓存（按会话 id）：重复 read(0) 只解析新增后缀。 */
      this._eventCache = new Map();
      if (provide && typeof ctx.reflect?.provide === 'function') ctx.reflect.provide('sessionPersistence', this);
      // 宿主逐条投递已发布事件、在 flush 上要屏障、在 disposed 上收尾。
      // 不装这三个监听器，事件就只停在内存里，磁盘一个字节都不动。
      ctx.effect(() => {
        const offEvent = ctx.on('session/event', (session, event) => {
          const writer = this.writers.get(session.id);
          if (writer === undefined) return;
          writer.enqueueLive(event, (error) => {
            ctx.logger?.warn?.('[dsh-lubric] 会话 "' + session.id + '" 的后台写入失败（事件已保留待重试）：' + String(error));
          }, session);
        });
        const offFlush = ctx.on('session/flush', (session) => {
          const writer = this.writers.get(session.id);
          if (writer === undefined) return undefined;
          return (async () => { await writer.drainLive(); await writer.flush(); })();
        });
        const offDisposed = ctx.on('session/disposed', (session) => {
          const writer = this.writers.get(session.id);
          if (writer === undefined) return;
          writer.close().catch((error) => {
            ctx.logger?.warn?.('[dsh-lubric] 会话 "' + session.id + '" 的收尾写入失败：' + String(error));
          });
        });
        return () => { offEvent(); offFlush(); offDisposed(); };
      }, 'dsh-lubric live routing');
    }

    /** 该后端下某个会话的读写目标路径。 */
    targetOf(id) {
      if (this.backend === 'sqlite') return this.dbPath;
      return this.findJsonlLog(id);
    }

    /** 在存储根目录里找某个会话的 JSONL 日志。 */
    findJsonlLog(id) {
      const dirName = encodeSegment(id);
      let projects;
      try { projects = readdirSync(this.root); } catch { return undefined; }
      for (const project of projects) {
        if (project.startsWith('.')) continue;
        const dir = join(this.root, project, dirName);
        if (!existsSync(dir)) continue;
        const log = join(dir, 'session.v4.jsonl.zstd');
        if (existsSync(log)) return log;
      }
      return undefined;
    }

    async list() {
      const buffer = this.native.listSessions(this.backend, this.root);
      const lines = buffer.toString('utf8').split('\n');
      const records = [];
      for (const line of lines) {
        if (line.trim().length === 0) continue;
        const record = JSON.parse(line);
        const header = typeof record.header === 'string' ? JSON.parse(record.header) : record.header;
        records.push({
          header,
          revision: revisionOf(record),
          ...(typeof record.eventCount === 'number' ? { eventCount: record.eventCount } : {}),
        });
      }
      return records;
    }

    async stat(id) {
      const target = this.targetOf(id);
      if (target === undefined) return undefined;
      const raw = this.native.statSession(this.backend, target, id);
      if (raw === null || raw === undefined) return undefined;
      const st = parseStat(raw, this.backend);
      return {
        header: st.header,
        revision: typeof st.eventCount === 'number' ? 'events:' + String(st.eventCount) : 'unknown',
        ...(typeof st.eventCount === 'number' ? { eventCount: st.eventCount } : {}),
        ...(this.backend === 'sqlite' ? { inheritedEventCount: st.inheritedEventCount } : {}),
      };
    }

    async open(id, access) {
      const beganAt = Date.now();
      runtimeLog('[打开会话] ' + id.slice(0, 24) + ' 开始（' + access + '）');
      let target = this.targetOf(id);
      // 库里没有、磁盘上有：按需迁移（SQLite 后端）。
      if (target === undefined && this.backend === 'sqlite') {
        const imported = this.importFromJsonl(id);
        if (imported) target = this.dbPath;
      }
      if (target === undefined) {
        const error = new Error('Session not found: ' + id);
        error.name = 'SessionPersistenceNotFoundError';
        throw error;
      }
      const raw = this.native.statSession(this.backend, target, id);
      if (raw === null || raw === undefined) {
        const error = new Error('Session not found: ' + id);
        error.name = 'SessionPersistenceNotFoundError';
        throw error;
      }
      const st = parseStat(raw, this.backend);
      const header = st.header;
      runtimeLog('[打开会话] ' + id.slice(0, 24) + '：查询元数据 ' + (Date.now() - beganAt) + ' 毫秒');
      const handle = new Handle(this, id, target, header, access, st.inheritedEventCount);
      if (access === 'write') {
        if (this.writers.has(id)) {
          const error = new Error('session "' + id + '" is already owned by another write handle');
          error.name = 'SessionAlreadyOwnedError';
          throw error;
        }
        // 写句柄必须知道已落盘的条数：先读一遍，之后的 append 以此为起点校验。
        await handle.materializeForWrite();
        this.writers.set(id, handle);
      }
      return handle;
    }

    /** 把磁盘上的 JSONL 会话导入 SQLite（仅在 SQLite 后端下使用）。 */
    importFromJsonl(id) {
      const logPath = this.findJsonlLog(id);
      if (logPath === undefined) return false;
      const { ends, text } = this.native.readEvents('jsonl', logPath, '');
      const rows = ends.length / 4;
      if (rows < 1) return false;
      const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
      const headerLine = text.toString('utf8', 0, table[0]);
      const header = JSON.parse(headerLine);
      const bare = id.startsWith('session-') ? id : 'session-' + id;
      if (header.id !== id && header.id !== bare) return false;
      const slices = [];
      for (let i = 1; i < rows; i++) {
        slices.push(text.subarray(table[i - 1], table[i]));
        slices.push(Buffer.from('\n'));
      }
      this.native.sqliteImportSession(this.dbPath, id, Buffer.from(headerLine, 'utf8'), Buffer.concat(slices));
      return true;
    }

    async create(header, options = {}) {
      // 官方契约：id 已存在时以 SessionAlreadyExistsError 拒绝。
      if (await this.stat(header.id) !== undefined) {
        const error = new Error('session "' + header.id + '" already exists');
        error.name = 'SessionAlreadyExistsError';
        throw error;
      }
      // 官方契约：seeded 会话必须在创建时给出精确的继承前缀长度。
      const inherited = options.inheritedEventCount ?? 0;
      if (header.isSeeded === true && inherited === 0) {
        throw new Error('seeded session header requires an inherited event count');
      }
      if (this.backend === 'sqlite') {
        // header 必须是纯 header：官方 SQLite 后端用严格 schema 解析 header，多出的
        // inheritedEventCount 字段会被判为损坏并从会话列表里 omit（12-22 卸载后暴露）。
        this.native.sqliteCreateSession(this.dbPath, Buffer.from(JSON.stringify(header), 'utf8'), inherited);
        return this.open(header.id, 'write');
      }
      // JSONL：新建会话就是写一个只含 header 帧的日志文件。
      const project = header.cwd === undefined || header.cwd === null ? '_no-cwd' : projectKey(header.cwd);
      const dir = join(this.root, project, encodeSegment(header.id));
      mkdirSync(dir, { recursive: true });
      const log = join(dir, 'session.v4.jsonl.zstd');
      // 追加路径要求文件已存在（它不创建文件，避免拼错路径时静默造出空会话）。
      if (!existsSync(log)) writeFileSync(log, '');
      const line = headerLine(header);
      const created = this.native.appendEvents('jsonl', log, '', Buffer.from(line + '\n', 'utf8'));
      if (created !== 1) throw new Error('dsh-lubric: 写会话 header 失败');
      return this.open(header.id, 'write');
    }

    /**
     * 服务级刷新：宿主在关闭或检查点时会调它。
     * 必须遍历每个活跃写句柄——空实现意味着这些会话的缓冲永远不会落盘。
     */
    async flush() {
      const handles = [...this.writers.values()];
      const results = await Promise.allSettled(handles.map((handle) => handle.flush()));
      const failures = results.filter((result) => result.status === 'rejected');
      if (failures.length > 0) {
        throw new AggregateError(failures.map((failure) => failure.reason), 'SQLite flush failed');
      }
    }
  };
}

/** 会话句柄：读走原生全量路径，写走原生增量路径。 */
class Handle {
  constructor(owner, id, target, header, access, inheritedEventCount = 0) {
    this.owner = owner;
    this.id = id;
    this.target = target;
    this.header = header;
    this.access = access;
    /** 从 fork 父会话继承的事件前缀长度；由存储元数据给出，不在事件日志里。 */
    this.inheritedEventCount = inheritedEventCount;
    this._closed = false;
    this._all = null;
    /** 全量物化的进行中任务：并发 read(0) 共用一次解析。 */
    this._materializePromise = undefined;
    this._written = 0;
    /** 实时投递进来、还没落盘的事件。 */
    this._buffered = [];
    this._timer = undefined;
    /** 一次 drain 失败后暂停定时器，等下一次显式 flush 重试并报错。 */
    this._paused = false;
  }

  /**
   * 全量读出：原生侧完成读取与解压，这里逐行解析。
   * JSONL 日志的第 0 行是会话 header，不是事件，必须剔除——它不参与事件序号。
   */
  async _materializeAll(signal) {
    if (this._all !== null) return this._all;
    const writtenBefore = this._written;
    let run = this._materializePromise;
    let owner = false;
    if (run === undefined) {
      owner = true;
      run = (async () => {
        const native = this.owner.native;
        // 有解析缓存时先看能否只读新增后缀：避免每次打开都整段读库——
        // 大文本缓冲反复分配会把 GC 顶到停顿几百毫秒。
        const cache = this.owner._eventCache;
        const cacheKey = this.id || this.target;
        const cached = cache instanceof Map ? cache.get(cacheKey) : undefined;
        if (cached !== undefined && cached.count > 0
          && cached.events[cached.count - 1]?.seq === cached.count - 1
          && typeof this.owner.stat === 'function') {
          let total;
          try {
            const st = await this.owner.stat(this.id);
            total = typeof st?.eventCount === 'number' ? st.eventCount : undefined;
          } catch { total = undefined; }
          if (typeof total === 'number' && total >= cached.count) {
            if (total === cached.count) return cached.events.slice();
            const suffixCount = total - cached.count;
            if (suffixCount <= 4096) {
              const { ends, text } = native.readWindow(this.owner.backend, this.target, this.id, cached.count, suffixCount);
              const suffix = await decodeEventsChunked(ends, text, signal);
              if (suffix.length === suffixCount) {
                const events = new Array(total);
                for (let i = 0; i < cached.count; i++) events[i] = cached.events[i];
                for (let i = 0; i < suffix.length; i++) events[cached.count + i] = suffix[i];
                storeEventCache(cache, cacheKey, total, events);
                return events;
              }
            }
          }
        }
        // 同一会话的并发冷读共用一次全量读+解析：warm-up 时经常有两个 open
        // 同时发起，各自整段读 64 万条会把启动时间与内存翻倍。
        const loads = this.owner._pendingLoads ?? (this.owner._pendingLoads = new Map());
        let pending = loads.get(cacheKey);
        if (pending === undefined) {
          pending = (async () => {
            let ends;
            let text;
            // 读库与解压在 Rust 线程池里完成，不占主线程；解析分块让出事件循环。
            // 共用任务不绑单个调用方的 signal：一方取消不该让另一方也失败。
            if (typeof native.readEventsAsync === 'function') {
              ({ ends, text } = await native.readEventsAsync(this.owner.backend, this.target, this.id));
            } else {
              ({ ends, text } = native.readEvents(this.owner.backend, this.target, this.id));
            }
            return await this._decodeFull(ends, text, undefined);
          })();
          loads.set(cacheKey, pending);
          const drop = () => { if (loads.get(cacheKey) === pending) loads.delete(cacheKey); };
          pending.then(drop, drop);
        }
        return (await pending).slice();
      })();
      this._materializePromise = run;
    }
    const beganAt = Date.now();
    try {
      const events = await run;
      signal?.throwIfAborted();
      // 解析期间句柄被写入（append 会清掉缓存）时，不把旧快照写回缓存。
      if (this._written === writtenBefore) {
        this._all = events;
        this._written = events.length;
      }
      const elapsed = Date.now() - beganAt;
      const perEvent = events.length > 0 ? (elapsed / events.length * 1000).toFixed(3) : '0';
      runtimeLog('[读取事件] ' + this.id.slice(0, 24) + '：' + events.length.toLocaleString('zh-CN')
        + ' 条，耗时 ' + elapsed + ' 毫秒（平均每条 ' + perEvent + ' 毫秒）');
      return events;
    } finally {
      if (owner && this._materializePromise === run) this._materializePromise = undefined;
    }
  }

  /**
   * 全量解码：同一会话的解析结果按事件数缓存，重复读只解析新增后缀。
   *
   * 翻译插件每次查询都整段读会话（6 万条），整段重新 JSON.parse + 分配事件对象
   * 会把堆打满、GC 卡主线程。前缀按末条 seq 校验后复用，只解析新增的尾巴。
   * @param {Buffer} ends 偏移表
   * @param {Buffer} text 事件 JSON 文本
   * @param {AbortSignal|undefined} signal 取消信号
   * @returns {Promise<object[]>}
   */
  async _decodeFull(ends, text, signal) {
    const isJsonl = this.owner.backend === 'jsonl';
    const rawCount = ends.length / 4;
    const total = isJsonl ? rawCount - 1 : rawCount;
    if (total <= 0) return [];
    const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
    const cache = this.owner._eventCache;
    const cacheKey = this.id || this.target;
    const cached = cache instanceof Map ? cache.get(cacheKey) : undefined;
    let prefix = 0;
    if (cached !== undefined && cached.count <= total
      && cached.events[cached.count - 1]?.seq === cached.count - 1) {
      prefix = cached.count;
    }
    const events = new Array(total);
    for (let i = 0; i < prefix; i++) events[i] = cached.events[i];
    let start = prefix === 0
      ? (isJsonl ? table[0] : 0)
      : (isJsonl ? table[prefix] : table[prefix - 1]);
    let sinceYield = 0;
    for (let i = prefix; i < total; i++) {
      const end = isJsonl ? table[i + 1] : table[i];
      events[i] = JSON.parse(text.toString('utf8', start, end));
      start = end;
      if (++sinceYield >= DECODE_YIELD_EVERY) {
        sinceYield = 0;
        signal?.throwIfAborted();
        await new Promise((resolve) => setImmediate(resolve));
      }
    }
    signal?.throwIfAborted();
    storeEventCache(cache, cacheKey, total, events);
    return events;
  }

  async read(offset = 0, length, options) {
    if (this._closed) throw closedError();
    options?.signal?.throwIfAborted();
    // 全量请求：一次读完并缓存。
    if ((offset === 0 || offset === undefined) && length === undefined) {
      return { eventState: EVENT_STATE, events: await this._materializeAll(options?.signal) };
    }
    // 窗口请求：原生侧只读这一段，不触碰窗口之外的数据。
    const start = Math.max(0, Number(offset) | 0);
    const span = length === undefined ? -1 : Number(length) | 0;
    const { ends, text } = this.owner.native.readWindow(this.owner.backend, this.target, this.id, start, span);
    return { eventState: EVENT_STATE, events: await decodeEventsChunked(ends, text, options?.signal) };
  }

  async append(events, options) {
    if (this._closed) throw closedError();
    if (this.access !== 'write') throw readOnlyError(this.id);
    options?.signal?.throwIfAborted();
    if (!Array.isArray(events) || events.length === 0) return;
    for (let i = 0; i < events.length; i++) {
      const expected = this._written + i;
      if (events[i] === null || typeof events[i] !== 'object' || events[i].seq !== expected) {
        const error = new Error('session "' + this.id + '": append seq mismatch at index ' + i
          + ', expected ' + expected + ', got ' + String(events[i] && events[i].seq));
        error.name = 'SessionPersistenceCorruptionError';
        throw error;
      }
    }
    const beganAt = Date.now();
    const lines = Buffer.from(events.map((event) => JSON.stringify(event)).join('\n') + '\n', 'utf8');
    const written = this.owner.native.appendEvents(this.owner.backend, this.target, this.id, lines);
    runtimeLog('[写入事件] ' + this.id.slice(0, 24) + '：' + written + ' 条，耗时 ' + (Date.now() - beganAt) + ' 毫秒');
    this._written += written;
    this._all = null;
  }

  /**
   * 写句柄初始化：只需要已落盘条数来确定 append 的起始序号。
   *
   * 之前这里读了一遍全量事件（63 万条要 4–6 秒），但条数 stat 就能给出。
   * 真正需要事件内容的读取（首次 read）会按需加载，不阻塞打开。
   */
  async materializeForWrite() {
    const stat = await this.owner.stat?.(this.id);
    if (typeof stat?.eventCount === 'number') { this._written = stat.eventCount; return; }
    // JSONL 的 stat 不带条数：全量读一次数行（第 0 行是 header）。
    const { ends } = this.owner.native.readEvents(this.owner.backend, this.target, this.id);
    this._written = Math.max(0, Math.floor(ends.length / 4) - 1);
  }

  /** 接收宿主逐条投递的已发布事件，攒成一批再落盘。 */
  enqueueLive(event, reportBackgroundFailure, session) {
    if (this._closed) return;
    const seq = event === null || typeof event !== 'object' ? undefined : event.seq;
    // 已落盘的事件直接丢弃：缺口填充或重试回滚都可能把旧事件递回来。
    if (typeof seq === 'number' && seq < this._written) return;
    // 宿主只投递已发布事件；setup 阶段的事件不发布，序号会出现空洞。
    const tail = this._buffered.length > 0 ? this._buffered[this._buffered.length - 1] : undefined;
    // 缓冲末尾已经有这个序号或更后的事件：缺口填充可能已经把它补进来了，
    // 宿主随后又把它当已发布事件投递一遍。重复入队会让同一批出现重复 seq
    // （append seq mismatch at index N），整批写入永久失败
    // （现场：[648482,648483,648484,648482] 在 index 3 撞上 expected 648485）。
    if (tail !== undefined && typeof seq === 'number' && typeof tail.seq === 'number' && seq <= tail.seq) return;
    const expected = tail !== undefined && typeof tail.seq === 'number' ? tail.seq + 1 : this._written;
    if (typeof seq === 'number' && seq > expected && session !== undefined
      && typeof session.snapshotEvents === 'function') {
      const gap = session.snapshotEvents(expected).slice(0, seq - expected);
      for (const missing of gap) this._buffered.push(missing);
    }
    this._buffered.push(event);
    if (this._timer !== undefined || this._paused) return;
    this._timer = setTimeout(() => {
      this._timer = undefined;
      this.drainLive().catch(reportBackgroundFailure);
    }, 200);
  }

  /** 把缓冲的事件写成一批；失败时只保留未落盘的部分并暂停自动重试。 */
  async drainLive() {
    if (this._timer !== undefined) {
      clearTimeout(this._timer);
      this._timer = undefined;
    }
    this._paused = false;
    while (this._buffered.length > 0) {
      const batch = this._buffered.splice(0);
      try {
        await this.append(batch);
      } catch (error) {
        // 回滚时同样去重：失败批次里可能有重复 seq（或与新缓冲重叠），原样拼回去
        // 会让下一轮 append 再撞上同一个错，永远写不进去。
        const kept = [];
        let lastSeq = this._written - 1;
        for (const item of batch) {
          if (item === null || typeof item !== 'object' || typeof item.seq !== 'number') continue;
          if (item.seq < this._written || item.seq <= lastSeq) continue;
          kept.push(item);
          lastSeq = item.seq;
        }
        const merged = [];
        for (const item of this._buffered) {
          if (item !== null && typeof item === 'object' && typeof item.seq === 'number' && item.seq <= lastSeq) continue;
          merged.push(item);
        }
        this._buffered = kept.concat(merged);
        this._paused = true;
        throw error;
      }
    }
  }

  async flush(options) {
    if (this._closed) throw closedError();
    if (this.access !== 'write') throw readOnlyError(this.id);
    options?.signal?.throwIfAborted();
    await this.drainLive();
  }

  async close() {
    if (this._closed) return;
    try { await this.drainLive(); } finally {
      this._closed = true;
      if (this.owner.writers.get(this.id) === this) this.owner.writers.delete(this.id);
    }
  }

  async [Symbol.asyncDispose]() { this._closed = true; }
}
