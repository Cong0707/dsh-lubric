/**
 * 读路径接管层。
 *
 * 设计约束（很重要）：**这个模块不 import 任何 @deepseek-ai/* 包**。
 * 原因：插件装在 profile 的 node_modules 里，它 import 到的 dsh 内部包
 * 与 dsh 运行时持有的不是同一份实例，SessionPersistence 基类对不上。
 *
 * 做法：基类从运行时实例反推 —— inner 是 JsonlSessionPersistence，
 * 它爷爷就是 SessionPersistence。继承它，类身份天然一致。
 *
 * @module dsh-lubric/persistence
 */
import { readFileSync, statSync } from 'node:fs';
import { zstdDecompressSync } from 'node:zlib';
import { scanFrames, splitLines } from './format.js';
import { loadNative } from './native.js';
import { readIndex, writeIndex } from './index-cache.js';

/** 用原生会话对象读出明文与行偏移；原生不可用时返回 null。 */
function openNative(path) {
  const native = loadNative();
  if (!native) return null;
  return native.NativeSession.open(path);
}

/**
 * 纯 JS 回退：扫帧 + 逐帧解压 + 切行。
 *
 * 帧边界**不保证**落在行边界上，所以必须先整体拼接再切行：逐帧切行会把
 * 被帧切开的半行当成独立行（既丢掉真正的事件，又可能让两半都解析失败），
 * 下游就会读到 undefined。末尾没有换行符的片段不是完整事件行（写入中断
 * 留下的半行），丢弃——只交付已提交前缀。
 */
function readLinesWithJs(path) {
  const buf = readFileSync(path);
  const { frames, tornStart } = scanFrames(buf);
  if (tornStart !== undefined) throw new Error('torn tail');
  const chunks = [];
  for (const f of frames) chunks.push(zstdDecompressSync(buf.subarray(f.start, f.end)));
  const plain = Buffer.concat(chunks);
  const lines = splitLines(plain);
  if (lines.length > 0 && plain.length > 0 && plain[plain.length - 1] !== 0x0a) lines.pop();
  return lines.filter((line) => line.length > 0);
}

/**
 * 纯 JS 全量视图：把「header 行 + 事件行」铺成原生帧等价的 data/ends。
 *
 * 契约与原生帧完全一致：第 0 行是 header，`ends[k]` 是第 k 行的换行符偏移，
 * 事件 i 的内容在 `[ends[i]+1, ends[i+1])`。之前这里只铺了 body（不含 header），
 * 导致事件索引整体右移一位、最后一条解析为空串 → undefined.seq。
 *
 * @param {Buffer[]} lines 会话行（第 0 行是 header），末尾可选带一个不完整行
 * @param {string} id 会话 id（header 解析失败时兜底）
 * @returns {{header: object, data: Buffer, ends: Uint32Array}}
 */
export function buildJsFallbackView(lines, id) {
  const headerLine = lines[0];
  let header;
  try { header = JSON.parse(headerLine.toString('utf8')); } catch { header = { id }; }
  const rows = [headerLine, ...lines.slice(1)];
  const ends = new Uint32Array(rows.length);
  let acc = 0;
  for (let k = 0; k < rows.length; k++) {
    ends[k] = acc + rows[k].length;
    acc = ends[k] + 1;
  }
  const data = Buffer.concat(rows.flatMap((line) => [line, Buffer.from('\n')]));
  return { header, data, ends };
}

/**
 * 纯 JS 全量打开：无原生模块时的读路径。
 * @param {string} path 会话日志路径
 * @param {string} id 会话 id
 * @returns {LubricReadHandle}
 */
export function openJsFallback(path, id) {
  const lines = readLinesWithJs(path);
  if (lines.length === 0) throw new Error(`session "${id}" log has no header line`);
  const { header, data, ends } = buildJsFallbackView(lines, id);
  return new LubricReadHandle(path, id, header, data, ends);
}

/**
 * 只读句柄。
 *
 * 行号约定：第 0 行永远是 header，事件 i 对应第 i+1 行。
 * （这里曾经把事件索引直接当行号传，导致整体右移一位、seed[0] 变成 header，
 *   进而让 DSH 报 invalid event envelope —— 见 docs 与操作记录。）
 */
export class LubricReadHandle {
  constructor(path, id, header, data, ends, session = null, total = 0, eventState = 'shared-frozen') {
    this.path = path;
    this.id = id;
    this.header = header;
    this.inheritedEventCount = 0;
    this.access = 'read';
    this._data = data;
    this._ends = ends === null ? null : (ends.byteLength === undefined ? ends : new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.byteLength)));
    this._cache = new Map();
    this._closed = false;
    this._session = session;
    this._total = total;
    this._frame = null;
    this._eventState = eventState;
  }

  /** 原生惰性模式下，取包含第 line 行的帧并缓存。 */
  _ensureFrame(line) {
    const f = this._frame;
    if (f !== null && line >= f.firstLine && line < f.firstLine + f.ends.length) return f;
    const chunk = this._session.frameOf(line);
    const ends = new Uint32Array(chunk.ends.buffer.slice(chunk.ends.byteOffset, chunk.ends.byteOffset + chunk.ends.byteLength));
    this._frame = { firstLine: chunk.firstLine, data: chunk.data, ends };
    return this._frame;
  }

  /** 第 i 个事件（0-based，已跳过 header 行）。 */
  _event(i) {
    const cached = this._cache.get(i);
    if (cached !== undefined) return cached;
    let plain;
    let start;
    let end;
    if (this._session !== null) {
      const line = i + 1;
      const frame = this._ensureFrame(line);
      const local = line - frame.firstLine;
      if (local < 0 || local >= frame.ends.length) throw this._corrupt(i, 'is outside its decoded frame');
      start = local === 0 ? 0 : frame.ends[local - 1] + 1;
      end = frame.ends[local];
      plain = frame.data;
    } else if (this._ends !== null) {
      if (i < 0 || i + 1 >= this._ends.length) throw this._corrupt(i, 'is outside the decoded log');
      start = this._ends[i] + 1;
      end = this._ends[i + 1];
      plain = this._data;
    } else {
      // 既没有原生会话也没有全量视图：读路径构造错了，明确报出来而不是返回 undefined。
      throw this._corrupt(i, 'has no decoded source');
    }
    let value;
    try {
      value = JSON.parse(plain.toString('utf8', start, end));
    } catch {
      // 静默返回 undefined 会让调用方在很远的 `.seq` 处崩成谜题，这里直接指名。
      throw this._corrupt(i, 'is not valid JSON');
    }
    this._cache.set(i, value);
    return value;
  }

  /** 构造一条可读的损坏诊断。 */
  _corrupt(i, detail) {
    const error = new Error(`session "${this.id}" event ${i} ${detail}`);
    error.code = 'SESSION_LUBRIC_CORRUPT_EVENT';
    return error;
  }

  /** 事件总数。 */
  get _count() {
    if (this._session !== null) return Math.max(0, this._total - 1);
    return this._ends === null ? 0 : this._ends.length - 1;
  }

  /** 返回惰性数组：length 立即给，元素访问时才解析。 */
  async read(offset = 0, length) {
    if (this._closed) throw new Error('session handle is closed');
    const total = this._count;
    const start = Math.max(0, Number(offset) | 0);
    const end = length === undefined ? total : Math.min(total, start + (Number(length) | 0));
    const self = this;
    const proxy = new Proxy([], {
      get(_t, prop) {
        if (prop === 'length') return end - start;
        if (prop === 'slice') {
          return (a = 0, b = end - start) => {
            const from = Math.max(0, Number(a) | 0);
            const to = Math.min(end - start, b === undefined ? end - start : Number(b) | 0);
            const out = [];
            for (let k = from; k < to; k++) out.push(self._event(start + k));
            return out;
          };
        }
        if (prop === Symbol.iterator) {
          return function* () { for (let k = start; k < end; k++) yield self._event(k); };
        }
        if (typeof prop === 'string' && /^\d+$/.test(prop)) {
          const idx = start + Number(prop);
          return idx < end ? self._event(idx) : undefined;
        }
        if (prop === 'at') {
          return (n) => {
            // end 是排他上界：at(-1) 必须落在 end-1，少减一次会读到倒数第二条。
            const idx = n < 0 ? end + n : start + n;
            return idx >= start && idx < end ? self._event(idx) : undefined;
          };
        }
        return undefined;
      },
    });
    return { eventState: this._eventState, events: proxy };
  }

  async append() { throw new Error('read handle cannot append'); }
  async flush() {}
  async close() { this._closed = true; }
  async [Symbol.asyncDispose]() { await this.close(); }
}

/**
 * 复刻宿主原实现的失败语义：会话不存在时抛同名错误。
 * 不做静默回退——回退会掩盖问题，让「慢」变成不可诊断的状态。
 */
function notFoundError(id) {
  const error = new Error('session "' + id + '" not found');
  error.name = 'SessionPersistenceNotFoundError';
  error.sessionId = id;
  return error;
}

/** 格式不受支持时抛错，而不是退回较慢的实现。 */
function formatUnsupportedError(id, path) {
  const base = String(path).split(/[\\/]/).pop();
  const error = new Error('session "' + id + '": unsupported session log "' + base + '", this backend reads session.v4.jsonl.zstd');
  error.name = 'SessionFormatUnsupportedError';
  error.location = { kind: 'jsonl', path };
  return error;
}

/** 尚未落盘的会话：与原实现一致，返回空视图。 */
function emptyReadHandle(id) {
  return {
    _empty: true,
    id,
    header: { id },
    inheritedEventCount: 0,
    access: 'read',
    async read() { return { eventState: 'detached', events: [] }; },
    async append() { throw new Error('read handle cannot append'); },
    async flush() {},
    async close() {},
    async [Symbol.asyncDispose]() {},
  };
}

const compactQueue = new Set();

function scheduleCompact(path, config) {
  if (compactQueue.has(path)) return;
  compactQueue.add(path);
  setImmediate(async () => {
    try {
      const { assess, compactSessionFile } = await import('./compact.js');
      const verdict = assess(path, { fragileEventsPerFrame: config?.fragileEventsPerFrame });
      if (verdict.worth) await compactSessionFile(path, { perFrame: config?.frameEvents });
    } catch {
      /* 合并失败不影响读：文件没被动过 */
    } finally {
      compactQueue.delete(path);
    }
  });
}

/**
 * 用运行时基类构造服务类。
 * @param {Function} Base 运行时的 SessionPersistence（从 inner 反推）
 * @param {object} inner 原版后端实例
 * @param {object} config 插件配置
 * @returns {Function}
 */
export function createLubricService(Base, inner, config) {
  return class LubricSessionPersistence extends Base {
    constructor(ctx) {
      super(ctx);
      this.inner = inner;
      this.config = config;
    }

    /**
     * 写句柄：打开时只取头部，不解码全量。
     *
     * 原实现建立写句柄要 requireStoredLog()，那是一次完整解码加校验——三十万事件
     * 的会话要五秒。调用方打开会话时只是要一个可写句柄，真正写入要等用户发消息。
     * 因此这里延迟到第一次读写时才构造原版句柄。
     */
    /**
     * 写句柄：完全不经过原实现的全量解码。
     *
     * 原实现建立写句柄要 requireStoredLog()——解压、解析、校验整份日志，
     * 三十万事件要四秒以上。而写句柄真正需要的只有三样东西：
     * 头部、继承事件数、当前事件总数。这三样都能从帧索引直接得到。
     *
     * 写入本身仍走原实现的底层原语 persistBatch()，它负责编码、追加与 fsync，
     * 并且会主动让冷日志缓存失效。因此这里没有重新实现任何持久化逻辑，
     * 只是省掉了与写入无关的全量读取。
     */
    async _openWrite(id, options) {
      const path = await this.inner.resolveCurrentLog(id);
      if (path === undefined) throw notFoundError(id);
      if (!/session\.v4\.jsonl\.zstd$/.test(path)) throw formatUnsupportedError(id, path);

      const native = loadNative();
      if (native === null) throw new Error('dsh-lubric: write path requires the native module');

      let fast;
      let total;
      const idx = readIndex(path);
      if (idx) {
        fast = native.NativeSession.openFast(path, idx.frameTable);
        if (!fast.importIndex(idx.lines)) throw new Error('dsh-lubric: frame index inconsistent for ' + id);
        total = fast.indexedLines();
      } else {
        fast = native.NativeSession.open(path);
        total = fast.buildIndex();
        try { writeIndex(path, fast.frameTable(), fast.exportIndex()); } catch { /* 缓存失败不影响写 */ }
      }

      const first = fast.frameOf(0);
      const firstEnds = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
      const headerEnd = firstEnds.length > 0 ? firstEnds[0] : 0;
      const header = JSON.parse(first.data.toString('utf8', 0, headerEnd));
      const inheritedEventCount = typeof header.inheritedEventCount === 'number' ? header.inheritedEventCount : 0;
      if (!Number.isSafeInteger(total) || total < 1) throw new Error('dsh-lubric: session "' + id + '" has no header line');

      let cursor = total - 1;
      let closed = false;
      const inner = this.inner;

      return {
        id,
        header,
        inheritedEventCount,
        access: 'write',
        async append(events, opts) {
          if (closed) throw new Error('session handle is closed');
          opts?.signal?.throwIfAborted();
          if (!Array.isArray(events) || events.length === 0) return;
          for (let i = 0; i < events.length; i++) {
            const seq = events[i] && events[i].seq;
            if (seq !== cursor + i) {
              const error = new Error('session "' + id + '": append seq mismatch at index ' + i + ', expected ' + (cursor + i) + ', got ' + String(seq));
              error.name = 'SessionPersistenceCorruptionError';
              throw error;
            }
          }
          await inner.persistBatch(header, events, true, inheritedEventCount);
          cursor += events.length;
        },
        async flush() {
          if (closed) throw new Error('session handle is closed');
        },
        async read() {
          if (closed) throw new Error('session handle is closed');
          return { eventState: 'detached', events: [] };
        },
        async close() {
          closed = true;
        },
        async [Symbol.asyncDispose]() {
          closed = true;
        },
      };
    }

    /** 诊断：LUBRIC_TRACE=1 时输出读路径耗时。 */
    _trace(t0, id, what, extra) {
      if (!process.env.LUBRIC_TRACE) return;
      console.log('[lubric] ' + what + ' id=' + String(id).slice(-12) + ' ' + (Date.now() - t0) + 'ms ' + (extra ?? ''));
    }

    async create(header, options) { return this.inner.create(header, options); }
    async stat(id, options) { return this.inner.stat(id, options); }
    async list(options) { return this.inner.list(options); }
    async flush() { return this.inner.flush(); }

    /**
     * 只读打开。诊断模式下记录耗时与事件数，用于定位是后端读取还是前端渲染慢。
     * 通过环境变量 LUBRIC_TRACE=1 启用，默认不产生任何输出。
     */
    async open(id, access = 'read', options) {
      if (!process.env.LUBRIC_TRACE) return this._open(id, access, options);
      const t0 = Date.now();
      const handle = await this._open(id, access, options);
      const mode = access !== 'read' ? 'write'
        : !handle ? 'none'
        : handle._session ? 'lazy'
        : handle._ends ? 'full'
        : handle._empty ? 'empty'
        : 'inner';
      const total = !handle ? 0
        : handle._session ? handle._total
        : handle._ends ? handle._ends.length - 1
        : -1;
      this._trace(t0, id, 'open', mode + ' events=' + total);
      return handle;
    }

    async _open(id, access = 'read', options) {
      if (access !== 'read') {
        return this._openWrite(id, options);
      }

      const path = await this.inner.resolveCurrentLog(id);
      if (path === undefined) {
        // 复刻原实现语义：尚未物化的会话返回空视图，其余情况是「找不到」。
        // 这里不回退到原实现——那样会把「路径解析失败」变成一次几十秒的全量读取。
        if (typeof this.inner.hasPendingSession === 'function' && this.inner.hasPendingSession(id)) {
          return emptyReadHandle(id);
        }
        throw notFoundError(id);
      }
      // 本后端只读当前格式。历史 generation 的头部版本号不同，用当前格式的假设读它是错的；
      // 直接报错，让「不支持」可见，而不是静默退回慢路径。
      if (!/session\.v4\.jsonl\.zstd$/.test(path)) {
        throw formatUnsupportedError(id, path);
      }

      // 快路径：磁盘索引里有帧表就直接构造，跳过读文件与扫帧
      const idx = readIndex(path);
      if (idx) {
        const native = loadNative();
        if (native) {
          try {
            const fast = native.NativeSession.openFast(path, idx.frameTable);
            if (fast.importIndex(idx.lines)) {
              const total = fast.indexedLines();
              const first = fast.frameOf(0);
              const firstEnds = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
              const headerEnd = firstEnds.length > 0 ? firstEnds[0] : 0;
              let header;
              try { header = JSON.parse(first.data.toString('utf8', 0, headerEnd)); } catch { header = { id }; }
              return new LubricReadHandle(path, id, header, null, null, fast, total);
            }
          } catch (error) {
            // 索引损坏属缓存失效，重新扫描是正确语义；但要让它可见，不静默吞掉。
            if (process.env.LUBRIC_TRACE) {
              console.log('[lubric] index unusable for ' + String(id).slice(-12) + ': ' + String(error && error.message || error));
            }
          }
        }
      }

      const lazy = openNative(path);
      if (lazy) {
        const info = lazy.info();
        const bytesPerFrame = info.frames > 0 ? info.compressedBytes / info.frames : 0;
        if (bytesPerFrame < 4096) {
          if (this.config?.autoCompact !== false) scheduleCompact(path, this.config);
          const chunk = lazy.readAll();
          const endsView = new Uint32Array(chunk.ends.buffer.slice(chunk.ends.byteOffset, chunk.ends.byteOffset + chunk.ends.byteLength));
          const headerEnd = endsView.length > 0 ? endsView[0] : 0;
          let header;
          try { header = JSON.parse(chunk.data.toString('utf8', 0, headerEnd)); } catch { header = { id }; }
          return new LubricReadHandle(path, id, header, chunk.data, endsView);
        }
        const total = lazy.buildIndex();
        try { writeIndex(path, lazy.frameTable(), lazy.exportIndex()); } catch { /* 缓存失败不影响读 */ }
        const first = lazy.frameOf(0);
        const firstEnds = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
        const headerEnd = firstEnds.length > 0 ? firstEnds[0] : 0;
        let header;
        try { header = JSON.parse(first.data.toString('utf8', 0, headerEnd)); } catch { header = { id }; }
        return new LubricReadHandle(path, id, header, null, null, lazy, total);
      }

      // 无原生：纯 JS 全量。视图必须含 header 行，契约与原生/惰性路径一致，
      // 否则事件索引整体右移一位（最后一条还会解析成空串 → undefined.seq）。
      return openJsFallback(path, id);
    }
  };
}

/** 写句柄包装：写路径完全委托原版，只在 close 之后异步触发一次合并。 */
function wrapWrite(inner, path, config) {
  return {
    get id() { return inner.id; },
    get header() { return inner.header; },
    get inheritedEventCount() { return inner.inheritedEventCount; },
    access: 'write',
    read: (o, l, opts) => inner.read(o, l, opts),
    append: (events, opts) => inner.append(events, opts),
    flush: (opts) => inner.flush(opts),
    close: async () => {
      await inner.close();
      if (config?.autoCompact !== false) {
        setImmediate(() => { void (async () => {
          try {
            const { assess, compactSessionFile } = await import('./compact.js');
            const verdict = assess(path, { fragileEventsPerFrame: config?.fragileEventsPerFrame });
            if (verdict.worth) await compactSessionFile(path, { perFrame: config?.frameEvents });
          } catch { /* 静默 */ }
        })(); });
      }
    },
    [Symbol.asyncDispose]: async () => {
      await inner.close();
    },
  };
}