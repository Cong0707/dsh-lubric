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
import { appendFileSync, closeSync, existsSync, fstatSync, openSync, readFileSync, readSync } from 'node:fs';
import { mkdir, open, readdir, stat, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { homedir } from 'node:os';
import { isAscii } from 'node:buffer';
import { constants, zstdCompress, zstdDecompressSync } from 'node:zlib';
import { promisify } from 'node:util';
import { scanFrames, splitLines } from './format.js';
import { loadNative } from './native.js';
import { readIndex, writeIndex } from './index-cache.js';

const zstdCompressAsync = promisify(zstdCompress);

/** 实时事件攒批的最长等待：一个 turn 的事件远不止一条，逐条 fsync 是纯浪费。 */
const LIVE_WRITE_BATCH_MAX_DELAY_MS = 200;

/** 单次解压的明文上限：V8 单字符串上限的一半，留出 UTF-8 转换余量。 */
const MAX_SINGLE_DECODE = 256 * 1024 * 1024;

/** 默认会话根目录（与宿主一致，尊重 DSH_HOME）。 */
function defaultRoot() {
  const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
  return join(home, 'sessions');
}

/**
 * 运行期诊断：追加到 ~/.dsh/lubric-runtime.log。
 *
 * 只在排查「服务注册了但会话没落盘」时用：谁被调用、调用结果、抛了什么，
 * 全都落在文件里，不依赖终端能不能看见。
 * @param {string} message 诊断内容
 */
function runtimeLog(message) {
  try {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    appendFileSync(join(home, 'lubric-runtime.log'), new Date().toISOString() + ' ' + message + '\n');
  } catch { /* 诊断失败不影响持久化 */ }
}

/** 事件缓存最多保留多少条事件：超过就淘汰最早写入的会话。 */
const EVENT_CACHE_MAX_EVENTS = 400000;

/**
 * 读一个会话已解析的事件数组。
 *
 * 只认文件指纹：size 或 mtime 变了就作废。切回一个没有新写入的会话时，
 * 这份文件一个字节没动，不必重新解析几万条事件。
 * @param {string} path 会话日志路径
 * @param {{entries: Map, total: number}|null} store 服务级缓存
 * @returns {object[]|null}
 */
function readEventCache(path, store) {
  if (store === null) return null;
  const entry = store.entries.get(path);
  if (entry === undefined) return null;
  let info;
  try {
    info = statSync(path);
  } catch {
    store.entries.delete(path);
    store.total -= entry.events.length;
    return null;
  }
  if (entry.size !== info.size || entry.mtimeMs !== Math.floor(info.mtimeMs)) {
    store.entries.delete(path);
    store.total -= entry.events.length;
    return null;
  }
  store.entries.delete(path);
  store.entries.set(path, entry);
  return entry.events;
}

/** 记录一个会话已解析的事件数组，超出预算时按写入顺序淘汰。 */
function writeEventCache(path, events, store) {
  if (store === null) return;
  let info;
  try {
    info = statSync(path);
  } catch {
    return;
  }
  const previous = store.entries.get(path);
  if (previous !== undefined) store.total -= previous.events.length;
  store.entries.delete(path);
  store.entries.set(path, { size: info.size, mtimeMs: Math.floor(info.mtimeMs), events });
  store.total += events.length;
  for (const oldest of store.entries.keys()) {
    if (store.total <= EVENT_CACHE_MAX_EVENTS) break;
    const dropped = store.entries.get(oldest);
    store.total -= dropped.events.length;
    store.entries.delete(oldest);
  }
}

/** 让出一次事件循环，供长任务分片。 */
function yieldToLoop() {
  return new Promise((resolve) => setImmediate(resolve));
}

/** 文件不存在。 */
function isENOENT(error) {
  return error && error.code === 'ENOENT';
}

/** 用原生会话对象读出明文与行偏移；原生不可用时返回 null。 */
function openNative(path) {
  const native = loadNative();
  if (!native) return null;
  return native.NativeSession.open(path);
}
/**
 * 从原生会话取第 0 行（header）解析成对象。
 *
 * 写入契约保证 header 独占首帧的第一行。解析失败时返回最小对象，
 * 让调用方在需要 id 时仍有东西可用（与原实现的兜底一致）。
 * @param {object} session 原生会话（NativeSession 实例）
 * @param {string} id 会话 id
 * @returns {object}
 */
function readHeaderOf(session, id) {
  const first = session.frameOf(0);
  const ends = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
  const end = ends.length > 0 ? ends[0] : 0;
  try { return JSON.parse(first.data.toString('utf8', 0, end)); } catch { return { id }; }
}

/**
 * 解出撕裂帧里已经落盘的明文。
 *
 * append 被中断时，压缩器可能已经把一部分字节写进文件：其中若干条事件行是
 * **完整写入**的，它们是真实发生过的事件，丢掉就等于吞消息。宿主的处理是
 * 用 flush 模式解压这段不完整输入，只保留以换行符结尾的完整行，末尾半截丢弃。
 *
 * 帧结构不完整到连一个字节都解不出来时返回空 Buffer：完整帧的部分仍然有效。
 * @param {Buffer} bytes 从撕裂帧起点到文件末尾的字节
 * @returns {Buffer} 可用的明文（可能为空）
 */
function decodeTornFrame(bytes) {
  try {
    return zstdDecompressSync(bytes, { finishFlush: constants.ZSTD_e_flush });
  } catch {
    return Buffer.alloc(0);
  }
}

/** 从文件尾部读出 [from, EOF) 的字节。 */
function readTailBytes(path, from) {
  const fd = openSync(path, 'r');
  try {
    const size = fstatSync(fd).size;
    const length = size - from;
    if (length <= 0) return Buffer.alloc(0);
    const buf = Buffer.allocUnsafe(length);
    let read = 0;
    while (read < length) {
      const n = readSync(fd, buf, read, length - read, from + read);
      if (n === 0) break;
      read += n;
    }
    return read === length ? buf : buf.subarray(0, read);
  } finally {
    closeSync(fd);
  }
}

/**
 * 恢复撕裂尾里的事件：它们已经被写进撕裂的帧，但物理上尚未提交。
 *
 * 写路径拿到它们之后必须先截断撕裂字节、再把它们重新写稳，然后才能接续新批次；
 * 否则它们会永久丢失，或者与新批次交错成重复的序号。
 * @param {string} path 会话日志路径
 * @param {number} tornStart 撕裂帧起始偏移
 * @returns {object[]} 恢复出的事件（seq 连续，接在完整帧之后）
 */
function recoverTornTailEvents(path, tornStart) {
  const native = loadNative();
  if (native === null || typeof native.jsonlRecoverTornEvents !== 'function') {
    // 没有原生模块时用纯 JS 解码：语义一致，只是慢。
    const plain = decodeTornFrame(readTailBytes(path, tornStart));
    if (plain.length === 0) return [];
    const lines = splitLines(plain);
    if (plain[plain.length - 1] !== 0x0a) lines.pop();
    const fallback = [];
    for (const line of lines) {
      if (line.length === 0) continue;
      fallback.push(JSON.parse(line.toString('utf8')));
    }
    return fallback;
  }
  // 原生侧流式解码撕裂帧，丢弃最后不完整的行。
  const { ends, text } = native.jsonlRecoverTornEvents(path);
  const rows = ends.length / 4;
  if (rows === 0) return [];
  const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
  const events = [];
  let start = 0;
  for (let i = 0; i < rows; i++) {
    const line = text.toString('utf8', start, table[i]);
    start = table[i];
    if (line.trim().length === 0) continue;
    events.push(JSON.parse(line));
  }
  return events;
}
/**
 * 取一个原生会话的撕裂尾事件；没有撕裂尾时返回 null。
 * @param {object} session 原生会话
 * @param {string} path 会话日志路径
 * @returns {object[] | null}
 */
function tornTailOf(session, path) {
  const tornStart = session.tornStart();
  if (typeof tornStart !== 'number') return null;
  const events = recoverTornTailEvents(path, tornStart);
  return events.length === 0 ? null : events;
}

/**
 * 深冻结一张事件图。
 *
 * shared-frozen 是承诺不是标签：宿主后端在交付事件前会把整张图冻住，
 * Session.fromRestore 拿到带这个状态的事件后**不再复制**它们。我们交付未冻结
 * 的对象，Session 的日志就会持有可被外部改写的引用。
 * @param {object[]} events 事件数组
 * @returns {object[]} 同一个数组（已冻结）
 */
function freezeEventGraph(events) {
  const pending = [];
  for (const event of events) if (event !== null && typeof event === 'object') pending.push(event);
  while (pending.length > 0) {
    const current = pending.pop();
    if (current === null || typeof current !== 'object' || Object.isFrozen(current)) continue;
    Object.freeze(current);
    if (Array.isArray(current)) {
      for (let index = 0; index < current.length; index += 1) {
        const child = current[index];
        if (child !== null && typeof child === 'object') pending.push(child);
      }
    } else {
      for (const key in current) {
        const child = current[key];
        if (child !== null && typeof child === 'object') pending.push(child);
      }
    }
  }
  return Object.freeze(events);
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
  const chunks = [];
  for (const f of frames) chunks.push(zstdDecompressSync(buf.subarray(f.start, f.end)));
  // 崩溃留下的半截帧里可能已经有完整写入的事件行，它们是真实事件，恢复出来。
  if (tornStart !== undefined) {
    const recovered = decodeTornFrame(buf.subarray(tornStart));
    if (recovered.length > 0) chunks.push(recovered);
  }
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
  constructor(path, id, header, data, ends, session = null, total = 0, eventState = 'shared-frozen', tail = null, store = null) {
    this.path = path;
    this.id = id;
    this.header = header;
    this.inheritedEventCount = 0;
    /** 撕裂尾恢复出的事件：物理上在帧表之外，逻辑上接在最后一个完整帧之后。 */
    this._tail = tail;
    /** 全量物化的结果缓存；撕裂尾变化时失效。 */
    this._all = null;
    /** 服务级事件缓存：同一份文件被反复打开时不必重新解析。 */
    this._store = store;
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
    if (this._tail !== null && i >= this._baseCount) {
      const value = this._tail[i - this._baseCount];
      if (value === undefined) throw this._corrupt(i, 'is outside the recovered torn tail');
      this._cache.set(i, value);
      return value;
    }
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

  /** 帧表覆盖的事件数（不含撕裂尾）。 */
  get _baseCount() {
    if (this._session !== null) return Math.max(0, this._total - 1);
    return this._ends === null ? 0 : this._ends.length - 1;
  }

  /** 事件总数：帧表覆盖的加上撕裂尾恢复的。 */
  get _count() {
    return this._baseCount + (this._tail === null ? 0 : this._tail.length);
  }

  /**
   * 全量物化：逐帧解压、逐帧切行、逐帧解析。
   *
   * 内存峰值是一帧的明文——不是整份日志的字符串。这一点是硬约束：
   * 一次性 toString 会撞上 V8 的单字符串上限（大日志直接抛错），
   * 而「把整个日志切成行数组」在几十万事件上又会让内存翻几倍。
   * 走和惰性句柄同一条已验证的路径：按帧取明文，行内只 parse 当前这条。
   * @returns {object[]}
   */
  async materializeAll() {
    const total = this._count;
    const session = this._session;
    if (session === null) return this.materialize(0);
    // 一次读入、一次并行解压。逐帧取明文会在会话仍被追加时反复失效：每帧都要
    // 重新 stat 验证版本，版本一变就重读整个文件——十九万事件的会话因此读掉十几个 GB。
    const chunk = session.readAll();
    const data = chunk.data;
    const ends = new Uint32Array(chunk.ends.buffer.slice(chunk.ends.byteOffset, chunk.ends.byteOffset + chunk.ends.byteLength));
    const count = this._baseCount;
    if (ends.length !== count + 1) return this.materialize(0);
    const out = new Array(total);
    // 解析必须分片让出事件循环。宿主在后台发起 resume 时，这一步会一口气吃掉
    // 好几秒；同步跑完意味着整个进程（包括正在响应的前端请求）一起冻住。
    // 让出点按条数切，不按时间切——时间片会让同样的数据在不同机器上让出不同次数。
    let start = ends[0] + 1;
    for (let index = 0; index < count; index++) {
      const end = ends[index + 1];
      out[index] = JSON.parse(data.toString('utf8', start, end));
      start = end + 1;
      if ((index & 1023) === 1023) await yieldToLoop();
    }
    if (this._tail !== null) {
      for (let index = 0; index < this._tail.length; index++) out[count + index] = this._tail[index];
    }
    this._all = out;
    return out;
  }
  /**
   * 物化一段事件为真实数组。
   *
   * 写路径必须用这个而不是惰性视图：resume 会立刻把整份日志交给
   * Session.fromRestore 或 interruptedTurnClosers，它们按普通数组使用
   * （filter、findLast、展开）。惰性视图只覆盖读路径的窗口。
   * @param {number} [offset] 起始事件下标
   * @param {number} [length] 最多取多少条
   * @returns {object[]}
   */
  materialize(offset = 0, length) {
    const total = this._count;
    const start = Math.max(0, Number(offset) | 0);
    const end = length === undefined ? total : Math.min(total, start + (Number(length) | 0));
    const out = new Array(end - start);
    for (let k = 0; k < out.length; k++) out[k] = this._event(start + k);
    return out;
  }

  /** 返回惰性数组：length 立即给，元素访问时才解析。 */
  async read(offset = 0, length) {
    if (this._closed) throw new Error('session handle is closed');
    const total = this._count;
    const start = Math.max(0, Number(offset) | 0);
    const end = length === undefined ? total : Math.min(total, start + (Number(length) | 0));
    const self = this;
    const span = end - start;
    let proxy;
    proxy = new Proxy([], {
      get(_t, prop) {
        if (prop === 'length') return span;
        if (prop === 'slice') {
          return (a = 0, b = span) => {
            const from = Math.max(0, Number(a) | 0);
            const to = Math.min(span, b === undefined ? span : Number(b) | 0);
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
        if (prop === Symbol.toStringTag) return 'Array';
        // 其余数组方法借 Array.prototype，但以本代理为 this：
        // filter/findLast/some/map/forEach 内部只会读 length 和索引，正好走上面的按需解析。
        // 之前这里一律返回 undefined，任何调用方一旦用上这些方法就会「is not a function」。
        const inherited = Array.prototype[prop];
        if (typeof inherited === 'function') return (...args) => inherited.apply(proxy, args);
        return inherited;
      },
      has(_t, prop) {
        if (prop === 'length') return true;
        if (typeof prop === 'string' && /^\d+$/.test(prop)) return Number(prop) < span;
        return prop in Array.prototype;
      },
      ownKeys() {
        const keys = [];
        for (let k = 0; k < span; k++) keys.push(String(k));
        keys.push('length');
        return keys;
      },
      getOwnPropertyDescriptor(_t, prop) {
        // length 在数组目标上是不可配置属性，只有报告成可写且不可配置才满足代理不变量。
        if (prop === 'length') return { value: span, enumerable: false, configurable: false, writable: true };
        if (typeof prop === 'string' && /^\d+$/.test(prop)) {
          const index = Number(prop);
          if (index < span) {
            return { value: self._event(start + index), enumerable: true, configurable: true, writable: true };
          }
        }
        return undefined;
      },
    });    return { eventState: this._eventState, events: proxy };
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
      const verdict = await assess(path, { fragileEventsPerFrame: config?.fragileEventsPerFrame });
      if (verdict.worth) await compactSessionFile(path, { perFrame: config?.frameEvents });
    } catch {
      /* 合并失败不影响读：文件没被动过 */
    } finally {
      compactQueue.delete(path);
    }
  });
}

/** 一个字符能否原样出现在路径段里。 */
const SAFE_SEGMENT = /^[A-Za-z0-9._-]$/;

/**
 * 把一个字符串编码成单个安全路径段，与宿主后端逐字一致。
 *
 * 会话 id 是没有校验的字符串：`../`、绝对路径、分隔符都会在这里被中和。
 * 规则不能自创——路径算错一个字节就找不到会话。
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

/** 会话日志的绝对路径。 */
function sessionLogPath(root, cwd, id) {
  const project = cwd === undefined ? '_no-cwd' : projectKey(cwd);
  return join(root, project, encodeSegment(id), 'session.v4.jsonl.zstd');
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

/** 一条事件在日志里的物理形态。 */
function eventLine(event) {
  return JSON.stringify(event);
}

/** 压一个带校验和的独立帧。 */
async function encodeFrameAsync(text) {
  return zstdCompressAsync(Buffer.from(text, 'utf8'), {
    params: { [constants.ZSTD_c_checksumFlag]: 1 },
  });
}

/**
 * 追加一批事件：编码成一帧、写到底、fsync。
 *
 * 写一半失败时把文件截回写前长度再抛：调用方的 cursor 没前进，会重试这一批，
 * 留着半帧会让下一次追加落在撕裂帧后面，产出重复序号。
 * @param {string} path 日志路径
 * @param {object[]} events 连续批次
 */
async function appendEvents(path, events) {
  const text = events.map(eventLine).join('\n') + '\n';
  const frame = await encodeFrameAsync(text);
  const handle = await open(path, 'a');
  try {
    const before = (await handle.stat()).size;
    try {
      await handle.writeFile(frame);
      await handle.sync();
    } catch (error) {
      try {
        await handle.truncate(before);
        await handle.sync();
      } catch { /* 回滚失败也保留原始错误 */ }
      throw error;
    }
  } finally {
    await handle.close();
  }
}

/** 把日志截到指定字节并 fsync（丢弃崩溃留下的撕裂尾）。 */
async function truncateTo(path, offset) {
  const handle = await open(path, 'r+');
  try {
    await handle.truncate(offset);
    await handle.sync();
  } finally {
    await handle.close();
  }
}

/** 文件身份构成的变更令牌，与宿主同构。 */
function revisionOf(info) {
  return [info.dev, info.ino, info.size, info.mtimeNs, info.ctimeNs].join(':');
}

/**
 * 只读首帧解析 header，不扫全文件。
 *
 * header 独占第一帧的第一行，读前 64 KB 足够；会话再大也不用付全量读取的钱。
 * @param {string} path 日志路径
 * @returns {object} header
 */
function readHeaderQuick(path) {
  const fd = openSync(path, 'r');
  try {
    return decodeHeaderFrom(fd);
  } finally {
    closeSync(fd);
  }
}

/** header 帧只有几百字节：4 KB 足够，读多出来的部分纯属浪费。 */
const HEADER_PROBE_BYTES = 4096;

/** 从一个已打开的句柄解出 header 行。 */
function decodeHeaderFrom(fd) {
  const buf = Buffer.allocUnsafe(HEADER_PROBE_BYTES);
  const read = readSync(fd, buf, 0, buf.length, 0);
  const slice = buf.subarray(0, read);
  const { frames } = scanFrames(slice, 1);
  if (frames.length === 0) throw new Error('session log has no complete header frame');
  const plain = zstdDecompressSync(slice.subarray(frames[0].start, frames[0].end));
  const newline = plain.indexOf(0x0a);
  return JSON.parse(plain.toString('utf8', 0, newline === -1 ? plain.length : newline));
}

/**
 * 一次 open 同时拿到文件身份和 header：列表要读几千个头部，多一次 open 就是几千次系统调用。
 * @param {string} path 日志路径
 * @returns {Promise<{info: object, header: object}>}
 */
async function readSnapshot(path) {
  const handle = await open(path, 'r');
  try {
    const info = await handle.stat({ bigint: true });
    const buf = Buffer.allocUnsafe(HEADER_PROBE_BYTES);
    const { bytesRead } = await handle.read(buf, 0, buf.length, 0);
    const key = String(info.size) + ':' + String(info.mtimeMs);
    const hit = headerCache.get(path);
    const header = hit !== undefined && hit.key === key ? hit.header : decodeHeaderFromBuffer(buf.subarray(0, bytesRead));
    if (hit === undefined || hit.key !== key) headerCache.set(path, { key, header });
    return { info, header };
  } finally {
    await handle.close();
  }
}

/** 从一段字节里解出 header 行。 */
function decodeHeaderFromBuffer(slice) {
  const { frames } = scanFrames(slice, 1);
  if (frames.length === 0) throw new Error('session log has no complete header frame');
  const plain = zstdDecompressSync(slice.subarray(frames[0].start, frames[0].end));
  const newline = plain.indexOf(0x0a);
  return JSON.parse(plain.toString('utf8', 0, newline === -1 ? plain.length : newline));
}

/**
 * header 快照缓存，键是文件的 (size, mtime)。
 *
 * 一次会话列表要读几千个头部，而头部几乎不变。按文件身份缓存，文件一动就失效，
 * 不需要任何失效协议。
 */
const headerCache = new Map();

/** 取（可能是缓存的）header。 */
function cachedHeader(path, info) {
  const key = String(info.size) + ':' + String(info.mtimeMs);
  const hit = headerCache.get(path);
  if (hit !== undefined && hit.key === key) return hit.header;
  const header = readHeaderQuick(path);
  headerCache.set(path, { key, header });
  return header;
}

/** 以固定并发跑完一个列表，结果保持输入顺序。 */
async function mapLimit(items, limit, task) {
  const out = new Array(items.length);
  let next = 0;
  const workers = new Array(Math.min(limit, items.length)).fill(0).map(async () => {
    for (;;) {
      const index = next++;
      if (index >= items.length) return;
      out[index] = await task(items[index], index);
    }
  });
  await Promise.all(workers);
  return out;
}

/**
 * 用运行时基类构造服务类。
 *
 * 这是完整实现，不是包装：读、写、stat、list 全部由本层承担。因此不需要
 * 导入原版后端插件，也不需要隔离域——隔离域只能复制服务，复制不了它要动用的
 * 那些内部状态。
 * @param {Function} Base 运行时的 SessionPersistence
 * @param {object} config 插件配置
 * @returns {Function}
 */
export function createLubricService(config, options = {}) {
  const provide = options.provide !== false;
  return class LubricSessionPersistence {
    constructor(ctx) {
      // 不继承宿主的 SessionPersistence：那个基类的全部职责就是 super(ctx, 'sessionPersistence')，
      // 为它 import 一次 @deepseek-ai/dsh-session-persistence 会拉起整棵依赖树（实测 2 秒）。
      // 服务本身就是挂在上下文上的一个值，直接挂。
      this.ctx = ctx;
      this.config = config;
      this.root = config.root || defaultRoot();
      /** 活跃写句柄：实时路由的目标，也是 flush 的刷新对象。 */
      this.writers = new Map();
      /** 已解析事件的进程级缓存，按文件指纹失效。 */
      this.eventCache = { entries: new Map(), total: 0 };
      // provide:false 时本类只作为「实现体」存在——宿主实例的方法会被替换成这里的，
      // 由宿主继续持有服务名，因此不注册第二个服务。
      if (provide) ctx.reflect.provide('sessionPersistence', this);

      // 宿主在 session/event 上逐条投递已发布事件、在 session/flush 上要一次
      // 持久化屏障、在 session/disposed 上收尾。不装这三个监听器，Session 的
      // 每条消息都停在内存里，磁盘上一个字节都不动。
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
          return (async () => {
            await writer.drainLive();
            await writer.flush();
          })();
        });
        const offDisposed = ctx.on('session/disposed', (session) => {
          const writer = this.writers.get(session.id);
          if (writer === undefined) return;
          writer.close().catch((error) => {
            ctx.logger?.warn?.('[dsh-lubric] 会话 "' + session.id + '" 的收尾写入失败：' + String(error));
          });
        });
        return () => {
          offEvent();
          offFlush();
          offDisposed();
        };
      }, 'dsh-lubric live routing');
    }

    /** 会话日志的绝对路径。 */
    _logPath(header) { return sessionLogPath(this.root, header.cwd, header.id); }

    /**
     * 解析一个会话当前的日志路径。会话目录按项目分片，因此要遍历项目目录。
     * @param {string} id 会话 id
     * @returns {Promise<string|undefined>}
     */
    async resolveCurrentLog(id) {
      const encoded = encodeSegment(id);
      let projects;
      try { projects = await readdir(this.root, { withFileTypes: true }); } catch { return undefined; }
      for (const project of projects) {
        if (!project.isDirectory()) continue;
        const dir = join(this.root, project.name, encoded);
        const path = join(dir, 'session.v4.jsonl.zstd');
        if (existsSync(path)) return path;
        // 历史 generation：会话确实存在，只是不归本后端读。说清楚比说「不存在」有用。
        const legacy = join(dir, 'session.jsonl.zstd');
        if (existsSync(legacy)) throw formatUnsupportedError(id, legacy);
      }
      return undefined;
    }

    /**
     * 新建会话并写头部帧。
     * @param {object} header 会话元数据
     * @param {object} [options] 创建选项
     * @returns {Promise<object>} 写句柄
     */
    async create(header, options) {
      runtimeLog('create id=' + header.id + ' cwd=' + String(header.cwd));
      options?.signal?.throwIfAborted();
      const inheritedEventCount = options?.inheritedEventCount ?? 0;
      const path = sessionLogPath(this.root, header.cwd, header.id);
      if (existsSync(path)) {
        const error = new Error('session "' + header.id + '" already exists');
        error.name = 'SessionAlreadyExistsError';
        error.sessionId = header.id;
        throw error;
      }
      await mkdir(dirname(path), { recursive: true });
      const frame = await encodeFrameAsync(headerLine(header) + '\n');
      await writeFile(path, frame);
      // 文件刚写下只有一帧：重新按「写打开」构造句柄，帧索引与撕裂尾检测都走同一条路径。
      const handle = await this._openWrite(header.id, path);
      return handle;
    }

    /**
     * 打开已有会话。
     * @param {string} id 会话 id
     * @param {'read'|'write'} access 访问方式
     * @param {object} [options] 打开选项
     * @returns {Promise<object>} 句柄
     */
    async open(id, access = 'read', options) {
      runtimeLog('open id=' + id + ' access=' + String(access));
      options?.signal?.throwIfAborted();
      const path = await this.resolveCurrentLog(id);
      if (path === undefined) {
        throw notFoundError(id);
      }
      if (!/session\.v4\.jsonl\.zstd$/.test(path)) throw formatUnsupportedError(id, path);
      if (access !== 'read') return this._openWrite(id, path, options);
      return this._openRead(id, path, options);
    }

    /**
     * 只观察一个会话，不读事件。
     * @param {string} id 会话 id
     * @returns {Promise<object|undefined>}
     */
    async stat(id) {
      let path;
      try {
        path = await this.resolveCurrentLog(id);
      } catch (error) {
        // 历史 generation 的会话对 stat 就是「没有可观察的当前产物」：
        // 列表要能继续，不能因为一条旧记录整页失败。
        if (error && error.name === 'SessionFormatUnsupportedError') return undefined;
        throw error;
      }
      if (path === undefined) return undefined;
      try {
        const info = await stat(path, { bigint: true });
        const header = cachedHeader(path, info);
        return {
          header,
          formatStatus: 'current',
          revision: revisionOf(info),
          sizeBytes: Number(info.size),
          location: { kind: 'jsonl', path },
        };
      } catch (error) {
        if (isENOENT(error)) return undefined;
        throw error;
      }
    }

    /**
     * 列出所有已落盘的会话。
     * @returns {Promise<object[]>}
     */
    async list() {
      let projects;
      try { projects = await readdir(this.root, { withFileTypes: true }); } catch { return []; }
      const dirs = await Promise.all(projects.filter((p) => p.isDirectory()).map(async (project) => {
        const projectDir = join(this.root, project.name);
        try {
          const entries = await readdir(projectDir, { withFileTypes: true });
          return entries.filter((entry) => entry.isDirectory()).map((entry) => join(projectDir, entry.name, 'session.v4.jsonl.zstd'));
        } catch {
          return [];
        }
      }));
      const paths = dirs.flat();
      const native = loadNative();
      // 原生批量扫描：线程池并发读盘 + 解压首帧，主线程不再逐个同步解压。
      if (native && typeof native.scanSessionHeaders === 'function') {
        const heads = native.scanSessionHeaders(paths);
        const out = [];
        for (const head of heads) {
          if (!head.header) continue;
          let header;
          try { header = JSON.parse(head.header); } catch { continue; }
          out.push({
            header,
            formatStatus: 'current',
            // revision 只是变更令牌：这里用文件身份里最便宜的两项，够列表判断「变没变」。
            revision: String(head.size) + ':' + String(head.mtimeMs),
            sizeBytes: head.size,
            location: { kind: 'jsonl', path: head.path },
          });
        }
        return out;
      }
      const snapshots = await mapLimit(paths, 32, async (path) => {
        try {
          const { info, header } = await readSnapshot(path);
          return {
            header,
            formatStatus: 'current',
            revision: revisionOf(info),
            sizeBytes: Number(info.size),
            location: { kind: 'jsonl', path },
          };
        } catch {
          return undefined; // 不是会话目录
        }
      });
      return snapshots.filter((snapshot) => snapshot !== undefined);
    }

    /** 每次追加都已 fsync：这里只是把它们再确认一遍。 */
    async flush() {
      await Promise.all([...this.writers.values()].map((handle) => handle.flush()));
    }

    /**
     * 构造写句柄：头部、继承切点、当前事件总数、撕裂尾，全部来自帧索引。
     * @param {string} path 日志路径
     * @param {object} header 头部
     * @param {number} inheritedEventCount 继承前缀长度
     * @param {object} native 原生会话
     * @param {number} totalLines 完整帧覆盖的总行数（含 header）
     * @param {number|undefined} tornTruncateTo 撕裂帧起点
     * @param {object[]} recovered 从撕裂帧恢复出的事件
     * @returns {object} 写句柄
     */
    _makeWriteHandle(path, header, inheritedEventCount, native, totalLines, tornTruncateTo, recovered) {
      const appended = recovered.slice();
      const reader = new LubricReadHandle(path, header.id, header, null, null, native, totalLines, 'shared-frozen',
        appended.length === 0 ? null : appended, this.eventCache);
      const state = {
        cursor: reader._count,
        pendingTruncate: tornTruncateTo,
        pendingTail: recovered.length === 0 ? null : recovered,
        cut: header.isSeeded === true ? undefined : 0,
        closed: false,
        /** 实时投递进来、还没落盘的事件（宿主按 session/event 逐条路由）。 */
        buffered: [],
        timer: undefined,
        /** 一次 drain 失败后暂停定时器，等下一次显式 flush 重试并报错。 */
        paused: false,
        draining: undefined,
      };

      const inheritedCut = () => {
        if (header.isSeeded !== true) return 0;
        if (state.cut !== undefined) return state.cut;
        state.cut = 0;
        for (const event of reader.materialize(0)) {
          if (event && event.type === 'session/end-seed' && event.data && event.data.inherited === true) state.cut = event.seq;
        }
        return state.cut;
      };

      /**
       * 把一批连续事件落盘。
       *
       * 顺序不能变：先截掉崩溃留下的撕裂字节，再把从里面恢复出的事件重新写稳，
       * 最后才接新批次。任何一步失败都保留状态，下次调用从头重试。
       * @param {object[]} events 连续批次
       */
      const persist = async (incoming, allowTrim = false) => {
        // 实时投递路径才允许裁掉已落盘前缀：缺口填充与重试回滚都可能把比游标更早
        // 的事件放回缓冲，它们不能参与本批校验，否则整条写链路会卡在永远失败的批次上。
        // 调用方显式 append 的批次不裁——那种不连续是真实的错，必须报出来。
        let from = 0;
        if (allowTrim) {
          while (from < incoming.length && incoming[from] !== null && typeof incoming[from] === 'object'
            && typeof incoming[from].seq === 'number' && incoming[from].seq < state.cursor) from += 1;
        }
        const events = from === 0 ? incoming : incoming.slice(from);
        if (events.length === 0) return;
        for (let index = 0; index < events.length; index++) {
          const seq = events[index] && events[index].seq;
          if (seq !== state.cursor + index) {
            const error = new Error('session "' + header.id + '": append seq mismatch at index ' + index
              + ', expected ' + (state.cursor + index) + ', got ' + String(seq));
            error.name = 'SessionPersistenceCorruptionError';
            throw error;
          }
        }
        // 截断撕裂尾、补写恢复出的事件、追加新批次，全部由原生侧一次完成；
        // 三者必须在同一帧内保持顺序，分开做会在中间留下可崩溃的窗口。
        const nativeWriter = loadNative();
        if (nativeWriter === null || typeof nativeWriter.appendEvents !== 'function') {
          throw new Error('dsh-lubric: 写路径需要带 appendEvents 的原生模块');
        }
        const lines = Buffer.from(events.map(eventLine).join('\n') + '\n', 'utf8');
        nativeWriter.appendEvents('jsonl', path, '', lines);
        state.pendingTruncate = undefined;
        state.pendingTail = null;
        // 恢复出的事件已经随这一帧写稳，读句柄不再需要单独的撕裂尾视图。
        reader._tail = null;
        reader._all = null;
        state.cursor += events.length;
      };

      /** 把缓冲的事件写成一批；失败时保留它们并暂停自动重试。 */
      const drainLive = async () => {
        if (state.timer !== undefined) {
          clearTimeout(state.timer);
          state.timer = undefined;
        }
        state.paused = false;
        while (state.buffered.length > 0) {
          const batch = state.buffered.splice(0);
          try {
            await persist(batch, true);
          } catch (error) {
            // 只把没落盘的那部分放回去：把已写入的事件也塞回缓冲，下一次必然在
            // index 0 撞上 seq 校验，整条链路就再也不会前进。
            state.buffered = batch.filter((event) => event !== null && typeof event === 'object'
              && typeof event.seq === 'number' && event.seq >= state.cursor).concat(state.buffered);
            state.paused = true;
            runtimeLog('drain FAILED id=' + header.id + ' cursor=' + state.cursor
              + ' kept=' + state.buffered.length + ': ' + (error && error.message || error));
            throw error;
          }
        }
      };

      const handle = {
        id: header.id,
        header,
        access: 'write',
        get inheritedEventCount() { return inheritedCut(); },
        async append(events, opts) {
          if (state.closed) throw new Error('session handle is closed');
          opts?.signal?.throwIfAborted();
          if (!Array.isArray(events) || events.length === 0) return;
          runtimeLog('append id=' + header.id + ' count=' + events.length + ' cursor=' + state.cursor);
          try {
            await persist(events);
          } catch (error) {
            runtimeLog('append FAILED id=' + header.id + ': ' + (error && error.stack || error));
            throw error;
          }
        },
        /**
         * 接收宿主实时路由的一个事件。
         *
         * 宿主在 session/event 上逐条投递已发布事件；这里攒批，到点写一批。
         * 不攒批就是每个事件一次 fsync，代价与收益完全不成比例。
         * @param {object} event 已发布事件
         * @param {(error: unknown) => void} reportBackgroundFailure 后台失败上报
         */
        enqueueLive(event, reportBackgroundFailure, session) {
          if (state.closed) return;
          // 宿主只投递**已发布**事件。Session 在 announce 之前产生的那些（resume 的
          // setup 阶段）不会发布，于是序号出现空洞——直接排进缓冲会在落盘时撞上
          // seq 校验。缺口用 Session 自己的完整日志补：那是这些事件的权威来源。
          const seq = event === null || typeof event !== 'object' ? undefined : event.seq;
          // 缺口的基准是「缓冲里最后一个事件之后」——用 cursor + length 会在缓冲里
          // 混入更早事件时算错位置，从而把已经落盘的序号又填一遍。
          const tail = state.buffered.length > 0 ? state.buffered[state.buffered.length - 1] : undefined;
          const expected = tail !== undefined && typeof tail.seq === 'number' ? tail.seq + 1 : state.cursor;
          // 序号不前进的事件一律丢弃：既包括已落盘又被回滚递回来的，也包括宿主
          // 重放、缓冲里已经排队的那一条。放进去只会在磁盘上写出重复行。
          if (typeof seq === 'number' && seq < expected) {
            runtimeLog('live DUP id=' + header.id + ' seq=' + seq + ' expected=' + expected);
            return;
          }
          if (typeof seq === 'number' && seq > expected && session !== undefined
            && typeof session.snapshotEvents === 'function') {
            const gap = session.snapshotEvents(expected).slice(0, seq - expected);
            for (const missing of gap) state.buffered.push(missing);
            runtimeLog('live GAP id=' + header.id + ' filled=' + gap.length + ' from=' + expected);
          }
          state.buffered.push(event);
          if (state.timer !== undefined || state.paused) return;
          state.timer = setTimeout(() => {
            state.timer = undefined;
            drainLive().catch(reportBackgroundFailure);
          }, LIVE_WRITE_BATCH_MAX_DELAY_MS);
        },
        /** 把实时缓冲写完；宿主在 session/flush 上等它。 */
        drainLive,
        async flush() {
          if (state.closed) throw new Error('session handle is closed');
          await drainLive();
        },
        async read(offset, length, opts) {
          if (state.closed) throw new Error('session handle is closed');
          opts?.signal?.throwIfAborted();
          const events = (offset === 0 || offset === undefined) && length === undefined
            ? await reader.materializeAll()
            : reader.materialize(offset, length);
          // 交出去的条数必须与游标一致：调用方拿它当「已落盘多少条」，
          // 不一致就会在补齐后缀时从错的位置开始 append。
          if (events.length !== state.cursor) {
            runtimeLog('read MISMATCH id=' + header.id + ' returned=' + events.length + ' cursor=' + state.cursor);
          }
          return { eventState: 'shared-frozen', events: freezeEventGraph(events) };
        },
        async close() {
          state.closed = true;
          handle._release();
        },
        _release: () => { this.writers.delete(header.id); },
        async [Symbol.asyncDispose]() { state.closed = true; },
      };

      // 释放时要先把缓冲写完：宿主在 session/disposed 上调用 close，丢缓冲就是丢消息。
      const originalClose = handle.close;
      handle.close = async () => {
        try {
          await drainLive();
        } catch (error) {
          runtimeLog('close drain FAILED id=' + header.id + ': ' + (error && error.stack || error));
          throw error;
        } finally {
          await originalClose.call(handle);
        }
      };

      return handle;
    }
    /**
     * 写打开：只取头部、帧索引与撕裂尾，不解码全量。
     * @param {string} id 会话 id
     * @param {string} path 日志路径
     * @returns {Promise<object>}
     */
    async _openWrite(id, path) {
      // 同一会话只能有一个写句柄：两个句柄各自维护 cursor，同时追加会写出重复序号。
      if (this.writers.has(id)) {
        const error = new Error('session "' + id + '" is already owned by another write handle');
        error.name = 'SessionAlreadyOwnedError';
        error.sessionId = id;
        throw error;
      }
      const native = loadNative();
      if (native === null) throw new Error('dsh-lubric: write path requires the native module');
      let fast = null;
      let total = 0;
      const idx = readIndex(path);
      if (idx) {
        try {
          const candidate = native.NativeSession.openFast(path, idx.frameTable);
          if (candidate.importIndex(idx.lines)) {
            fast = candidate;
            total = candidate.indexedLines();
          }
        } catch (error) {
          if (process.env.LUBRIC_TRACE) {
            console.log('[lubric] index unusable for ' + String(id).slice(-12) + ': ' + String(error && error.message || error));
          }
        }
      }
      if (fast === null) {
        fast = native.NativeSession.open(path);
        total = fast.buildIndex();
        try { writeIndex(path, fast.frameTable(), fast.exportIndex()); } catch { /* 缓存失败不影响写 */ }
      }
      if (!Number.isSafeInteger(total) || total < 1) {
        throw new Error('dsh-lubric: session "' + id + '" has no header line');
      }
      const header = readHeaderOf(fast, id);
      const tornStart = fast.tornStart();
      const tornTruncateTo = typeof tornStart === 'number' ? tornStart : undefined;
      const recovered = tornTruncateTo === undefined ? [] : recoverTornTailEvents(path, tornTruncateTo);
      const handle = this._makeWriteHandle(path, header, 0, fast, total, tornTruncateTo, recovered);
      this.writers.set(id, handle);
      return handle;
    }

    /**
     * 只读打开：帧索引 → 惰性原生 → 纯 JS，逐级退让但不返回错误结果。
     * @param {string} id 会话 id
     * @param {string} path 日志路径
     * @returns {Promise<object>}
     */
    async _openRead(id, path) {
      const idx = readIndex(path);
      if (idx) {
        const native = loadNative();
        if (native) {
          try {
            const fast = native.NativeSession.openFast(path, idx.frameTable);
            if (fast.importIndex(idx.lines)) {
              const total = fast.indexedLines();
              return new LubricReadHandle(path, id, readHeaderOf(fast, id), null, null, fast, total,
                'shared-frozen', tornTailOf(fast, path), this.eventCache);
            }
          } catch (error) {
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
        // 全量读只在日志小到能放进一个字符串时走；超大日志必须走按帧惰性路径。
        if (bytesPerFrame < 4096 && info.compressedBytes * 6 <= MAX_SINGLE_DECODE) {
          if (this.config?.autoCompact !== false) scheduleCompact(path, this.config);
          const chunk = lazy.readAll();
          const ends = new Uint32Array(chunk.ends.buffer.slice(chunk.ends.byteOffset, chunk.ends.byteOffset + chunk.ends.byteLength));
          const headerEnd = ends.length > 0 ? ends[0] : 0;
          let header;
          try { header = JSON.parse(chunk.data.toString('utf8', 0, headerEnd)); } catch { header = { id }; }
          return new LubricReadHandle(path, id, header, chunk.data, ends,
            null, 0, 'shared-frozen', tornTailOf(lazy, path), this.eventCache);
        }
        const total = lazy.buildIndex();
        try { writeIndex(path, lazy.frameTable(), lazy.exportIndex()); } catch { /* 缓存失败不影响读 */ }
        return new LubricReadHandle(path, id, readHeaderOf(lazy, id), null, null, lazy, total,
          'shared-frozen', tornTailOf(lazy, path), this.eventCache);
      }

      return openJsFallback(path, id);
    }
  };
}
