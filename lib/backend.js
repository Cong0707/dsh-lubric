/**
 * 统一存储后端：JSONL 与 SQLite 共用同一套接口。
 *
 * 区别只在 `this.backend`：它由原生侧的 detectBackend 决定，
 * 之后所有读写都走同一组原生入口（readEvents / appendEvents / listSessions / statSession），
 * 后端差异不再泄漏到 JS。
 * @module dsh-lubric/backend
 */
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { loadNative } from './native.js';

/** 读句柄的事件状态标记。 */
const EVENT_STATE = 'shared-frozen';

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
      const bare = id.startsWith('session-') ? id : 'session-' + id;
      let projects;
      try { projects = readdirSync(this.root); } catch { return undefined; }
      for (const project of projects) {
        if (project.startsWith('.')) continue;
        const dir = join(this.root, project, bare);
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
          id: record.id ?? header.id,
          header,
          inheritedEventCount: header.isSeeded === true ? 0 : 0,
        });
      }
      return records;
    }

    async stat(id) {
      const target = this.targetOf(id);
      if (target === undefined) return undefined;
      const raw = this.native.statSession(this.backend, target, id);
      if (raw === null || raw === undefined) return undefined;
      const header = JSON.parse(raw);
      return { id: header.id ?? id, header, inheritedEventCount: 0 };
    }

    async open(id, access) {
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
      const header = JSON.parse(raw);
      const handle = new Handle(this, id, target, header, access);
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

    async create(header) {
      if (this.backend !== 'sqlite') {
        throw new Error('dsh-lubric: JSONL 后端的 create 由宿主写入路径负责');
      }
      this.native.sqliteCreateSession(this.dbPath, JSON.stringify(header));
      return this.open(header.id, 'write');
    }

    async flush() {}
  };
}

/** 会话句柄：读走原生全量路径，写走原生增量路径。 */
class Handle {
  constructor(owner, id, target, header, access) {
    this.owner = owner;
    this.id = id;
    this.target = target;
    this.header = header;
    this.access = access;
    this._closed = false;
    this._all = null;
    this._written = 0;
    /** 实时投递进来、还没落盘的事件。 */
    this._buffered = [];
    this._timer = undefined;
    /** 一次 drain 失败后暂停定时器，等下一次显式 flush 重试并报错。 */
    this._paused = false;
  }

  /** 全量读出：原生侧完成读取与解压，这里逐行解析。 */
  async _materializeAll() {
    if (this._all !== null) return this._all;
    const { ends, text } = this.owner.native.readEvents(this.owner.backend, this.target, this.id);
    const count = ends.length / 4;
    const table = new Uint32Array(ends.buffer.slice(ends.byteOffset, ends.byteOffset + ends.length));
    const events = new Array(count);
    let start = 0;
    for (let i = 0; i < count; i++) {
      events[i] = JSON.parse(text.toString('utf8', start, table[i]));
      start = table[i];
    }
    this._all = events;
    this._written = events.length;
    return events;
  }

  async read(offset = 0, length) {
    if (this._closed) throw new Error('session handle is closed');
    if ((offset === 0 || offset === undefined) && length === undefined) {
      return { eventState: EVENT_STATE, events: await this._materializeAll() };
    }
    const all = await this._materializeAll();
    const start = Math.max(0, Number(offset) | 0);
    const end = length === undefined ? all.length : Math.min(all.length, start + (Number(length) | 0));
    return { eventState: EVENT_STATE, events: all.slice(start, end) };
  }

  async append(events) {
    if (this._closed) throw new Error('session handle is closed');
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
    const lines = Buffer.from(events.map((event) => JSON.stringify(event)).join('\n') + '\n', 'utf8');
    const written = this.owner.native.appendEvents(this.owner.backend, this.target, this.id, lines);
    this._written += written;
    this._all = null;
  }

  /** 写句柄初始化：读一遍已落盘事件，确定 append 的起始序号。 */
  async materializeForWrite() {
    const all = await this._materializeAll();
    this._written = all.length;
  }

  /** 接收宿主逐条投递的已发布事件，攒成一批再落盘。 */
  enqueueLive(event, reportBackgroundFailure, session) {
    if (this._closed) return;
    const seq = event === null || typeof event !== 'object' ? undefined : event.seq;
    // 已落盘的事件直接丢弃：缺口填充或重试回滚都可能把旧事件递回来。
    if (typeof seq === 'number' && seq < this._written) return;
    // 宿主只投递已发布事件；setup 阶段的事件不发布，序号会出现空洞。
    const tail = this._buffered.length > 0 ? this._buffered[this._buffered.length - 1] : undefined;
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
        this._buffered = batch.filter((item) => item !== null && typeof item === 'object'
          && typeof item.seq === 'number' && item.seq >= this._written).concat(this._buffered);
        this._paused = true;
        throw error;
      }
    }
  }

  async flush() {
    if (this._closed) throw new Error('session handle is closed');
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