/**
 * SQLite 后端的完整实现：直接读写官方 schema 的数据库。
 *
 * 表结构、触发器、视图都来自官方 v3 schema——我们只是换一套读写实现，
 * 数据库文件本身与官方完全兼容，卸载插件后官方后端能直接接手。
 * 事件读取全程在原生侧完成（读、解压、拼装），JS 只做 JSON.parse。
 * @module dsh-lubric/sqlite-backend
 */
import { DatabaseSync } from 'node:sqlite';
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { loadNative } from './native.js';

/** 一次 read 返回的默认状态标记。 */
const EVENT_STATE = 'shared-frozen';

/**
 * 创建一个以 SQLite 数据库为存储的后端实现。
 * @param {object} config 插件配置
 * @returns {Function}
 */
export function createSqliteBackend(config, options = {}) {
  const provide = options.provide !== false;
  return class LubricSqlitePersistence {
    constructor(ctx) {
      this.ctx = ctx;
      this.config = config;
      this.dbPath = join(config.root, '.segments', 'sessions.sqlite');
      this.writers = new Map();
      const native = loadNative();
      if (native === null || typeof native.readEvents !== 'function' || typeof native.appendEvents !== 'function') {
        throw new Error('dsh-lubric: SQLite 接管需要带 readEvents/appendEvents 的原生模块');
      }
      this.native = native;
      // provide:false 时只作为「实现体」存在，由宿主实例持有服务名。
      if (provide && typeof ctx.reflect?.provide === 'function') ctx.reflect.provide('sessionPersistence', this);
    }

    /** 元数据连接：列表与 stat 只读少量行，用内置驱动即可。 */
    meta() {
      return new DatabaseSync(this.dbPath, { readOnly: true });
    }

    async list() {
      const db = this.meta();
      try {
        const rows = db.prepare('select session_id, header, head_segment_id, head_segment_uuid, inherited_count, base_seq, event_count from session_heads order by session_id').all();
        return rows.map((row) => ({
          id: row.session_id,
          header: JSON.parse(row.header),
          inheritedEventCount: Number(row.inherited_count),
          eventCount: Number(row.event_count),
          revision: String(row.base_seq) + ':' + String(row.event_count),
        }));
      } finally { db.close(); }
    }

    async stat(id) {
      const db = this.meta();
      try {
        const row = db.prepare('select session_id, header, inherited_count, base_seq, event_count from session_heads where session_id = ?').get(id);
        if (row === undefined) return undefined;
        return {
          id: row.session_id,
          header: JSON.parse(row.header),
          inheritedEventCount: Number(row.inherited_count),
          eventCount: Number(row.event_count),
          revision: String(row.base_seq) + ':' + String(row.event_count),
        };
      } finally { db.close(); }
    }

    async create() {
      throw new Error('dsh-lubric: SQLite 后端的 create 尚未实现');
    }

    async open(id, access) {
      if (!existsSync(this.dbPath)) throw new Error('dsh-lubric: SQLite 数据库不存在：' + this.dbPath);
      let snapshot = await this.stat(id);
      // 库里没有但磁盘上还有 JSONL 版本：按需导入。官方后端也是这个时机做迁移。
      if (snapshot === undefined) {
        const imported = await this.importFromJsonl(id);
        if (imported) snapshot = await this.stat(id);
      }
      if (snapshot === undefined) {
        const error = new Error('Session not found: ' + id);
        error.name = 'SessionPersistenceNotFoundError';
        throw error;
      }
      return new SqliteHandle(this, snapshot, access);
    }

    /** 在存储根目录里找某个会话的 JSONL 日志。 */
    findJsonlLog(id) {
      const root = this.config.root;
      let projects;
      try { projects = readdirSync(root); } catch { return undefined; }
      for (const project of projects) {
        const candidate = join(root, project, 'session-' + id, 'session.v4.jsonl.zstd');
        if (existsSync(candidate)) return candidate;
        const dir = join(root, project, 'session-' + id);
        if (existsSync(dir)) {
          const files = readdirSync(dir).filter((name) => name.startsWith('session.v4.jsonl.zstd'));
          if (files.length > 0) return join(dir, files[0]);
        }
      }
      return undefined;
    }

    /**
     * 把一个会话的 JSONL 历史导入 SQLite。
     * 读与写都在原生侧完成：读出一行一行完整事件，再把除 header 外的行整体导入。
     * @param {string} id 会话 id
     * @returns {Promise<boolean>} 是否导入成功
     */
    async importFromJsonl(id) {
      const logPath = this.findJsonlLog(id);
      if (logPath === undefined) return false;
      const native = this.native;
      const { ends: endsBuf, text } = native.readEvents('jsonl', logPath, '');
      const rows = endsBuf.length / 4;
      if (rows < 1) return false;
      const table = new Uint32Array(endsBuf.buffer.slice(endsBuf.byteOffset, endsBuf.byteOffset + endsBuf.length));
      const headerLine = text.toString('utf8', 0, table[0]);
      const header = JSON.parse(headerLine);
      // JSONL 的 header.id 带 session- 前缀，调用方传入的 id 可能不带。
      const bare = id.startsWith('session-') ? id : 'session-' + id;
      if (header.id !== id && header.id !== bare) return false;
      // 事件行：第 2 行起。原生导入要求以换行分隔的连续事件。
      const slices = [];
      for (let i = 1; i < rows; i++) {
        slices.push(text.subarray(table[i - 1], table[i]));
        slices.push(Buffer.from('\n'));
      }
      const lines = Buffer.concat(slices);
      native.sqliteImportSession(this.dbPath, id, Buffer.from(headerLine, 'utf8'), lines);
      return true;
    }

    async flush() {}
  };
}

/** 会话句柄：读走原生全量路径，写暂未实现。 */
class SqliteHandle {
  constructor(owner, snapshot, access) {
    this.owner = owner;
    this.id = snapshot.id;
    this.header = snapshot.header;
    this.inheritedEventCount = snapshot.inheritedEventCount;
    this.access = access;
    this._closed = false;
    this._all = null;
    /** 已经写入的事件条数，用于 append 的连续性校验。 */
    this._written = snapshot.eventCount ?? 0;
  }

  /**
   * 全量读取：走统一存储入口，原生侧完成查行、并行解压与事件拼装。
   * 这里只负责逐行 JSON.parse —— 一次性整块转字符串会撞 V8 的 512 MB 上限。
   */
  async _materializeAll() {
    if (this._all !== null) return this._all;
    const native = this.owner.native;
    const { ends: endsBuf, text } = native.readEvents('sqlite', this.owner.dbPath, this.id);
    const count = endsBuf.length / 4;
    const table = new Uint32Array(endsBuf.buffer.slice(endsBuf.byteOffset, endsBuf.byteOffset + endsBuf.length));
    const events = new Array(count);
    let start = 0;
    for (let i = 0; i < count; i++) {
      events[i] = JSON.parse(text.toString('utf8', start, table[i]));
      start = table[i];
    }
    this._all = events;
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

  /**
   * 追加一批事件。编码、压缩与事务都在原生侧完成；这里只负责序列化与游标失效。
   * @param {object[]} events 连续事件
   */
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
    const lines = Buffer.from(events.map((event) => JSON.stringify(event)).join('\n'), 'utf8');
    const written = this.owner.native.appendEvents('sqlite', this.owner.dbPath, this.id, lines);
    this._written += written;
    // 已缓存的全量结果作废：下一次 read 必须看到新写入的事件。
    this._all = null;
  }

  async flush() {}

  async close() { this._closed = true; }

  async [Symbol.asyncDispose]() { this._closed = true; }
}