/**
 * SQLite 后端的完整实现：直接读写官方 schema 的数据库。
 *
 * 表结构、触发器、视图都来自官方 v3 schema——我们只是换一套读写实现，
 * 数据库文件本身与官方完全兼容，卸载插件后官方后端能直接接手。
 * 事件读取全程在原生侧完成（读、解压、拼装），JS 只做 JSON.parse。
 * @module dsh-lubric/sqlite-backend
 */
import { DatabaseSync } from 'node:sqlite';
import { existsSync } from 'node:fs';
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
      if (native === null || typeof native.sqliteReadFullEvents !== 'function') {
        throw new Error('dsh-lubric: SQLite 接管需要带 sqliteReadFullEvents 的原生模块');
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
      const snapshot = await this.stat(id);
      if (snapshot === undefined) {
        const error = new Error('Session not found: ' + id);
        error.name = 'SessionPersistenceNotFoundError';
        throw error;
      }
      return new SqliteHandle(this, snapshot, access);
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

  /** 全量读取：原生读库 → 解压 → 拼完整事件 JSON，这里只做 JSON.parse。 */
  async _materializeAll() {
    if (this._all !== null) return this._all;
    const native = this.owner.native;
    const merged = native.sqliteReadFullEvents(this.owner.dbPath, this.id);
    const db = new DatabaseSync(this.owner.dbPath, { readOnly: true });
    let count;
    try {
      count = Number(db.prepare('select count(*) as n from session_events where session_id = ?').get(this.id).n);
    } finally { db.close(); }
    const ends = new Uint32Array(merged.buffer.slice(merged.byteOffset, merged.byteOffset + count * 4));
    const text = merged.subarray(count * 4);
    const events = new Array(count);
    let start = 0;
    for (let i = 0; i < count; i++) {
      events[i] = JSON.parse(text.toString('utf8', start, ends[i]));
      start = ends[i];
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
    const written = this.owner.native.sqliteAppendEvents(this.owner.dbPath, this.id, lines);
    this._written += written;
    // 已缓存的全量结果作废：下一次 read 必须看到新写入的事件。
    this._all = null;
  }

  async flush() {}

  async close() { this._closed = true; }

  async [Symbol.asyncDispose]() { this._closed = true; }
}