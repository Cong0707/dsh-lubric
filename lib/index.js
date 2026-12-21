/**
 * dsh-lubric —— DSH 会话持久化与加载加速层。
 *
 * 两种模式：
 *   observe   只登记，不接管任何东西（默认，零风险）
 *   takeover  原版后端挂到隔离域当 inner，读路径走我们的加速实现
 *
 * 铁律：卸载后磁盘上不能留下任何第二种东西，原版必须能完整读写（见 docs/03）。
 *
 * @module dsh-lubric
 */
import z from '@deepseek-ai/schemastery';
import { createBackend } from './backend.js';
import { installFastOpen } from './fast-open.js';
import { startBackgroundCompaction } from './compactor.js';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { appendFileSync } from 'node:fs';

/** 与原版一致的默认会话根目录（尊重 DSH_HOME）。 */
function defaultSessionsRoot() {
  const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
  return join(home, 'sessions');
}

export const name = 'dsh-lubric';

export const Config = z.object({
  mode: z.union([z.const('observe'), z.const('takeover')]).default('observe'),
  root: z.string().default(''),
  index: z.boolean().default(true),
  frameEvents: z.natural().min(8).default(512),
  autoCompact: z.boolean().default(true),
  backgroundCompact: z.boolean().default(false),
  // 允许接管哪些后端。默认只接管 JSONL 实现：SQLite 等后端有各自的存储与查询
  // 结构，把 JSONL 的方法装上去会直接写坏数据。
  backends: z.array(z.string()).default(['JsonlSessionPersistence', 'SqliteSessionPersistence']),
});

/**
 * 把不同代际的 JSONL 后端模块统一成 cordis 插件。
 * 0.2.x：模块自带 apply/name，直接返回。
 * 0.1.x：只有 default class，构造函数签名 (ctx, config)，包一层。
 */
export function wrapLegacyBackend(module) {
  if (typeof module.apply === 'function') return module;
  const Backend = module.default;
  if (typeof Backend !== 'function') throw new Error('dsh-lubric: 无法识别的 JSONL 后端导出');
  return {
    name: 'session-persistence-jsonl',
    apply(ctx, config) { new Backend(ctx, config); },
  };
}

/** 最小可用日志出口。 */
function log(ctx, level, message) {
  const line = '[dsh-lubric] ' + message;
  const logger = ctx && ctx.logger;
  if (logger && typeof logger[level] === 'function') logger[level](line);
  // 同时打一份到 stdout：启动阶段的诊断不该依赖日志级别配置
  const sink = level === 'warn' ? console.warn : console.log;
  sink(line);
}

/**
 * 插件入口。
 * @param {import('@deepseek-ai/cordis').Context} ctx
 * @param {{mode: string, root: string, index: boolean, frameEvents: number}} config
 */
export async function apply(ctx, config) {
  bootLog('apply 进入，mode=' + String(config && config.mode) + '，进程已运行 ' + Math.round(process.uptime() * 1000) + 'ms');
  if (config.mode !== 'takeover') {
    log(ctx, 'info', 'observe 模式：不接管 sessionPersistence，不改任何文件');
    bootLog('observe 模式，退出');
    return;
  }
  // patch 已经禁用了原版后端：这里一旦失败，就没有任何服务提供 sessionPersistence，
  // 依赖它的服务会全部不可用。因此失败必须喊出来，不能静默。
  try {
    await takeOver(ctx, config);
    bootLog('接管成功，进程已运行 ' + Math.round(process.uptime() * 1000) + 'ms');
  } catch (error) {
    bootLog('接管失败：' + (error && error.stack || error));
    console.error('[dsh-lubric] 接管失败，会话持久化服务未提供：' + (error && error.stack || error));
    throw error;
  }
}

/**
 * 一个后端实例的类名。
 *
 * 宿主换用别的持久化后端时，唯一可靠的判断依据就是它的实现类：接口方法名完全
 * 相同（create/open/stat/list/flush），只有类名能区分 JSONL 与 SQLite 这类不同存储。
 * @param {unknown} inner 会话持久化实例
 * @returns {string}
 */
export function backendNameOf(inner) {
  if (inner === null || typeof inner !== 'object') return '';
  const constructor = inner.constructor;
  return typeof constructor === 'function' && typeof constructor.name === 'string' ? constructor.name : '';
}

/**
 * 是否该接管这个后端。
 *
 * 白名单语义：默认只认 JSONL 实现。不认识的后端一律不碰——把 JSONL 的读写方法
 * 装到 SQLite 后端上会直接破坏数据。
 * @param {unknown} inner 会话持久化实例
 * @param {string[]|undefined} allowed 白名单
 * @returns {boolean}
 */
export function shouldTakeOver(inner, allowed) {
  const list = Array.isArray(allowed) && allowed.length > 0 ? allowed : ['JsonlSessionPersistence'];
  return list.includes(backendNameOf(inner));
}

/** 启动诊断：写到 ~/.dsh/lubric-boot.log，终端看不到时也能事后查。 */
function bootLog(message) {
  try {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    appendFileSync(join(home, 'lubric-boot.log'), new Date().toISOString() + ' ' + message + '\n');
  } catch { /* 诊断写失败不影响插件 */ }
}
/**
 * 接管：把本插件的实现装到宿主的 sessionPersistence 实例上。
 *
 * 不注册自己的服务、也不禁用原版后端。原版后端照常装配并注册服务，本插件等它
 * 就位之后，把 create/open/stat/list/flush 换成自己的实现。这样不依赖补丁的应用
 * 顺序，也不依赖原版那一行在装配里的 id——那两件事一旦不同，用 disabled 去关原版
 * 就会留下「两边都注册」的冲突。
 * @param {import('@deepseek-ai/cordis').Context} ctx
 * @param {object} config 插件配置
 */
async function takeOver(ctx, config) {
  const root = config.root || defaultSessionsRoot();
  const injected = ctx.inject(['sessionPersistence', 'sessionData'], (scope) => {
    const inner = scope.sessionPersistence;
    if (inner === undefined || inner === null) return;
    const backendName = backendNameOf(inner);
    const allowed = Array.isArray(config.backends) ? config.backends : ['JsonlSessionPersistence'];
    if (!shouldTakeOver(inner, allowed)) {
      // 宿主换成了别的后端（例如官方 SQLite）：保持官方实现，绝不替换它的方法。
      bootLog('跳过接管：后端是 ' + (backendName || '(未知)') + '，不在白名单 ' + allowed.join(','));
      log(scope, 'info', '检测到后端 ' + (backendName || '(未知)') + '，本插件保持沉默，继续使用官方实现');
      return;
    }
    const mark = Date.now();
    // 接口统一：后端差异由原生侧的 detectBackend 决定，这里只创建一个实现。
    const Service = createBackend({ ...config, root }, { provide: false });
    const impl = new Service(scope);
    for (const method of ['create', 'open', 'stat', 'list', 'flush']) {
      inner[method] = impl[method].bind(impl);
    }
    // 快速读取需要 impl 的 native / targetOf：把实例挂上去供后续查找。
    inner.__lubricImpl = impl;
    bootLog('接管 sessionPersistence 实例 ' + (Date.now() - mark) + 'ms');
    log(scope, 'info', 'takeover 模式：读、写、stat、list 由本插件提供');
    // Sodium 路线：sessionData 的只读打开跳过核心的两遍全量校验与 surface 回放。
    // 这一步异步加载 DSH 内部模块，失败必须显式报出来，不能静默退回慢路径。
    void installFastOpen(scope).then(
      () => {
        bootLog('sessionData 快速只读接管完成');
        void reconnectLiveSessions(scope, impl).catch((error) => {
          bootLog('重连 live 会话失败：' + String(error && error.stack || error));
        });
      },
      (error) => {
        bootLog('sessionData 快速只读接管失败：' + String(error));
        log(scope, 'warn', 'sessionData 快速读接管失败，只读打开走核心慢路径：' + String(error));
      },
    );

    // 压缩是主线程同步重活（每个文件 1–2 秒），会与 agent 流式接收抢事件循环。
    // 默认关闭：需要清理旧碎帧时再显式打开。
    if (config.backgroundCompact === true) {
      const compactor = startBackgroundCompaction(scope, {
        root,
        frameEvents: config.frameEvents,
        onEvent: (e) => log(scope, e.kind === 'failed' ? 'warn' : 'info', `${e.kind}: ${e.path}${e.reason ? ' (' + e.reason + ')' : ''}`),
      });
      log(scope, 'info', '后台补偿合并已排期（不阻塞启动）');
      void compactor;
    }
  });
  // 原版后端缺席时 inject 会一直等：不接管，也不该静默。
  let attached = false;
  const probe = setInterval(() => {
    if (attached) { clearInterval(probe); return; }
  }, 1000);
  setTimeout(() => {
    clearInterval(probe);
    if (!attached) bootLog('警告：10 秒内未检测到 sessionPersistence，本插件未接管');
  }, 10000).unref?.();
  await injected;
  attached = true;
}

/**
 * 热重载后把已打开（live）会话的写入重新接上。
 *
 * 插件重载会 dispose 旧 scope 的 session/event、session/flush 监听，重载前就 live
 * 的会话随即失去 writer，事件只留在内存里（12-18 热重载后本会话、集群和new-api、
 * 你好 等会话的写入就是这样断掉的）。对每个 live 会话：
 *   1) 旧 data.handle（若有）先刷完缓冲并关闭；
 *   2) 用新 impl 重新 open(write)，_written = 磁盘 eventCount；
 *   3) 把内存里 seq >= eventCount 的事件补进 writer 缓冲（enqueueLive），写回磁盘；
 *   4) 把 data.flush / data.close 重新绑到新 handle 上。
 * @param {import('@deepseek-ai/cordis').Context} scope
 * @param {object} impl 新的持久化实现实例
 */
async function reconnectLiveSessions(scope, impl) {
  const sessions = typeof scope.get === 'function' ? scope.get('sessions') : undefined;
  if (sessions === undefined || sessions === null || typeof sessions.list !== 'function') return;
  let live;
  try { live = sessions.list(); } catch { return; }
  if (!Array.isArray(live) || live.length === 0) return;
  let resumed = 0;
  for (const session of live) {
    try {
      const id = session && typeof session.id === 'string' ? session.id : undefined;
      if (id === undefined) continue;
      const data = session.data;
      if (data === undefined || data === null || data.writable !== true || !Array.isArray(data.events)) continue;
      if (impl.writers.has(id)) continue;
      const oldHandle = data.handle;
      if (oldHandle !== undefined && oldHandle !== null && typeof oldHandle.close === 'function') {
        try { await oldHandle.close(); } catch (error) {
          log(scope, 'warn', '重连 live 会话 ' + id.slice(0, 24) + '：旧写句柄收尾失败：' + String(error));
        }
      }
      const handle = await impl.open(id, 'write');
      const events = data.events;
      const report = (error) => log(scope, 'warn', '会话 "' + id + '" 的后台写入失败（事件已保留待重试）：' + String(error));
      const backlog = Math.max(0, events.length - handle._written);
      for (let i = handle._written; i < events.length; i++) handle.enqueueLive(events[i], report, session);
      let storedCount = events.length;
      data.handle = handle;
      data.storedCount = storedCount;
      data.flush = function flush() {
        const target = handle;
        return this.serial(async () => {
          const suffix = this.snapshotEvents(storedCount);
          if (suffix.length > 0) await target.append(suffix);
          storedCount += suffix.length;
        });
      };
      data.close = function close() { return this.closing ??= this.serial(() => handle.close()); };
      if (typeof data.serial !== 'function') {
        data.serial = function serial(operation) {
          const queue = this.queue ?? (this.queue = Promise.resolve());
          const run = queue.then(operation);
          this.queue = run.then(() => void 0, () => void 0);
          return run;
        };
      }
      resumed += 1;
      bootLog('重连 live 会话 ' + id.slice(0, 24) + '：内存 ' + events.length + ' 条，磁盘 ' + handle._written + ' 条，补写 ' + backlog + ' 条');
    } catch (error) {
      log(scope, 'warn', '重连 live 会话失败：' + String(error && error.stack || error));
    }
  }
  if (resumed > 0) log(scope, 'info', '热重载后重连 live 会话 ' + resumed + ' 个');
}
