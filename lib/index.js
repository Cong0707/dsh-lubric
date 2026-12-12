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
import { createLubricService } from './persistence.js';
import { startBackgroundCompaction } from './compactor.js';
import { homedir } from 'node:os';
import { join } from 'node:path';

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
  backgroundCompact: z.boolean().default(true),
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
  if (config.mode !== 'takeover') {
    log(ctx, 'info', 'observe 模式：不接管 sessionPersistence，不改任何文件');
    return;
  }

  const root = config.root || defaultSessionsRoot();

  // 原版后端挂到隔离域：它继续负责写、stat、list、历史格式迁移。
  // 0.2.x 导出标准 cordis 插件（apply/name/Config）；0.1.x 只导出 class。两代都要能挂。
  const original = await import('@deepseek-ai/dsh-session-persistence-jsonl');
  const originalPlugin = wrapLegacyBackend(original);
  const isolated = ctx.isolate('sessionPersistence');
  const innerFiber = isolated.plugin(originalPlugin, { root, compression: 'zstd' });
  await innerFiber.await();
  const inner = isolated.get('sessionPersistence');
  if (!inner) throw new Error('dsh-lubric: 原版后端未能提供 sessionPersistence');

  // 基类从运行时实例反推：inner 是 JsonlSessionPersistence，它爷爷才是 SessionPersistence。
  // 这样不 import 任何 @deepseek-ai 包，类身份与 dsh 运行时天然一致。
  const Impl = Object.getPrototypeOf(inner);
  const Base = Object.getPrototypeOf(Impl).constructor;
  if (typeof Base !== 'function' || Base.name !== 'SessionPersistence') {
    throw new Error('dsh-lubric: 无法从运行时实例反推 SessionPersistence 基类');
  }
  const Service = createLubricService(Base, inner, config);

  // 我们的服务接管读路径
  const service = ctx.plugin({
    name: 'lubric-session-persistence',
    apply(serviceCtx) { new Service(serviceCtx); },
  });
  await service.await();
  log(ctx, 'info', 'takeover 模式：读路径已接管，写路径仍走原版');

  if (config.backgroundCompact !== false) {
    const compactor = startBackgroundCompaction(ctx, {
      root,
      frameEvents: config.frameEvents,
      onEvent: (e) => log(ctx, e.kind === 'failed' ? 'warn' : 'info', `${e.kind}: ${e.path}${e.reason ? ' (' + e.reason + ')' : ''}`),
    });
    log(ctx, 'info', '后台补偿合并已排期（不阻塞启动）');
    void compactor;
  }
}