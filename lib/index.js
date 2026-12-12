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
  bootLog('apply 进入，mode=' + String(config && config.mode));
  if (config.mode !== 'takeover') {
    log(ctx, 'info', 'observe 模式：不接管 sessionPersistence，不改任何文件');
    bootLog('observe 模式，退出');
    return;
  }
  // patch 已经禁用了原版后端：这里一旦失败，就没有任何服务提供 sessionPersistence，
  // 依赖它的服务会全部不可用。因此失败必须喊出来，不能静默。
  try {
    await takeOver(ctx, config);
    bootLog('接管成功');
  } catch (error) {
    bootLog('接管失败：' + (error && error.stack || error));
    console.error('[dsh-lubric] 接管失败，会话持久化服务未提供：' + (error && error.stack || error));
    throw error;
  }
}

/** 启动诊断：写到 ~/.dsh/lubric-boot.log，终端看不到时也能事后查。 */
function bootLog(message) {
  try {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
    appendFileSync(join(home, 'lubric-boot.log'), new Date().toISOString() + ' ' + message + '\n');
  } catch { /* 诊断写失败不影响插件 */ }
}
/** 接管：本插件自己就是 sessionPersistence 的完整实现。 */
async function takeOver(ctx, config) {
  const root = config.root || defaultSessionsRoot();
  const Base = await loadBase(ctx);
  const Service = createLubricService(Base, { ...config, root });
  const service = ctx.plugin({
    name: 'lubric-session-persistence',
    apply(serviceCtx) { new Service(serviceCtx); },
  });
  await service.await();
  log(ctx, 'info', 'takeover 模式：会话持久化由本插件提供（读、写、stat、list）');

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

/**
 * 载入运行时的 SessionPersistence 基类。
 *
 * 用 loader 解析而不是裸 import：loader 按 profile 的 baseUrl 与内置模块表解析，
 * 拿到的就是正在运行的那一份。裸 import 从插件文件位置向上找 node_modules，
 * 插件以符号链接安装时会解析到开发目录里的另一份副本，类身份对不上。
 */
async function loadBase(ctx) {
  // 必须走 loader：裸 import 从插件文件位置解析，而插件是符号链接，
  // 真实路径在开发目录，那里另有一份 @deepseek-ai 包。拿到那份的基类，
  // 注册出来的服务与运行时不是同一个类，上下文不会认它。
  if (!ctx.loader || typeof ctx.loader.import !== 'function') {
    throw new Error('dsh-lubric: 运行时没有 loader，无法解析 SessionPersistence 基类');
  }
  const module = await ctx.loader.import('@deepseek-ai/dsh-session-persistence');
  const Base = module.SessionPersistence ?? module.default?.SessionPersistence;
  if (typeof Base !== 'function') throw new Error('dsh-lubric: 无法载入 SessionPersistence 基类');
  return Base;
}