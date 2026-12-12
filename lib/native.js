/**
 * 原生模块加载与回退。
 *
 * 找不到 .node 产物、加载失败、运行时报错 —— 一律退回纯 JS 路径，
 * 功能不减，只是慢一点。这条约束在 docs 里写死。
 *
 * 加载的是缓存副本而不是源目录里的产物：插件以软链接安装时，进程持有的那份
 * 会锁住源目录文件，Windows 下再也复制不进去。按内容哈希复制一份到缓存目录，
 * 运行锁的是副本，源目录随时可以重建。
 *
 * @module dsh-lubric/native
 */
import { createRequire } from 'node:module';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { homedir } from 'node:os';

let cached = null;
let tried = false;

/** 原生副本的缓存目录（与帧索引缓存同级，删掉无影响）。 */
function nativeCacheDir() {
  const home = process.env.DSH_HOME ?? join(homedir(), '.dsh');
  return join(home, 'cache', 'lubric', 'native');
}

/**
 * 把源产物复制成按内容寻址的缓存副本，返回副本路径。
 * @param {string} source 源 .node 路径
 * @returns {string} 缓存副本路径
 */
function cachedArtifact(source) {
  const bytes = readFileSync(source);
  const hash = createHash('sha1').update(bytes).digest('hex').slice(0, 16);
  const target = join(nativeCacheDir(), 'lubric_native-' + hash + '.node');
  if (!existsSync(target)) {
    mkdirSync(nativeCacheDir(), { recursive: true });
    writeFileSync(target, bytes);
  }
  return target;
}

/** 尝试加载原生模块；失败返回 null 并记住结果。 */
export function loadNative() {
  if (tried) return cached;
  tried = true;
  const here = dirname(fileURLToPath(import.meta.url));
  const sources = [
    join(here, '..', 'native', 'lubric-native', 'target', 'release', 'lubric_native.node'),
    join(here, '..', 'native', 'lubric-native', 'lubric_native.node'),
  ];
  const require = createRequire(import.meta.url);
  for (const source of sources) {
    let artifact;
    try {
      artifact = cachedArtifact(source);
    } catch {
      continue; // 源产物不可读：换下一个候选
    }
    try {
      cached = require(artifact);
      return cached;
    } catch {
      /* 副本加载失败也继续试下一个 */
    }
  }
  return null;
}

/** 原生层是否可用。 */
export function nativeAvailable() {
  return loadNative() !== null;
}