/**
 * 原生模块加载与回退。
 *
 * 找不到 .node 产物、加载失败、运行时报错 —— 一律退回纯 JS 路径，
 * 功能不减，只是慢一点。这条约束在 docs/06 里写死。
 *
 * @module dsh-lubric/native
 */
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

let cached = null;
let tried = false;

/** 尝试加载原生模块；失败返回 null 并记住结果。 */
export function loadNative() {
  if (tried) return cached;
  tried = true;
  const here = dirname(fileURLToPath(import.meta.url));
  const candidates = [
    join(here, '..', 'native', 'lubric-native', 'target', 'release', 'lubric_native.node'),
    join(here, '..', 'native', 'lubric-native', 'lubric_native.node'),
  ];
  const require = createRequire(import.meta.url);
  for (const p of candidates) {
    try { cached = require(p); return cached; } catch { /* 试下一个 */ }
  }
  return null;
}

/** 原生层是否可用。 */
export function nativeAvailable() {
  return loadNative() !== null;
}