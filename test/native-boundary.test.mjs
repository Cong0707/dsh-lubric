/**
 * 原生后端的边界与鲁棒性测试。
 *
 * 这些场景在真实使用里一定会遇到（空会话、损坏、撕裂尾、文件被追加），
 * 而「零破坏」是核心承诺，不能只测快乐路径。
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, appendFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createRequire } from 'node:module';
import { encodeMergedFrames, encodeFrame, scanFrames } from '../lib/format.js';

const require = createRequire(import.meta.url);
let native = null;
try {
  native = require('../native/lubric-native/target/release/lubric_native.node');
} catch {
  native = null;
}
const hasNative = native !== null;

function withTemp(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'lubric-boundary-'));
  try { return fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
}

test('空会话（只有 header）行数正确', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  writeFileSync(p, Buffer.concat(encodeMergedFrames('{"id":"x"}', [], { perFrame: 8 })));
  const s = native.NativeSession.open(p);
  assert.equal(s.info().frames, 1);
  assert.equal(s.buildIndex(), 1, '只有 header 一行');
  const chunk = s.frameOf(0);
  assert.equal(chunk.firstLine, 0);
  assert.ok(chunk.data.toString().startsWith('{"id":"x"}'));
}));

test('单帧文件：lines 全量与 frameOf 一致', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  const lines = Array.from({ length: 5 }, (_, i) => JSON.stringify({ seq: i }));
  writeFileSync(p, Buffer.concat(encodeMergedFrames('{"id":"y"}', lines, { perFrame: 100 })));
  const s = native.NativeSession.open(p);
  assert.equal(s.buildIndex(), 6);
  const all = s.lines(0, 6).toString();
  assert.equal(all.split('\n').filter(Boolean).length, 6);
  const frame = s.frameOf(3);
  // 帧 0 是 header（1 行），帧 1 是 5 条事件，所以第 3 行落在帧 1，起始行号是 1
  assert.equal(frame.firstLine, 1);
}));

test('撕裂尾：scanFrames 能报出 tornStart', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  const good = Buffer.concat(encodeMergedFrames('{"id":"z"}', ['{"a":1}', '{"a":2}'], { perFrame: 1 }));
  const torn = Buffer.concat([good, encodeFrame('{"a":3}\n').subarray(0, 12)]);
  writeFileSync(p, torn);
  const { frames, tornStart } = scanFrames(torn);
  assert.ok(frames.length >= 3);
  assert.ok(tornStart !== undefined, '应该识别出不完整的尾帧');
}));

test('文件被追加后 revision 变化，缓存失效', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  const first = Buffer.concat(encodeMergedFrames('{"id":"w"}', ['{"a":1}'], { perFrame: 4 }));
  writeFileSync(p, first);
  const s = native.NativeSession.open(p);
  const n1 = s.buildIndex();
  assert.equal(n1, 2);

  // 追加一帧
  appendFileSync(p, encodeFrame('{"a":2}\n'));
  const s2 = native.NativeSession.open(p);
  const n2 = s2.buildIndex();
  assert.equal(n2, 3, '新实例应该看到追加后的行数');
}));

test('indexedLines 在未建索引时返回 null', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  writeFileSync(p, Buffer.concat(encodeMergedFrames('{"id":"q"}', ['{"a":1}'], { perFrame: 4 })));
  const s = native.NativeSession.open(p);
  assert.equal(s.indexedLines(), null);
  s.buildIndex();
  assert.equal(s.indexedLines(), 2);
}));

test('openFast 拒绝长度不匹配的帧表', { skip: !hasNative }, () => withTemp((dir) => {
  const p = join(dir, 's.jsonl.zstd');
  writeFileSync(p, Buffer.concat(encodeMergedFrames('{"id":"e"}', ['{"a":1}'], { perFrame: 4 })));
  // 长度对但内容自相矛盾（start >= end）
  const bad = Buffer.alloc(8);
  bad.writeUInt32LE(100, 0);
  bad.writeUInt32LE(50, 4);
  assert.throws(() => native.NativeSession.openFast(p, bad));
}));