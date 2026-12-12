import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createRequire } from 'node:module';
import { encodeMergedFrames, encodeFrame } from '../lib/format.js';
import { LubricReadHandle, buildJsFallbackView, openJsFallback } from '../lib/persistence.js';

const require = createRequire(import.meta.url);
let native = null;
try {
  native = require('../native/lubric-native/target/release/lubric_native.node');
} catch {
  native = null;
}
const hasNative = native !== null;

async function withTemp(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'lubric-handle-'));
  try { return await fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
}

/** header + n 条合法事件（seq 从 0 递增），每帧 perFrame 条。 */
function makeSessionBuffer(events = 7, perFrame = 2) {
  const header = JSON.stringify({ type: 'session', version: 4, id: 'session-test-handle', createdAt: 1, cwd: 'D:\\Develop\\AI', isSeeded: false, delegationDepth: 0 });
  const lines = [];
  for (let i = 0; i < events; i++) {
    lines.push(JSON.stringify({ type: 'assistant/message', seq: i, time: 1000 + i, data: { message: { id: 'm' + i } } }));
  }
  return Buffer.concat(encodeMergedFrames(header, lines, { perFrame }));
}

/** 把明文按任意字节切成两帧（模拟「帧边界不在行边界」）。 */
function splitPlainAcrossFrames(plain, cut) {
  return Buffer.concat([encodeFrame(plain.subarray(0, cut)), encodeFrame(plain.subarray(cut))]);
}

test('惰性句柄：事件 0 不能是 header（回归：行号错位）', { skip: !hasNative }, () => withTemp(async (dir) => {
  const p = join(dir, 's.v4.jsonl.zstd');
  writeFileSync(p, makeSessionBuffer(7, 2));
  const s = native.NativeSession.open(p);
  const total = s.buildIndex();
  const first = s.frameOf(0);
  const firstEnds = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
  const header = JSON.parse(first.data.toString('utf8', 0, firstEnds[0]));
  const h = new LubricReadHandle(p, header.id, header, null, null, s, total);
  const read = await h.read();
  assert.equal(read.eventState, 'shared-frozen');
  assert.equal(read.events.length, 7);
  assert.notEqual(read.events[0].type, 'session', '首个事件不能是 header');
  assert.equal(read.events[0].type, 'assistant/message');
  assert.equal(read.events[0].seq, 0);
  assert.equal(read.events[6].seq, 6);
  // 全量展开：逐条 seq 连续
  assert.deepEqual([...read.events].map((e) => e.seq), [0, 1, 2, 3, 4, 5, 6]);
  // 切片语义
  assert.deepEqual(read.events.slice(2, 5).map((e) => e.seq), [2, 3, 4]);
  await h.close();
}));

test('惰性句柄：跨帧边界取值正确', { skip: !hasNative }, () => withTemp(async (dir) => {
  const p = join(dir, 's.v4.jsonl.zstd');
  writeFileSync(p, makeSessionBuffer(20, 3));
  const s = native.NativeSession.open(p);
  const total = s.buildIndex();
  const first = s.frameOf(0);
  const firstEnds = new Uint32Array(first.ends.buffer.slice(first.ends.byteOffset, first.ends.byteOffset + first.ends.byteLength));
  const header = JSON.parse(first.data.toString('utf8', 0, firstEnds[0]));
  const h = new LubricReadHandle(p, header.id, header, null, null, s, total);
  const read = await h.read();
  assert.deepEqual([...read.events].map((e) => e.seq), Array.from({ length: 20 }, (_, i) => i));
  await h.close();
}));

test('纯 JS 回退路径：走真实 openJsFallback，事件 0 可见且 seq 连续', () => withTemp(async (dir) => {
  const p = join(dir, 's.jsonl.zstd');
  writeFileSync(p, makeSessionBuffer(5, 2));
  const h = openJsFallback(p, 'session-test-handle');
  const read = await h.read();
  assert.equal(read.events.length, 5);
  assert.equal(read.events[0].type, 'assistant/message');
  assert.equal(read.events[0].seq, 0, '首个事件必须是 seq 0，不能是 header/错位事件');
  assert.equal(read.events.at(-1).seq, 4, 'at(-1) 必须是最后一条');
  assert.equal(read.events.at(-2).seq, 3);
  assert.deepEqual([...read.events].map((e) => e.seq), [0, 1, 2, 3, 4]);
  await h.close();
}));

test('纯 JS 回退路径：帧边界落在行中间也能正确拼接', () => withTemp(async (dir) => {
  const p = join(dir, 's.jsonl.zstd');
  const header = JSON.stringify({ type: 'session', version: 4, id: 'session-test-cut', createdAt: 1 });
  const events = [0, 1, 2].map((i) => JSON.stringify({ type: 'assistant/message', seq: i, time: 10 + i, data: { message: { id: 'm' + i } } }));
  const plain = Buffer.from([header, ...events].join('\n') + '\n');
  // 切点落在第一条事件中间：旧实现会把两半当成两条独立行
  writeFileSync(p, splitPlainAcrossFrames(plain, header.length + 12));
  const h = openJsFallback(p, 'session-test-cut');
  const read = await h.read();
  assert.equal(read.events.length, 3);
  assert.deepEqual([...read.events].map((e) => e.seq), [0, 1, 2]);
  assert.equal(read.events[0].data.message.id, 'm0');
  await h.close();
}));

test('纯 JS 回退路径：尾部不完整行被丢弃，不返回 undefined', () => withTemp(async (dir) => {
  const p = join(dir, 's.jsonl.zstd');
  const good = makeSessionBuffer(3, 2);
  writeFileSync(p, Buffer.concat([good, encodeFrame('{"type":"assistant/message","seq":3')]));
  const h = openJsFallback(p, 'session-test-handle');
  const read = await h.read();
  assert.equal(read.events.length, 3);
  assert.deepEqual([...read.events].map((e) => e.seq), [0, 1, 2]);
  await h.close();
}));

test('buildJsFallbackView：ends 语义是「每行换行符偏移」，含 header', () => {
  const header = Buffer.from('{"id":"x"}');
  const ev = Buffer.from('{"seq":0}');
  const { header: parsed, data, ends } = buildJsFallbackView([header, ev], 'x');
  assert.equal(parsed.id, 'x');
  assert.equal(ends.length, 2);
  assert.equal(ends[0], header.length);
  assert.equal(ends[1], header.length + 1 + ev.length);
  assert.equal(data.toString('utf8', ends[0] + 1, ends[1]), '{"seq":0}');
});
