import test from 'node:test';
import assert from 'node:assert/strict';
import { scanFrames, decodeFrame, splitLines, encodeMergedFrames, packFrameIndex, unpackFrameIndex } from '../lib/format.js';
import { makeSession, makeFragileSession } from './helpers.mjs';

test('scanFrames 能扫出合并帧与碎帧的全部帧', () => {
  const merged = makeSession({ events: 100, perFrame: 10 });
  const a = scanFrames(merged);
  assert.equal(a.tornStart, undefined);
  assert.equal(a.frames.length, 11); // 1 header + 10

  const fragile = makeFragileSession({ events: 50 });
  const b = scanFrames(fragile);
  assert.equal(b.frames.length, 51);
});

test('逐帧解压后按行拼接与源明文一致', () => {
  const buf = makeSession({ events: 40, perFrame: 7 });
  const { frames } = scanFrames(buf);
  const parts = frames.map((f) => decodeFrame(buf, f));
  const lines = splitLines(Buffer.concat(parts)).filter((l) => l.length > 0);
  assert.equal(lines.length, 41);
  assert.equal(JSON.parse(lines[0].toString()).id, 'session-test-0001');
  assert.equal(JSON.parse(lines[40].toString()).seq, 39);
});

test('索引打包/解包往返', () => {
  const buf = makeSession({ events: 30, perFrame: 5 });
  const { frames } = scanFrames(buf);
  const idx = packFrameIndex(frames, { sourceSize: buf.length, sourceMtimeMs: 123 });
  const back = unpackFrameIndex(idx);
  assert.ok(back);
  assert.equal(back.frames.length, frames.length);
  assert.equal(back.sourceSize, buf.length);
  assert.deepEqual(back.frames[0], frames[0]);
});

test('坏索引返回 undefined 而不是抛错', () => {
  assert.equal(unpackFrameIndex(Buffer.alloc(8)), undefined);
  assert.equal(unpackFrameIndex(Buffer.from('nonsense-nonsense')), undefined);
});

test('encodeMergedFrames 首帧是恰好一行 header', () => {
  const buf = Buffer.concat(encodeMergedFrames('{"id":"x"}', ['{"a":1}', '{"a":2}'], { perFrame: 2 }));
  const { frames } = scanFrames(buf);
  const first = decodeFrame(buf, frames[0]);
  assert.equal(first.toString(), '{"id":"x"}\n');
  assert.equal(first.toString().split('\n').filter(Boolean).length, 1);
});