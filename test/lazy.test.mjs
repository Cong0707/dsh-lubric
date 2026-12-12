import test from 'node:test';
import assert from 'node:assert/strict';
import { scanFrames, decodeFrame, splitLines } from '../lib/format.js';
import { makeSession } from './helpers.mjs';

/** 从合成会话构造一个惰性数组句柄的等价物（与 persistence.js 同逻辑）。 */
function makeLazyHandle(buf) {
  const { frames } = scanFrames(buf);
  const data = Buffer.concat(frames.map((f) => decodeFrame(buf, f)));
  const ends = new Uint32Array(splitLines(data).map((l, i, all) => l.length + (i === 0 ? 0 : 0)));
  // 重新按字节偏移构造 ends：更直接
  const offsets = [];
  for (let i = 0; i < data.length; i++) if (data[i] === 10) offsets.push(i);
  const endsArr = Uint32Array.from(offsets);
  const cache = new Map();
  const count = endsArr.length - 1;

  function event(i) {
    const hit = cache.get(i);
    if (hit !== undefined) return hit;
    const start = endsArr[i] + 1;
    const end = endsArr[i + 1];
    let v;
    try { v = JSON.parse(data.toString('utf8', start, end)); } catch { v = undefined; }
    cache.set(i, v);
    return v;
  }

  return {
    count,
    at(i) { return i < count ? event(i) : undefined; },
    slice(a = 0, b = count) {
      const out = [];
      for (let k = a; k < Math.min(b, count); k++) out.push(event(k));
      return out;
    },
  };
}

test('惰性数组：length 与逐条访问正确', () => {
  const buf = makeSession({ events: 100, perFrame: 9 });
  const h = makeLazyHandle(buf);
  assert.equal(h.count, 100);
  assert.equal(h.at(0).seq, 0);
  assert.equal(h.at(99).seq, 99);
  assert.equal(h.at(100), undefined);
});

test('惰性数组：slice 与全量遍历结果一致', () => {
  const buf = makeSession({ events: 64, perFrame: 5 });
  const h = makeLazyHandle(buf);
  const all = h.slice(0, h.count);
  assert.equal(all.length, 64);
  assert.deepEqual(all.map((e) => e.seq), Array.from({ length: 64 }, (_, i) => i));
  const tail = h.slice(60, h.count);
  assert.deepEqual(tail.map((e) => e.seq), [60, 61, 62, 63]);
});

test('惰性数组：从尾部倒着数窗口只访问窗口内元素', () => {
  const buf = makeSession({ events: 500, perFrame: 10 });
  const h = makeLazyHandle(buf);
  let visited = 0;
  let count = 0;
  let cut = 0;
  for (let i = h.count - 1; i >= 0; i--) {
    visited++;
    const ev = h.at(i);
    if (ev.type === 'assistant/message') count++;
    if (count >= 20) { cut = i; break; }
  }
  assert.equal(visited, 20, '只应访问 20 次');
  assert.equal(h.slice(cut, h.count).length, 20);
});

test('惰性数组：重复访问命中缓存', () => {
  const buf = makeSession({ events: 10, perFrame: 3 });
  const h = makeLazyHandle(buf);
  const a = h.at(5);
  const b = h.at(5);
  assert.equal(a, b, '同一引用说明缓存生效');
});