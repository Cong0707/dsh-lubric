/**
 * 惰性事件视图必须像数组一样可用。
 *
 * 读路径把窗口做成惰性代理（只解析真正被访问的事件），调用方却会把它当
 * 普通数组用：filter / findLast / some / map / forEach / indexOf / join。
 * 这些方法以前一律返回 undefined，调用点直接「不是函数」。
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { encodeFrame } from '../lib/format.js';
import { openJsFallback } from '../lib/persistence.js';

function build(t) {
  const dir = mkdtempSync(join(tmpdir(), 'lubric-lazy-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'session.v4.jsonl.zstd');
  const header = { type: 'session', version: 4, id: 's1', createdAt: 1, cwd: 'D:\\t', isSeeded: false, delegationDepth: 0 };
  const events = [0, 1, 2, 3, 4].map((seq) => ({ type: 'test/probe', seq, time: seq, data: { n: seq } }));
  const frames = [encodeFrame(JSON.stringify(header) + '\n')];
  frames.push(encodeFrame(events.map((e) => JSON.stringify(e) + '\n').join('')));
  writeFileSync(path, Buffer.concat(frames));
  return path;
}

test('惰性视图支持 filter/map/findLast/some/forEach/indexOf/join', async (t) => {
  const handle = openJsFallback(build(t), 's1');
  const view = (await handle.read(0)).events;
  assert.equal(view.length, 5);
  assert.deepEqual(view.filter((e) => e.seq % 2 === 1).map((e) => e.seq), [1, 3]);
  assert.equal(view.findLast((e) => e.seq < 4).seq, 3);
  assert.equal(view.some((e) => e.seq === 4), true);
  assert.equal(view.indexOf(view[2]), 2);
  assert.equal(view.join('|').split('|').length, 5);
  const seen = [];
  view.forEach((e) => { seen.push(e.seq); });
  assert.deepEqual(seen, [0, 1, 2, 3, 4]);
  assert.equal(view.reduce((sum, e) => sum + e.seq, 0), 10);
  await handle.close();
});

test('惰性视图的窗口切片保留数组语义', async (t) => {
  const handle = openJsFallback(build(t), 's1');
  const view = (await handle.read(1, 3)).events;
  assert.equal(view.length, 3);
  assert.deepEqual([...view].map((e) => e.seq), [1, 2, 3]);
  assert.deepEqual(view.slice(1).map((e) => e.seq), [2, 3]);
  assert.equal(view.at(-1).seq, 3);
  assert.equal(Object.keys(view).length, 3);
  assert.equal(Array.isArray(view), true);
  await handle.close();
});