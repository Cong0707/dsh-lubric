/**
 * 写句柄的实时投递去重：同一批事件里出现重复 seq 时，append 会以
 * `append seq mismatch` 整批失败（2026-12-15 现场：[648482,648483,648484,648482]）。
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createBackend } from '../lib/backend.js';

const fakeCtx = () => ({
  reflect: { provide() {} },
  effect: (fn) => fn(),
  on: () => () => {},
  logger: { warn() {}, info() {} },
});

function event(seq) {
  return { seq, type: 'test/probe', time: seq, data: { n: seq } };
}

function makeSession(events) {
  return { snapshotEvents: (from = 0) => events.filter((e) => e.seq >= from) };
}

test('重复投递已缓冲的事件被丢弃，不污染同一批 append', async () => {
  const root = mkdtempSync(join(tmpdir(), 'lubric-enq-'));
  try {
    const Service = createBackend({ root });
    const service = new Service(fakeCtx());
    const writer = await service.create({ id: 'enq-1', version: 1, createdAt: Date.now() });
    const events = [event(0), event(1), event(2)];
    const session = makeSession(events);
    writer.enqueueLive(events[0], () => {}, session);
    writer.enqueueLive(events[1], () => {}, session);
    writer.enqueueLive(events[2], () => {}, session);
    // 重复投递第一条：修复前会变成 [0,1,2,0]，append 报 seq mismatch。
    writer.enqueueLive(events[0], () => {}, session);
    await writer.drainLive();
    const reader = await service.open('enq-1', 'read');
    const read = await reader.read(0);
    assert.deepEqual(read.events.map((e) => e.seq), [0, 1, 2]);
    await reader.close();
    await writer.close();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('缺口填充补进缓冲的事件，随后被宿主再次投递时被丢弃', async () => {
  const root = mkdtempSync(join(tmpdir(), 'lubric-enq-'));
  try {
    const Service = createBackend({ root });
    const service = new Service(fakeCtx());
    const writer = await service.create({ id: 'enq-2', version: 1, createdAt: Date.now() });
    const events = [event(0), event(1), event(2)];
    const session = makeSession(events);
    // 先到的是第 3 条：缺口 0..1 从快照补，缓冲变成 [0,1,2]。
    writer.enqueueLive(events[2], () => {}, session);
    assert.deepEqual(writer._buffered.map((e) => e.seq), [0, 1, 2]);
    // 宿主随后把已补进缓冲的 0、1 当已发布事件再投递一遍。
    writer.enqueueLive(events[0], () => {}, session);
    writer.enqueueLive(events[1], () => {}, session);
    assert.deepEqual(writer._buffered.map((e) => e.seq), [0, 1, 2]);
    await writer.drainLive();
    assert.equal(writer._written, 3);
    await writer.close();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});