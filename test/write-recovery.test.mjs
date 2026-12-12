/**
 * 服务实现：创建、读写句柄、撕裂尾恢复、继承切点。
 *
 * 这一层是完整实现（不是包装原版）：所有断言都落在真实文件上。
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync, statSync, truncateSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { encodeFrame } from '../lib/format.js';
import { createLubricService } from '../lib/persistence.js';

const HEADER = {
  type: 'session', version: 4, id: 'session-test-1', createdAt: 1,
  cwd: 'D:\\test', isSeeded: false, delegationDepth: 0,
};

function event(seq, extra = {}) {
  return { type: 'test/probe', seq, time: seq, data: { n: seq, ...extra } };
}

function headerOnly(id, seeded = false) {
  const header = { ...HEADER, id, isSeeded: seeded };
  const line = { type: 'session', version: 4, id, createdAt: 1, cwd: 'D:\\test', isSeeded: seeded, delegationDepth: 0 };
  return encodeFrame(JSON.stringify(line) + '\n');
}

function build(events, id = 'session-test-1', seeded = false) {
  const frames = [headerOnly(id, seeded)];
  if (events.length > 0) frames.push(encodeFrame(events.map((e) => JSON.stringify(e) + '\n').join('')));
  return Buffer.concat(frames);
}

/** 最小上下文：本服务只用到 effect / on / logger。 */
function fakeCtx() {
  const listeners = new Map();
  return {
    listeners,
    reflect: { provide() {} },
    effect(fn) { return fn(); },
    on(name, handler) { listeners.set(name, handler); return () => listeners.delete(name); },
    logger: { warn() {} },
  };
}

/** 一个以临时目录为根的完整服务实例。 */
function service(root) {
  const Service = createLubricService({ root, autoCompact: false });
  return new Service(fakeCtx());
}

function scratch(t) {
  const dir = mkdtempSync(join(tmpdir(), 'lubric-svc-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

/** 把会话文件放进服务能解析的位置。 */
function place(root, id, bytes) {
  const dir = join(root, '--D-test--', id);
  const path = join(dir, 'session.v4.jsonl.zstd');
  mkdirSync(dir, { recursive: true });
  writeFileSync(path, bytes);
  return path;
}

test('create 写出头部帧，open 能读回', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  const handle = await svc.create({ ...HEADER, id: 'session-new' });
  assert.equal(handle.access, 'write');
  await handle.append([event(0), event(1)]);
  await handle.close();

  const read = await svc.open('session-new', 'read');
  const result = await read.read(0);
  assert.equal(result.eventState, 'shared-frozen');
  assert.deepEqual(result.events.map((e) => e.seq), [0, 1]);
  await read.close();

  const snapshot = await svc.stat('session-new');
  assert.equal(snapshot.header.id, 'session-new');
  assert.equal(snapshot.formatStatus, 'current');
  assert.ok(snapshot.sizeBytes > 0);
});

test('append 接续在末尾，seq 不连续时拒绝', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-test-1', build([event(0), event(1)]));
  const handle = await svc.open('session-test-1', 'write');
  await handle.append([event(2)]);
  await assert.rejects(() => handle.append([event(0)]), (error) => {
    assert.equal(error.name, 'SessionPersistenceCorruptionError');
    assert.match(error.message, /expected 3, got 0/);
    return true;
  });
  await handle.close();

  const read = await svc.open('session-test-1', 'read');
  assert.deepEqual((await read.read(0)).events.map((e) => e.seq), [0, 1, 2]);
  await read.close();
});

test('撕裂尾：先截断、补写恢复事件、再接新批次', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  const head = [event(0), event(1), event(2)];
  const tail = [];
  for (let i = 0; i < 2000; i++) tail.push(event(3 + i, { pad: noise(400) }));
  const headFrame = encodeFrame(head.map((e) => JSON.stringify(e) + '\n').join(''));
  const tailFrame = encodeFrame(tail.map((e) => JSON.stringify(e) + '\n').join(''));
  const path = place(root, 'session-test-1', Buffer.concat([headerOnly('session-test-1'), headFrame, tailFrame]));
  const tornStart = statSync(path).size - tailFrame.length;
  truncateSync(path, tornStart + Math.floor(tailFrame.length * 0.7));

  const handle = await svc.open('session-test-1', 'write');
  const read = await handle.read(0);
  const recovered = read.events.length - 3;
  assert.ok(recovered > 0, 'should recover complete records from the torn frame');
  for (let i = 0; i < read.events.length; i++) assert.equal(read.events[i].seq, i);

  await handle.append([event(read.events.length)]);
  await handle.close();

  const again = await svc.open('session-test-1', 'read');
  const events = (await again.read(0)).events;
  for (let i = 0; i < events.length; i++) assert.equal(events[i].seq, i);
  assert.equal(events.length, read.events.length + 1);
  await again.close();
});

test('seeded 会话：继承切点取最后一个 inherited 标记', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  const events = [
    event(0),
    { type: 'session/end-seed', seq: 1, time: 1, data: {} },
    event(2),
    { type: 'session/end-seed', seq: 3, time: 3, data: { inherited: true } },
    event(4),
  ];
  place(root, 'session-test-1', build(events, 'session-test-1', true));
  const handle = await svc.open('session-test-1', 'write');
  assert.equal(handle.inheritedEventCount, 3);
  await handle.close();
});

test('list 列出已落盘会话', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-a', build([event(0)], 'session-a'));
  place(root, 'session-b', build([event(3)], 'session-b'));
  const all = await svc.list();
  assert.deepEqual(all.map((s) => s.header.id).sort(), ['session-a', 'session-b']);
});

test('实时路由：enqueueLive 的事件会被落盘', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-test-1', build([event(0)]));
  const handle = await svc.open('session-test-1', 'write');
  handle.enqueueLive(event(1), (error) => { throw error; });
  handle.enqueueLive(event(2), (error) => { throw error; });
  await handle.drainLive();
  await handle.close();

  const read = await svc.open('session-test-1', 'read');
  assert.deepEqual((await read.read(0)).events.map((e) => e.seq), [0, 1, 2]);
  await read.close();
});

test('实时路由：close 前会把缓冲写完', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-test-1', build([event(0)]));
  const handle = await svc.open('session-test-1', 'write');
  handle.enqueueLive(event(1), (error) => { throw error; });
  await handle.close();

  const read = await svc.open('session-test-1', 'read');
  assert.deepEqual((await read.read(0)).events.map((e) => e.seq), [0, 1]);
  await read.close();
});

/** 不可压缩填充，保证压缩帧留得住多个块。 */
function noise(length) {
  let text = '';
  while (text.length < length) text += Math.random().toString(36).slice(2);
  return text.slice(0, length);
}
test('实时投递：缓冲里混入已落盘事件不会卡死', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-test-1', build([event(0), event(1)]));
  const handle = await svc.open('session-test-1', 'write');
  // 游标是 2：这两条低于游标的事件必须被丢弃，否则整批永远过不了校验。
  handle.enqueueLive(event(0), () => {});
  handle.enqueueLive(event(1), () => {});
  handle.enqueueLive(event(2), () => {});
  await handle.drainLive();
  await handle.close();

  const read = await svc.open('session-test-1', 'read');
  const result = await read.read(0);
  assert.deepEqual(result.events.map((e) => e.seq), [0, 1, 2]);
  await read.close();
});

test('实时投递：跳号时用会话日志补缺口', async (t) => {
  const root = scratch(t);
  const svc = service(root);
  place(root, 'session-test-1', build([event(0)]));
  const handle = await svc.open('session-test-1', 'write');
  // 宿主只投递已发布事件：直接送到 seq 3，前两条要靠 snapshotEvents 补齐。
  const published = [event(1), event(2), event(3)];
  const session = { snapshotEvents: (from) => published.slice(from - 1) };
  handle.enqueueLive(event(3), () => {}, session);
  await handle.drainLive();
  await handle.close();

  const read = await svc.open('session-test-1', 'read');
  const result = await read.read(0);
  assert.deepEqual(result.events.map((e) => e.seq), [0, 1, 2, 3]);
  await read.close();
});