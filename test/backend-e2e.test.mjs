import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createBackend } from '../lib/backend.js';

const fakeCtx = () => ({
  reflect: { provide() {} },
  effect: (fn) => { const dispose = fn(); return dispose; },
  on: () => () => {},
  logger: { warn() {}, info() {} },
});

test('JSONL 后端：新建会话、写入、关闭、重开读回', async () => {
  const root = mkdtempSync(join(tmpdir(), 'lubric-e2e-'));
  try {
    const Service = createBackend({ root });
    const service = new Service(fakeCtx());
    assert.equal(service.backend, 'jsonl');
    const header = { id: 'e2e-1', version: 1, createdAt: Date.now(), cwd: 'C:/tmp/x' };
    const writer = await service.create(header);
    assert.equal(writer.inheritedEventCount, 0);
    const events = [
      { seq: 0, type: 'permission/preset', time: 1, data: { preset: 'x' } },
      { seq: 1, type: 'user/message', time: 2, data: { text: 'hello' } },
    ];
    await writer.append(events);
    await writer.flush();
    await writer.close();
    // 重开读回：新实例、同一根目录。
    const readerService = new Service(fakeCtx());
    const list = await readerService.list();
    assert.equal(list.length, 1);
    const handle = await readerService.open('e2e-1', 'read');
    const read = await handle.read(0);
    assert.equal(read.events.length, 2);
    assert.deepEqual(read.events.map((event) => event.seq), [0, 1]);
    assert.equal(read.events[1].data.text, 'hello');
    await handle.close();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('只读句柄拒绝写入', async () => {
  const root = mkdtempSync(join(tmpdir(), 'lubric-e2e-'));
  try {
    const Service = createBackend({ root });
    const service = new Service(fakeCtx());
    const writer = await service.create({ id: 'e2e-2', version: 1, createdAt: Date.now() });
    await writer.append([{ seq: 0, type: 'user/message', time: 1, data: { text: 'a' } }]);
    await writer.close();
    const reader = await service.open('e2e-2', 'read');
    await assert.rejects(() => reader.append([{ seq: 1, type: 'x', time: 2, data: {} }]),
      (error) => error.name === 'SessionReadOnlyError');
    await reader.close();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});