import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, readFileSync, readdirSync, existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { scanFrames, decodeFrame, splitLines } from '../lib/format.js';
import { assess, compactSessionFile, verifyRewrite } from '../lib/compact.js';
import { makeFragileSession, makeSession } from './helpers.mjs';

async function withTemp(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'lubric-test-'));
  try { return await fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
}

test('assess 能识别碎帧会话', async () => withTemp(async (dir) => {
  const p = join(dir, 'session.v4.jsonl.zstd');
  writeFileSync(p, makeFragileSession({ events: 200 }));
  const v = await assess(p, { fragileEventsPerFrame: 32, minFrames: 16 });
  assert.equal(v.worth, true);
  assert.ok(v.frames >= 200);
}));

test('assess 对已合并会话判为不值得', async () => withTemp(async (dir) => {
  const p = join(dir, 'session.v4.jsonl.zstd');
  writeFileSync(p, makeSession({ events: 200, perFrame: 100 }));
  const v = await assess(p, { fragileEventsPerFrame: 32, minFrames: 16 });
  assert.equal(v.worth, false);
}));

test('原地合并：帧数下降、逐行内容不变、目录零残留', async () => withTemp(async (dir) => {
  const p = join(dir, 'session.v4.jsonl.zstd');
  const src = makeFragileSession({ events: 300 });
  writeFileSync(p, src);

  const before = scanFrames(readFileSync(p)).frames.length;
  const beforeLines = collectLines(readFileSync(p));

  const r = await compactSessionFile(p, { perFrame: 64 });
  assert.equal(r.compacted, true);

  const after = scanFrames(readFileSync(p)).frames.length;
  const afterLines = collectLines(readFileSync(p));
  assert.ok(after < before);
  assert.deepEqual(afterLines, beforeLines);
  assert.deepEqual(readdirSync(dir), ['session.v4.jsonl.zstd']);
}));

test('verifyRewrite 能发现内容不一致', async () => withTemp((dir) => {
  const p = join(dir, 'x.jsonl.zstd');
  writeFileSync(p, makeSession({ events: 5, perFrame: 5 }));
  const lines = collectLines(readFileSync(p)).map((l) => Buffer.from(l));
  assert.equal(verifyRewrite(p, lines).ok, true);
  lines[1] = Buffer.from('{"tampered":true}');
  const bad = verifyRewrite(p, lines);
  assert.equal(bad.ok, false);
}));

function collectLines(buf) {
  const { frames } = scanFrames(buf);
  const parts = frames.map((f) => decodeFrame(buf, f));
  return splitLines(Buffer.concat(parts)).filter((l) => l.length > 0).map((l) => l.toString('utf8'));
}
