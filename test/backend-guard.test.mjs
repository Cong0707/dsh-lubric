/**
 * 后端白名单：宿主换成别的持久化后端时，本插件必须沉默。
 *
 * 接口方法名在 JSONL 与 SQLite 后端之间完全相同（create/open/stat/list/flush），
 * 唯一能区分的是实现类。认错后端的后果不是慢，是直接写坏数据。
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { backendNameOf, shouldTakeOver } from '../lib/index.js';

class JsonlSessionPersistence {}
class SqliteSessionPersistence {}

test('识别后端类名', () => {
  assert.equal(backendNameOf(new JsonlSessionPersistence()), 'JsonlSessionPersistence');
  assert.equal(backendNameOf(new SqliteSessionPersistence()), 'SqliteSessionPersistence');
  assert.equal(backendNameOf({}), 'Object');
  assert.equal(backendNameOf(null), '');
  assert.equal(backendNameOf(undefined), '');
});

test('默认只接管 JSONL 后端', () => {
  assert.equal(shouldTakeOver(new JsonlSessionPersistence(), undefined), true);
  assert.equal(shouldTakeOver(new JsonlSessionPersistence(), []), true);
  assert.equal(shouldTakeOver(new SqliteSessionPersistence(), undefined), false);
});

test('白名单可以显式放开其他后端', () => {
  assert.equal(shouldTakeOver(new SqliteSessionPersistence(), ['SqliteSessionPersistence']), true);
  assert.equal(shouldTakeOver(new JsonlSessionPersistence(), ['SqliteSessionPersistence']), false);
});