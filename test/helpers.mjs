/** 测试用的合成会话生成器（不依赖任何真实会话文件）。 */
import { encodeMergedFrames, encodeFrame } from '../lib/format.js';

/**
 * 造一个最小可用的 v4 会话：header + n 条事件。
 * 事件用最小合法结构，够测格式层与惰性数组即可。
 * @param {{id?: string, events?: number, perFrame?: number, cwd?: string}} options
 * @returns {Buffer}
 */
export function makeSession(options = {}) {
  const { id = 'session-test-0001', events = 300, perFrame = 8, cwd = 'D:\\Develop\\AI' } = options;
  const header = JSON.stringify({ id, cwd, formatVersion: 4, createdAt: 0, isSeeded: false });
  const lines = [];
  for (let i = 0; i < events; i++) {
    lines.push(JSON.stringify({ seq: i, type: 'assistant/message', text: 'event-' + i }));
  }
  return Buffer.concat(encodeMergedFrames(header, lines, { perFrame }));
}

/** 把合成会话拆成「一批一帧」的碎帧形态，模拟真实旧文件。 */
export function makeFragileSession(options = {}) {
  const { id = 'session-test-0002', events = 300, cwd = 'D:\\Develop\\AI' } = options;
  const header = JSON.stringify({ id, cwd, formatVersion: 4, createdAt: 0, isSeeded: false });
  const frames = [encodeFrame(header + '\n')];
  for (let i = 0; i < events; i++) {
    frames.push(encodeFrame(JSON.stringify({ seq: i, type: 'assistant/message', text: 'event-' + i }) + '\n'));
  }
  return Buffer.concat(frames);
}