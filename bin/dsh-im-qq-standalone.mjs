#!/usr/bin/env node
/**
 * Standalone QQ channel runner: scan a QR code with mobile QQ, then relay QQ
 * messages to deepseek-code (dcd-server).
 *
 *   node bin/dsh-im-qq-standalone.mjs --token <dcd token> [--workspace dir] [--reset]
 */
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { startQrConnect } from '@tencent-connect/qqbot-connector';
import { createDeepSeekCodeConnection } from '../src/backends/create-harness-connection.mjs';
import { QqHarnessClient } from '../src/channels/qq/harness-client.mjs';
import { QqRuntime } from '../src/channels/qq/qq-runtime.mjs';
import { QqStateStore } from '../src/channels/qq/state-store.mjs';

const argv = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = argv.indexOf(name);
  return i >= 0 && argv[i + 1] ? argv[i + 1] : fallback;
};
const url = opt('--url', process.env.DCD_BASE_URL || 'http://127.0.0.1:30085');
const token = opt('--token', process.env.DCD_AUTH_TOKEN || '');
const workspace = opt('--workspace', process.cwd());
const dir = join(homedir(), '.dsh-im-standalone');
const credPath = join(dir, 'qq-credentials.json');
await mkdir(dir, { recursive: true, mode: 0o700 });

async function scan() {
  return new Promise((resolve, reject) => {
    startQrConnect({
      onSuccess: ([c]) => resolve(c),
      onFailure: reject,
      onQrDisplayed: (u) => console.log(`\n请用手机 QQ 扫描二维码（链接）：\n${u}\n`),
      onQrExpired: () => console.log('二维码已过期，正在刷新…'),
    }, { displayQrCodeToConsole: true, source: 'deepseek-harness' });
  });
}

let cred = null;
if (!argv.includes('--reset')) {
  try { cred = JSON.parse(await readFile(credPath, 'utf8')); } catch { /* none */ }
}
if (!cred?.appId) {
  cred = await scan();
  await writeFile(credPath, JSON.stringify(cred), { mode: 0o600 });
  console.log('绑定成功，AppID:', cred.appId);
}

const conn = createDeepSeekCodeConnection({ backend: 'deepseek-code', dcdBaseUrl: url, dcdAuthToken: token });
const harness = new QqHarnessClient({ ...conn, workspace });
const state = new QqStateStore(join(dir, 'qq-state.json'));
const runtime = new QqRuntime({
  config: { botId: 'qq_standalone', appId: cred.appId, ownerUserOpenid: '*' },
  appSecret: cred.appSecret,
  harness,
  state,
});
const status = await runtime.start();
console.log('QQ runtime ready:', status.ready, '— 现在在手机 QQ 里给机器人发消息。Ctrl+C 退出。');
process.on('SIGINT', async () => { await runtime.stop(); process.exit(0); });
