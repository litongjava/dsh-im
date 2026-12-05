#!/usr/bin/env node
/**
 * Standalone runner for `dsh-im` targeting `deepseek-code` (`dcd-server` / Desktop Bridge).
 *
 * Example:
 *   node bin/dsh-im-standalone.mjs \
 *     --url http://127.0.0.1:30085 \
 *     --token "$DCD_AUTH_TOKEN" \
 *     --workspace /path/to/project
 */

import { HarnessClient } from '../src/channels/shared/harness-client.mjs';
import { createDeepSeekCodeConnection } from '../src/backends/create-harness-connection.mjs';

function parseArgs(argv) {
  const args = {
    url: process.env.DCD_BASE_URL || 'http://127.0.0.1:30085',
    token: process.env.DCD_AUTH_TOKEN || process.env.DCD_API_KEY || '',
    workspace: process.cwd(),
    model: process.env.DCD_DEFAULT_MODEL || '',
    checkOnly: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--url' && argv[i + 1]) args.url = argv[++i];
    else if (a === '--token' && argv[i + 1]) args.token = argv[++i];
    else if (a === '--workspace' && argv[i + 1]) args.workspace = argv[++i];
    else if (a === '--model' && argv[i + 1]) args.model = argv[++i];
    else if (a === '--check') args.checkOnly = true;
    else if (a === '-h' || a === '--help') {
      console.log(`dsh-im standalone runner for deepseek-code (dcd-server)

Usage:
  node bin/dsh-im-standalone.mjs [--url http://127.0.0.1:30085] [--token <token>] [--workspace <dir>] [--model <id>] [--check]

Env vars:
  DSH_IM_BACKEND=deepseek-code
  DCD_BASE_URL=http://127.0.0.1:30085
  DCD_AUTH_TOKEN=<token>`);
      process.exit(0);
    }
  }
  return args;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const conn = createDeepSeekCodeConnection({
    backend: 'deepseek-code',
    dcdBaseUrl: opts.url,
    dcdAuthToken: opts.token,
    defaultModel: opts.model,
  });

  const harness = new HarnessClient({
    ...conn,
    workspace: opts.workspace,
    rpcIdPrefix: 'dsh-im-dcd',
    logPrefix: 'dsh-im-dcd',
  });

  await harness.ensureRunning();
  const [workspaces, models] = await Promise.all([
    harness.listWorkspaces(),
    harness.listModels(),
  ]);

  console.log(`Connected to deepseek-code at ${opts.url}`);
  console.log(`  Workspaces: ${workspaces.length}`);
  console.log(`  Model groups: ${models.groups?.length ?? 0}`);

  if (opts.checkOnly) {
    process.exit(0);
  }

  console.log('DeepSeek Code backend adapter is ready. Set DSH_IM_BACKEND=deepseek-code and DCD_BASE_URL to run all 14 dsh-im channels against deepseek-code.');
}

main().catch((err) => {
  console.error(`Failed to connect to deepseek-code: ${err.message}`);
  process.exit(1);
});
