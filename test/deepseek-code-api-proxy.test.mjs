import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { HarnessClient } from '../src/channels/shared/harness-client.mjs';
import { createDeepSeekCodeApiProxy } from '../src/backends/deepseek-code-api-proxy.mjs';

function startMockDcdServer() {
  const conversations = new Map();
  let nextId = 1;
  const recordedPermissions = [];
  const recordedCompacts = [];
  const recordedStops = [];

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1');
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const bodyText = Buffer.concat(chunks).toString('utf8');
    const body = bodyText ? JSON.parse(bodyText) : {};

    if (req.method === 'GET' && url.pathname === '/api/projects') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ projects: [{ id: 'p1', name: 'Demo', workspace_path: '/tmp/demo' }] }));
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/providers/models') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        models: [
          { provider_id: 'deepseek', provider_name: 'DeepSeek', id: 'deepseek-chat', name: 'DeepSeek Chat' },
        ],
      }));
      return;
    }

    if (req.method === 'GET' && url.pathname === '/api/conversations') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ conversations: [...conversations.values()] }));
      return;
    }

    if (req.method === 'POST' && /^\/api\/projects\/[^/]+\/conversations$/.test(url.pathname)) {
      const id = `conv-${nextId++}`;
      const conv = { id, title: body.title || 'IM Session', workspace_path: '/tmp/demo', updated_at: new Date().toISOString() };
      conversations.set(id, conv);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(conv));
      return;
    }

    const msgMatch = url.pathname.match(/^\/api\/conversations\/([^/]+)\/messages$/);
    if (req.method === 'GET' && msgMatch) {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ messages: [] }));
      return;
    }

    const permMatch = url.pathname.match(/^\/api\/conversations\/([^/]+)\/permission$/);
    if (req.method === 'POST' && permMatch) {
      recordedPermissions.push({ id: permMatch[1], ...body });
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
      return;
    }

    const compactMatch = url.pathname.match(/^\/api\/conversations\/([^/]+)\/compact$/);
    if (req.method === 'POST' && compactMatch) {
      recordedCompacts.push(compactMatch[1]);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ summary: 'Compacted 10 messages' }));
      return;
    }

    const stopMatch = url.pathname.match(/^\/api\/conversations\/([^/]+)\/stop-generation$/);
    if (req.method === 'POST' && stopMatch) {
      recordedStops.push(stopMatch[1]);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
      return;
    }

    const branchMatch = url.pathname.match(/^\/api\/conversations\/([^/]+)\/branch$/);
    if (req.method === 'POST' && branchMatch) {
      const id = `conv-${nextId++}`;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ id }));
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/chat') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
      const send = (obj) => res.write(`data: ${JSON.stringify(obj)}\n\n`);
      send({ type: 'message_start', model: body.model || 'deepseek-chat' });
      send({ type: 'thinking', thinking: 'internal thought' });
      send({ type: 'tool_use_start', tool_use_id: 'tu1', tool_name: 'Bash', tool_input: { command: 'ls' } });
      send({ type: 'tool_use_done', tool_use_id: 'tu1', tool_name: 'Bash', output: 'ok', is_error: false });
      send({ type: 'content_block_delta', delta: { type: 'text_delta', text: 'Hello ' } });
      send({ type: 'content_block_delta', delta: { type: 'text_delta', text: 'from deepseek-code!' } });
      send({ type: 'message_stop', stop_reason: 'end_turn', full_text: 'Hello from deepseek-code!' });
      res.end();
      return;
    }

    res.writeHead(404);
    res.end();
  });

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        baseUrl: `http://127.0.0.1:${port}`,
        recordedPermissions,
        recordedCompacts,
        recordedStops,
        close: () => new Promise((r) => server.close(r)),
      });
    });
  });
}

test('HarnessClient drives mock dcd-server via DeepSeekCodeApiProxy end-to-end', async () => {
  const mock = await startMockDcdServer();
  try {
    const { apiProxy, commandExecutor } = createDeepSeekCodeApiProxy({
      baseUrl: mock.baseUrl,
      authToken: 'test-token',
    });

    const harness = new HarnessClient({
      apiProxy,
      commandExecutor,
      workspace: '/tmp/demo',
      rpcIdPrefix: 'test-dcd',
      logPrefix: 'test-dcd',
    });

    assert.equal(await harness.ensureRunning(), true);

    const workspaces = await harness.listWorkspaces();
    assert.ok(workspaces.includes('/tmp/demo'));

    const models = await harness.listModels();
    assert.equal(models.groups.length, 1);
    assert.equal(models.groups[0].models[0].id, 'deepseek-chat');

    const sessionId = await harness.createSession({ workspace: '/tmp/demo' });
    assert.match(sessionId, /^conv-/);

    const reply = await harness.ask(sessionId, 'say hi', { timeoutMs: 10_000 });
    assert.equal(reply, 'Hello from deepseek-code!');

    const forked = await harness.forkSession(sessionId);
    assert.match(forked.sessionId, /^conv-/);

    const compact = await harness.executeCommand(sessionId, '/compact');
    assert.equal(compact.ok, true);
    assert.deepEqual(mock.recordedCompacts, [sessionId]);
  } finally {
    await mock.close();
  }
});
