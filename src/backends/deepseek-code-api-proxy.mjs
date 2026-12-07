/**
 * DeepSeek Code (`dcd-server` / Desktop Bridge) backend adapter for `dsh-im`.
 *
 * Implements the exact `apiProxy` + `commandExecutor` seam consumed by
 * `src/channels/shared/harness-client.mjs` (`HarnessClient` + `HarnessReplyTracker`),
 * allowing all 14 `dsh-im` channels to drive `deepseek-code` with zero changes
 * to any channel runtime or bridge.
 */

import { randomUUID } from 'node:crypto';

function ok(value) {
  return { result: { ok: true, value } };
}

function fail(code, message, details) {
  return { result: { ok: false, error: { code, message, ...(details ? { details } : {}) } } };
}

function withRpcId(namespaceObj) {
  const wrapped = {};
  for (const [k, fn] of Object.entries(namespaceObj)) {
    wrapped[k] = async (req, signal) => {
      const res = await fn(req, signal);
      return { ...res, rpcId: req?.rpcId };
    };
  }
  return wrapped;
}

/**
 * Parse a `text/event-stream` response body into JSON payloads.
 */
async function* iterateSseJson(body, signal) {
  if (!body) return;
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let dataLines = [];

  const flush = () => {
    if (dataLines.length === 0) return null;
    const raw = dataLines.join('\n').trim();
    dataLines = [];
    if (!raw || raw === '[DONE]') return null;
    try {
      return JSON.parse(raw);
    } catch {
      return null;
    }
  };

  try {
    while (true) {
      if (signal?.aborted) break;
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      let newlineIdx;
      while ((newlineIdx = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, newlineIdx).replace(/\r$/, '');
        buffer = buffer.slice(newlineIdx + 1);
        if (line === '') {
          const parsed = flush();
          if (parsed !== null) yield parsed;
        } else if (line.startsWith('data:')) {
          dataLines.push(line.slice(5).trimStart());
        }
      }
    }
    const tail = flush();
    if (tail !== null) yield tail;
  } finally {
    reader.releaseLock?.();
  }
}

/**
 * Create a `dsh-im` `apiProxy` + `commandExecutor` backed by a `deepseek-code`
 * Bridge (`dcd-server` or Desktop loopback HTTP + SSE).
 *
 * @param {object} options
 * @param {string|URL} options.baseUrl  e.g. `http://127.0.0.1:30085`
 * @param {string} [options.authToken]  Bearer / `X-API-Key` token for Bridge
 * @param {typeof fetch} [options.fetchImpl]
 * @param {string} [options.defaultModel]
 */
export function createDeepSeekCodeApiProxy({
  baseUrl,
  authToken = process.env.DCD_AUTH_TOKEN || process.env.DCD_API_KEY || '',
  fetchImpl = globalThis.fetch,
  defaultModel = process.env.DCD_DEFAULT_MODEL || '',
} = {}) {
  if (!baseUrl) {
    throw new Error('createDeepSeekCodeApiProxy requires baseUrl');
  }
  const rootUrl = new URL(baseUrl);
  const baseOrigin = rootUrl.toString().replace(/\/$/, '');

  // Per-session synthetic DSH event ledger (`sessionId -> { nextSeq, nextTurn, events[] }`)
  const ledgers = new Map();
  // Active generation flags (`sessionId -> boolean`)
  const runningSessions = new Set();
  // Per-session model overrides (`sessionId -> { provider, model }`)
  const sessionModels = new Map();
  // Synthetic workspace ID cache (`canonicalPath -> workspaceId`)
  const workspaceIds = new Map();
  // Pending interactive requests (`rpcId -> { kind: 'approval'|'question', sessionId, requestId, toolUseId }`)
  const pendingInteractions = new Map();
  // Active mux subscribers (`Set<(frame) => void>`)
  const muxListeners = new Set();

  function emitMux(payload, rpcId = `dcd-${randomUUID()}`) {
    const frame = { rpcId, payload };
    for (const listener of muxListeners) {
      try {
        listener(frame);
      } catch {
        // ignore listener errors
      }
    }
    return rpcId;
  }

  function getLedger(sessionId) {
    let ledger = ledgers.get(sessionId);
    if (!ledger) {
      ledger = { nextSeq: 1, nextTurn: 1, hydrated: false, events: [] };
      ledgers.set(sessionId, ledger);
    }
    return ledger;
  }

  function appendEvent(sessionId, type, data) {
    const ledger = getLedger(sessionId);
    const event = { seq: ledger.nextSeq++, type, data };
    if (process.env.DSH_IM_DEBUG) console.error('[dcd-proxy] append', sessionId.slice(0,8), event.seq, type, JSON.stringify(data).slice(0,300));
    ledger.events.push({ event });
    if (ledger.events.length > 2000) {
      ledger.events.splice(0, ledger.events.length - 2000);
    }
    emitMux({ type: 'session/event', sessionId, event });
    return event;
  }

  function headers(extra = {}) {
    const h = { 'Content-Type': 'application/json', ...extra };
    if (authToken) {
      h.Authorization = `Bearer ${authToken}`;
      h['X-API-Key'] = authToken;
    }
    return h;
  }

  async function dcdFetch(path, { method = 'GET', body, signal } = {}) {
    const res = await fetchImpl(`${baseOrigin}${path}`, {
      method,
      headers: headers(),
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      signal,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      const err = new Error(`dcd ${method} ${path} HTTP ${res.status}: ${text.slice(0, 200)}`);
      err.status = res.status;
      throw err;
    }
    return res;
  }

  async function dcdJson(path, opts) {
    const res = await dcdFetch(path, opts);
    return res.json();
  }

  function ensureWorkspaceId(pathStr) {
    const key = pathStr || process.cwd();
    if (!workspaceIds.has(key)) {
      workspaceIds.set(key, `dcd-ws-${workspaceIds.size + 1}`);
    }
    return workspaceIds.get(key);
  }

  async function hydrateLedger(sessionId, signal) {
    const ledger = getLedger(sessionId);
    if (ledger.hydrated) return ledger;
    try {
      const data = await dcdJson(`/api/conversations/${encodeURIComponent(sessionId)}/messages`, { signal });
      const rows = Array.isArray(data?.messages) ? data.messages : Array.isArray(data) ? data : [];
      for (const m of rows) {
        const turn = ledger.nextTurn++;
        const text = typeof m.content === 'string' ? m.content : JSON.stringify(m.content ?? '');
        if (m.role === 'user') {
          ledger.events.push({
            event: { seq: ledger.nextSeq++, type: 'turn/start', data: { turn } },
          });
          ledger.events.push({
            event: {
              seq: ledger.nextSeq++,
              type: 'user/message',
              data: { turn, text, source: { rpcId: m.id || `hist-${turn}` } },
            },
          });
        } else {
          ledger.events.push({
            event: {
              seq: ledger.nextSeq++,
              type: 'assistant/message',
              data: { turn, step: 0, message: { content: [{ type: 'text', text }] } },
            },
          });
          ledger.events.push({
            event: { seq: ledger.nextSeq++, type: 'turn/end', data: { turn, reason: 'completed' } },
          });
        }
      }
      ledger.hydrated = true;
    } catch {
      // ignore hydration errors on brand-new conversations
    }
    return ledger;
  }

  function extractPromptText(payload) {
    if (typeof payload?.text === 'string') return payload.text;
    const parts = Array.isArray(payload?.content)
      ? payload.content
      : Array.isArray(payload?.prompt)
        ? payload.prompt
        : [];
    return parts
      .map((p) => (typeof p === 'string' ? p : p?.text || ''))
      .filter(Boolean)
      .join('\n');
  }

  async function resolveModelForSession(sessionId, signal) {
    const selected = sessionModels.get(sessionId);
    if (selected?.model) return selected;
    if (defaultModel) return { provider: undefined, model: defaultModel };
    try {
      const data = await dcdJson('/api/providers/models', { signal });
      const list = Array.isArray(data?.models) ? data.models : Array.isArray(data) ? data : [];
      const first = list[0];
      if (first) {
        return {
          provider: first.provider_id || first.providerId,
          model: first.id || first.model_id || first.model,
        };
      }
    } catch {
      // fall through
    }
    return { provider: undefined, model: 'deepseek-chat' };
  }

  function buildSessionOrigin(payload) {
    const src = payload?.origin || payload?.source || payload?.meta || {};
    const channel = typeof src.channel === 'string'
      ? src.channel
      : typeof src.platform === 'string'
        ? src.platform
        : typeof payload?.channel === 'string'
          ? payload.channel
          : undefined;
    const chatType = typeof src.chat_type === 'string'
      ? src.chat_type
      : typeof src.chatType === 'string'
        ? src.chatType
        : typeof src.isGroup === 'boolean'
          ? (src.isGroup ? 'group' : 'direct')
          : undefined;
    const accountId = typeof src.account_id === 'string'
      ? src.account_id
      : typeof src.accountId === 'string'
        ? src.accountId
        : undefined;
    const senderId = typeof src.sender_id === 'string'
      ? src.sender_id
      : typeof src.senderId === 'string'
        ? src.senderId
        : typeof src.userId === 'string'
          ? src.userId
          : undefined;
    const senderName = typeof src.sender_name === 'string'
      ? src.sender_name
      : typeof src.senderName === 'string'
        ? src.senderName
        : typeof src.userName === 'string'
          ? src.userName
          : undefined;
    return {
      surface: 'dsh-im',
      ...(channel ? { channel } : {}),
      ...(chatType ? { chat_type: chatType } : {}),
      ...(accountId ? { account_id: accountId } : {}),
      ...(senderId ? { sender_id: senderId } : {}),
      ...(senderName ? { sender_name: senderName } : {}),
    };
  }

  function pumpChatTurn(sessionId, promptRpcId, text, signal, sessionOrigin) {
    const ledger = getLedger(sessionId);
    const turn = ledger.nextTurn++;
    runningSessions.add(sessionId);

    appendEvent(sessionId, 'turn/start', { turn });
    appendEvent(sessionId, 'user/message', {
      turn,
      text,
      source: { rpcId: promptRpcId },
    });

    (async () => {
      let step = 0;
      let accText = '';
      try {
        const modelSel = await resolveModelForSession(sessionId, signal);
        const res = await dcdFetch('/api/chat', {
          method: 'POST',
          body: {
            conversation_id: sessionId,
            message: text,
            messages: [{ role: 'user', content: text }],
            model: modelSel.model,
            ...(modelSel.provider ? { provider_id: modelSel.provider } : {}),
            session_origin: sessionOrigin || { surface: 'dsh-im' },
          },
        });

        for await (const ev of iterateSseJson(res.body)) {
          if (process.env.DSH_IM_DEBUG) console.error('[dcd-proxy] ev', ev?.type, ev?.type==='error'||ev?.type==='message_stop'?JSON.stringify(ev).slice(0,400):'');
          switch (ev?.type) {
            case 'content_block_delta': {
              const delta = ev?.delta?.text ?? '';
              if (delta) {
                accText += delta;
                appendEvent(sessionId, 'assistant/chunk', {
                  turn,
                  step,
                  chunk: { type: 'text-delta', index: 0, text: delta },
                });
              }
              break;
            }
            case 'thinking': {
              const delta = ev?.thinking ?? '';
              if (delta) {
                appendEvent(sessionId, 'assistant/chunk', {
                  turn,
                  step,
                  chunk: { type: 'reasoning-delta', index: 0, text: delta },
                });
              }
              break;
            }
            case 'tool_use_start': {
              appendEvent(sessionId, 'tool/call', {
                turn,
                callId: ev.tool_use_id,
                name: ev.tool_name,
                arguments: ev.tool_input ?? {},
              });
              break;
            }
            case 'tool_use_done': {
              appendEvent(sessionId, 'tool/result', {
                turn,
                callId: ev.tool_use_id,
                text: ev.output ?? ev.content ?? '',
                ...(ev.is_error ? { error: { code: 'tool_error', message: String(ev.output ?? '') } } : {}),
              });
              step += 1;
              accText = '';
              break;
            }
            case 'tool_permission': {
              const rpcId = emitMux({
                type: 'approval/requested',
                sessionId,
                approvalId: ev.request_id,
                toolName: ev.tool_name,
                callId: ev.tool_use_id,
                reason: JSON.stringify(ev.input ?? {}),
              });
              pendingInteractions.set(rpcId, {
                kind: 'approval',
                sessionId,
                requestId: ev.request_id,
                toolUseId: ev.tool_use_id || '',
              });
              break;
            }
            case 'tool_permission_resolved': {
              emitMux({
                type: 'approval/resolved',
                sessionId,
                approvalId: ev.request_id,
                outcome: 'resolved',
              });
              break;
            }
            case 'ask_user': {
              const questions = (ev.questions || []).map((q, idx) => ({
                id: q.id || `q-${idx}`,
                question: q.question || '',
                options: (q.options || []).map((o) =>
                  typeof o === 'string' ? { label: o } : { label: o.label || '', description: o.description || '' },
                ),
                multiSelect: Boolean(q.multiSelect),
              }));
              const rpcId = emitMux({
                type: 'question/requested',
                sessionId,
                questions,
              });
              pendingInteractions.set(rpcId, {
                kind: 'question',
                sessionId,
                requestId: ev.request_id,
                toolUseId: ev.tool_use_id || '',
              });
              break;
            }
            case 'message_stop': {
              const finalText = ev.full_text || accText;
              if (finalText) {
                appendEvent(sessionId, 'assistant/message', {
                  turn,
                  step,
                  message: { content: [{ type: 'text', text: finalText }] },
                });
              }
              appendEvent(sessionId, 'turn/end', {
                turn,
                reason: ev.stop_reason === 'cancelled' ? { kind: 'interrupted' } : 'completed',
              });
              break;
            }
            case 'error': {
              appendEvent(sessionId, 'turn/end', {
                turn,
                reason: { kind: 'error', error: { message: String(ev.error || 'Unknown error') } },
              });
              break;
            }
            default:
              break;
          }
        }
      } catch (error) {
        appendEvent(sessionId, 'turn/end', {
          turn,
          reason: { kind: 'error', error: { message: error?.message || String(error) } },
        });
      } finally {
        runningSessions.delete(sessionId);
      }
    })();
  }

  const apiProxy = {
    host: {
      async describe(_req, signal) {
        try {
          await dcdFetch('/api/projects', { signal });
          return ok({ ready: true, transport: 'deepseek-code', baseUrl: baseOrigin });
        } catch (e) {
          return fail('UNAVAILABLE', e.message);
        }
      },
    },

    workspace: {
      async list(_req, signal) {
        try {
          const [projData, convData] = await Promise.all([
            dcdJson('/api/projects', { signal }).catch(() => ({ projects: [] })),
            dcdJson('/api/conversations', { signal }).catch(() => ({ conversations: [] })),
          ]);
          const projects = Array.isArray(projData?.projects) ? projData.projects : Array.isArray(projData) ? projData : [];
          const convs = Array.isArray(convData?.conversations) ? convData.conversations : [];
          const items = projects
            .filter((p) => p?.workspace_path || p?.path)
            .map((p) => {
              const wsPath = p.workspace_path || p.path;
              const workspaceId = ensureWorkspaceId(wsPath);
              const sessionIds = convs
                .filter((c) => (c.workspace_path || '') === wsPath)
                .map((c) => c.id);
              return { workspaceId, path: wsPath, title: p.name || wsPath, sessionIds };
            });

          // Ensure a fallback workspace exists for ungrouped conversations.
          const defaultPath = process.cwd();
          if (!items.some((i) => i.path === defaultPath)) {
            items.push({
              workspaceId: ensureWorkspaceId(defaultPath),
              path: defaultPath,
              title: 'DeepSeek Code',
              sessionIds: convs.filter((c) => !c.workspace_path).map((c) => c.id),
            });
          }
          return ok({ items, archivedSessionIds: [] });
        } catch (e) {
          return fail('WORKSPACE_LIST_FAILED', e.message);
        }
      },

      async create({ payload } = {}, signal) {
        try {
          const wsPath = payload?.path || process.cwd();
          const title = payload?.title || wsPath.split('/').pop() || 'workspace';
          await dcdJson('/api/projects', {
            method: 'POST',
            body: { name: title, folders: [wsPath] },
            signal,
          }).catch(() => null);
          const workspaceId = ensureWorkspaceId(wsPath);
          return ok({ workspaceId, path: wsPath, title });
        } catch (e) {
          return fail('WORKSPACE_CREATE_FAILED', e.message);
        }
      },

      async archiveSession({ payload } = {}, signal) {
        try {
          const id = payload?.sessionId;
          if (id) {
            await dcdFetch(`/api/conversations/${encodeURIComponent(id)}`, { method: 'DELETE', signal });
          }
          return ok({ archivedSessionIds: id ? [id] : [] });
        } catch (e) {
          return fail('ARCHIVE_FAILED', e.message);
        }
      },
    },

    sessions: {
      async list(_req, signal) {
        try {
          const data = await dcdJson('/api/conversations', { signal });
          const convs = Array.isArray(data?.conversations) ? data.conversations : [];
          const items = convs.map((c) => ({
            sessionId: c.id,
            title: c.title || 'IM Session',
            workspacePath: c.workspace_path || process.cwd(),
            archived: false,
            blank: false,
            running: runningSessions.has(c.id),
            time: c.updated_at ? Date.parse(c.updated_at) : Date.now(),
          }));
          return ok({ items });
        } catch (e) {
          return fail('SESSION_LIST_FAILED', e.message);
        }
      },

      async create({ payload } = {}, signal) {
        try {
          // Code-mode conversations must belong to a project; resolve it from the
          // requested workspace (cwd, or a workspaceId minted by this proxy).
          let wsPath = typeof payload?.cwd === 'string' ? payload.cwd : '';
          if (!wsPath && payload?.workspaceId) {
            for (const [p, id] of workspaceIds) if (id === payload.workspaceId) wsPath = p;
          }
          if (!wsPath) wsPath = process.cwd();
          const projData = await dcdJson('/api/projects', { signal }).catch(() => ({ projects: [] }));
          const projList = Array.isArray(projData?.projects) ? projData.projects : Array.isArray(projData) ? projData : [];
          let project = projList.find((p) => (p.workspace_path || p.path) === wsPath);
          if (!project) {
            const made = await dcdJson('/api/projects', {
              method: 'POST',
              body: { name: wsPath.split('/').pop() || 'workspace', folders: [wsPath] },
              signal,
            });
            project = made?.project || made;
          }
          if (!project?.id) throw new Error('could not resolve a deepseek-code project');
          const data = await dcdJson(`/api/projects/${encodeURIComponent(project.id)}/conversations`, {
            method: 'POST',
            body: { title: payload?.title || 'IM Session', workspace_mode: 'code' },
            signal,
          });
          const sessionId = data?.id || data?.conversation?.id;
          getLedger(sessionId).hydrated = true;
          return ok({ sessionId });
        } catch (e) {
          return fail('SESSION_CREATE_FAILED', e.message);
        }
      },

      async adopt({ payload } = {}, signal) {
        return apiProxy.sessions.create({ payload }, signal);
      },

      async rename({ payload } = {}, signal) {
        try {
          await dcdJson(`/api/conversations/${encodeURIComponent(payload.sessionId)}`, {
            method: 'POST',
            body: { title: payload.title },
            signal,
          });
          return ok({ renamed: true });
        } catch (e) {
          return fail('SESSION_RENAME_FAILED', e.message);
        }
      },

      async fork({ payload } = {}, signal) {
        try {
          const data = await dcdJson(`/api/conversations/${encodeURIComponent(payload.sessionId)}/branch`, {
            method: 'POST',
            body: {},
            signal,
          });
          const sessionId = data?.id || data?.conversation_id || data?.conversation?.id;
          return ok({ sessionId });
        } catch (e) {
          return fail('SESSION_FORK_FAILED', e.message);
        }
      },

      async cancel({ payload } = {}, signal) {
        try {
          await dcdFetch(`/api/conversations/${encodeURIComponent(payload.sessionId)}/stop-generation`, {
            method: 'POST',
            signal,
          });
          runningSessions.delete(payload.sessionId);
          return ok({ cancelled: true });
        } catch (e) {
          return fail('SESSION_CANCEL_FAILED', e.message);
        }
      },

      async history({ payload } = {}, signal) {
        const ledger = await hydrateLedger(payload.sessionId, signal);
        const beforeSeq = payload?.beforeSeq;
        let events = ledger.events;
        if (typeof beforeSeq === 'number') {
          events = events.filter((e) => e.event.seq < beforeSeq);
        }
        return ok({ events, hasMore: false });
      },

      async prompt({ rpcId, payload } = {}, signal) {
        const sessionId = payload?.sessionId;
        const text = extractPromptText(payload);
        if (!sessionId) return fail('BAD_REQUEST', 'sessionId is required');

        if (payload?.mode === 'steer' && runningSessions.has(sessionId)) {
          try {
            await dcdJson(`/api/conversations/${encodeURIComponent(sessionId)}/queue`, {
              method: 'POST',
              body: { text, mode: 'steer' },
              signal,
            });
            return ok({ accepted: true, steered: true });
          } catch {
            // fall through to normal chat turn
          }
        }

        pumpChatTurn(
          sessionId,
          rpcId || `prompt-${randomUUID()}`,
          text,
          signal,
          buildSessionOrigin(payload),
        );
        return ok({ accepted: true });
      },

      async models({ payload } = {}, signal) {
        const catalog = await apiProxy.llm.models({}, signal);
        if (!catalog.result.ok) return catalog;
        const current = await resolveModelForSession(payload?.sessionId, signal);
        return ok({
          current,
          routable: true,
          groups: catalog.result.value.groups,
          failures: [],
        });
      },

      async selectModel({ payload } = {}) {
        const sel = {
          provider: payload?.provider,
          model: payload?.model,
          reasoningEffort: payload?.reasoningEffort,
        };
        if (payload?.sessionId && sel.model) {
          sessionModels.set(payload.sessionId, sel);
        }
        return ok({ selected: sel });
      },

      async permissions() {
        return ok({
          currentValue: 'auto',
          options: [
            { value: 'auto', label: 'Auto' },
            { value: 'ask', label: 'Ask Permissions' },
            { value: 'bypass', label: 'Bypass Permissions' },
          ],
        });
      },
    },

    llm: {
      async models(_req, signal) {
        try {
          const data = await dcdJson('/api/providers/models', { signal });
          const raw = Array.isArray(data?.models) ? data.models : Array.isArray(data) ? data : [];
          const byProvider = new Map();
          for (const m of raw) {
            const pid = m.provider_id || m.providerId || 'default';
            const pname = m.provider_name || m.providerName || pid;
            if (!byProvider.has(pid)) {
              byProvider.set(pid, { id: pid, name: pname, models: [] });
            }
            byProvider.get(pid).models.push({
              id: m.id || m.model_id || m.model,
              name: m.name || m.id || m.model_id,
              ...(typeof m.description === 'string' && m.description ? { description: m.description } : {}),
            });
          }
          return ok({ groups: [...byProvider.values()], failures: [] });
        } catch (e) {
          return fail('LLM_MODELS_FAILED', e.message);
        }
      },
    },

    events: {
      mux(_req, signal) {
        return {
          async *[Symbol.asyncIterator]() {
            const queue = [];
            let wake = null;
            const listener = (frame) => {
              queue.push(frame);
              if (wake) {
                const fn = wake;
                wake = null;
                fn();
              }
            };
            muxListeners.add(listener);
            const onAbort = () => {
              if (wake) {
                const fn = wake;
                wake = null;
                fn();
              }
            };
            signal?.addEventListener('abort', onAbort, { once: true });
            try {
              while (!signal?.aborted) {
                if (queue.length > 0) {
                  yield queue.shift();
                  continue;
                }
                await new Promise((resolve) => {
                  wake = resolve;
                });
              }
            } finally {
              muxListeners.delete(listener);
            }
          },
        };
      },
    },

    async respond(envelope) {
      const pending = pendingInteractions.get(envelope?.rpcId);
      if (!pending) {
        return { accepted: false, code: 'not-pending' };
      }
      pendingInteractions.delete(envelope.rpcId);

      if (pending.kind === 'approval') {
        const decision = envelope?.result?.value?.decision;
        const behavior = decision === 'allowed-once' || decision === 'allow' ? 'allow' : 'deny';
        await dcdJson(`/api/conversations/${encodeURIComponent(pending.sessionId)}/permission`, {
          method: 'POST',
          body: {
            request_id: pending.requestId,
            tool_use_id: pending.toolUseId,
            behavior,
          },
        });
        emitMux({
          type: 'approval/resolved',
          sessionId: pending.sessionId,
          approvalId: pending.requestId,
          outcome: behavior,
        });
        return { accepted: true };
      }

      if (pending.kind === 'question') {
        const answers = envelope?.result?.value?.answer?.answers || [];
        const answerText = answers
          .map((a) => a.custom || (Array.isArray(a.selected) ? a.selected.join(', ') : ''))
          .filter(Boolean)
          .join('\n');
        await dcdJson(`/api/conversations/${encodeURIComponent(pending.sessionId)}/answer`, {
          method: 'POST',
          body: {
            request_id: pending.requestId,
            tool_use_id: pending.toolUseId,
            answers: answerText,
          },
        });
        emitMux({
          type: 'question/resolved',
          sessionId: pending.sessionId,
          questionRpcId: envelope.rpcId,
          outcome: 'answered',
        });
        return { accepted: true };
      }

      return { accepted: false, code: 'bad-response' };
    },
  };

  async function commandExecutor(sessionIdOrOpts, lineArg, optsArg) {
    const isObj = sessionIdOrOpts && typeof sessionIdOrOpts === 'object';
    const sessionId = isObj ? sessionIdOrOpts.sessionId : sessionIdOrOpts;
    const line = isObj ? sessionIdOrOpts.line : lineArg;
    const signal = isObj ? sessionIdOrOpts.signal : optsArg?.signal;
    const cmd = String(line || '').trim().toLowerCase();
    if (cmd === '/compact' || cmd.startsWith('/compact ')) {
      const res = await dcdJson(`/api/conversations/${encodeURIComponent(sessionId)}/compact`, {
        method: 'POST',
        body: {},
        signal,
      });
      return { ok: true, output: res?.summary || 'Context compacted.' };
    }
    throw new Error(`Command '${line}' is not supported by the deepseek-code backend.`);
  }

  return {
    apiProxy: {
      host: withRpcId(apiProxy.host),
      workspace: withRpcId(apiProxy.workspace),
      sessions: withRpcId(apiProxy.sessions),
      llm: withRpcId(apiProxy.llm),
      events: apiProxy.events,
      respond: apiProxy.respond,
    },
    commandExecutor,
  };
}
