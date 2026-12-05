import { createDeepSeekCodeApiProxy } from './deepseek-code-api-proxy.mjs';

/**
 * Resolve backend selection (`'dsh'` | `'deepseek-code'`) from config or env.
 */
export function resolveBackendKind(config = {}) {
  const raw = (config.backend || process.env.DSH_IM_BACKEND || 'dsh').trim().toLowerCase();
  if (raw === 'deepseek-code' || raw === 'dcd') return 'deepseek-code';
  return 'dsh';
}

/**
 * Build a `HarnessClient` connection options object for the `deepseek-code` backend.
 */
export function createDeepSeekCodeConnection(config = {}, { competitiveApprovals = false } = {}) {
  const baseUrl = config.dcdBaseUrl || process.env.DCD_BASE_URL || 'http://127.0.0.1:30085';
  const authToken = config.dcdAuthToken || process.env.DCD_AUTH_TOKEN || process.env.DCD_API_KEY || '';
  const { apiProxy, commandExecutor } = createDeepSeekCodeApiProxy({
    baseUrl,
    authToken,
    fetchImpl: config.fetchImpl,
    defaultModel: config.defaultModel,
  });
  return {
    apiProxy,
    commandExecutor,
    competitiveApprovals,
  };
}
