import { modernHarnessApi } from './modern-harness-api.mjs';
import { rootScope } from './root-scope.mjs';
import {
  createDeepSeekCodeConnection,
  resolveBackendKind,
} from '../../src/backends/create-harness-connection.mjs';

/** Connect to this Host directly unless an external Harness URL or deepseek-code backend was configured. */
export function harnessConnection(ctx, config = {}, { competitiveApprovals = false } = {}) {
  if (resolveBackendKind(config) === 'deepseek-code') {
    return createDeepSeekCodeConnection(config, { competitiveApprovals });
  }
  if (config.harnessBaseUrl !== undefined) {
    return { baseUrl: new URL(config.harnessBaseUrl) };
  }
  const apiProxy = modernHarnessApi(ctx, { deliveryService: config.deliveryService });
  return {
    apiProxy,
    competitiveApprovals,
    // Cordis child contexts share one root; different Hosts must not share
    // ownership of pending questions and approvals.
    interactionScope: rootScope(ctx),
  };
}
