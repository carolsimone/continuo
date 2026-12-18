import http from 'http';
import path from 'path';
import express from 'express';
import { rateLimit } from 'express-rate-limit';
import { createGrpcClient } from './clients/grpc-client';
import { createGrpcGraphClient } from './clients/grpc-graph-client';
import { createAgentClient } from './clients/agent-client';
import { createRemediationClient } from './clients/remediation-client';
import { createExecutionClient } from './clients/execution-client';
import { resolveGithubAppPullRequestCreator } from './github/pull-request-creator';
import { resolveGithubAppCommitAuthorResolver } from './github/commit-author';
import { normalizePemPrivateKey } from './github/private-key';
import { githubWebBaseUrl } from './github/web-base';
import { createApp } from './app';
import { chatRoute } from './ws/chat';
import { attemptOutputRoute } from './ws/attempt-output';
import { attachWebSockets, type WsRoute } from './ws/upgrade';
import { loadAuthConfig, loadPublicUrl } from './auth/config';
import { buildAuth } from './auth';
import { loadCiAuthConfig } from './auth/ci-config';
import { loadMaintenance } from './maintenance';
import { readSecret } from './secrets';
import { bindPort } from './listen';

const PORT = parseInt(process.env.PORT || '8090', 10);
// The default gRPC addresses are the host ports docker-compose.yml publishes
// each component on, for a ui server run on the host beside the compose stack.
const RUN_CONTROLLER_GRPC_ADDR = process.env.RUN_CONTROLLER_GRPC_ADDR || 'localhost:20051';
const CATALOG_GRPC_ADDR = process.env.CATALOG_GRPC_ADDR || 'localhost:20052';
const AGENT_CHAT_GRPC_ADDR = process.env.AGENT_CHAT_GRPC_ADDR || 'localhost:20053';
const REMEDIATION_GRPC_ADDR = process.env.REMEDIATION_GRPC_ADDR || 'localhost:20054';
// execution-controller's internal port, which serves WorkerQuery.
const EXECUTION_CONTROLLER_GRPC_ADDR = process.env.EXECUTION_CONTROLLER_GRPC_ADDR || 'localhost:20058';
const CONFIG_FILE = process.env.CONFIG_FILE;
const RELEASE_CONTROLLER_URL = process.env.RELEASE_CONTROLLER_URL || 'http://release-controller:8088';
const CHAT_BRIDGE_ENABLED = process.env.CHAT_BRIDGE_ENABLED === 'true';
const GITHUB_APP_ID = process.env.GITHUB_APP_ID || '';
const GITHUB_APP_INSTALLATION_ID = process.env.GITHUB_APP_INSTALLATION_ID || '';
const GITHUB_API_BASE_URL = process.env.GITHUB_API_BASE_URL || undefined;

async function main() {
  // Fail fast: MAINTENANCE_ENABLED must be exactly "true" or "false".
  const maintenanceEnabled = loadMaintenance(process.env);
  if (maintenanceEnabled) {
    console.warn('maintenance mode is on: new runs, releases and remediation retries are refused');
  }

  // Fail fast: missing/invalid auth configuration must never boot an open UI.
  const authConfig = loadAuthConfig(process.env);
  const ciAuth = loadCiAuthConfig(process.env, authConfig.mode);

  // The port is bound before anything connects out (the OIDC discovery fetch
  // below, the gRPC clients), so none of the process's own connections can
  // hold it. It answers once the app is attached at the end of main().
  const server = http.createServer();
  await bindPort(server, PORT);

  const auth = await buildAuth(authConfig, ciAuth);

  const client = createGrpcClient(RUN_CONTROLLER_GRPC_ADDR);
  const graphClient = createGrpcGraphClient(CATALOG_GRPC_ADDR);
  const remediationClient = createRemediationClient(REMEDIATION_GRPC_ADDR);
  const executionClient = createExecutionClient(EXECUTION_CONTROLLER_GRPC_ADDR);

  // Optional GitHub App integration for PR creation — disabled (not fatal)
  // when env vars are absent, since GitHub App credentials are not configured
  // in every deployment. A malformed key is a distinct case, logged loudly by
  // resolveGithubAppPullRequestCreator rather than passing silently for the
  // same "absent" reason, because the operator dashboard as a whole must stay
  // up even though this one integration cannot.
  const githubAppCfg = {
    appId: GITHUB_APP_ID,
    // Reconstructs a well-formed PEM regardless of how its line breaks arrived
    // (real newlines, \n escapes, spaces, CRLF, or a mix) so a value mangled in
    // transit — e.g. a quoted YAML scalar in a Helm values file — is still
    // accepted. See normalizePemPrivateKey for the encodings this repairs.
    privateKey: normalizePemPrivateKey(readSecret(process.env, 'GITHUB_APP_PRIVATE_KEY') ?? ''),
    installationId: GITHUB_APP_INSTALLATION_ID,
    baseUrl: GITHUB_API_BASE_URL,
  };
  const prCreator = resolveGithubAppPullRequestCreator(githubAppCfg);
  // Resolves the Releases tab's commit author from the same GitHub App
  // credentials; undefined (feature off) when they are absent or the key cannot
  // sign, in which case the Author column simply stays empty.
  const commitAuthorResolver = resolveGithubAppCommitAuthorResolver(githubAppCfg);

  const app = createApp(client, graphClient, auth.app, CONFIG_FILE, RELEASE_CONTROLLER_URL, CHAT_BRIDGE_ENABLED, remediationClient, prCreator, commitAuthorResolver, githubWebBaseUrl(GITHUB_API_BASE_URL), loadPublicUrl(process.env), maintenanceEnabled, executionClient);

  if (process.env.NODE_ENV === 'production') {
    const staticDir = path.join(__dirname, '../dist');
    app.use(express.static(staticDir));
    // The SPA fallback reads index.html from disk per request; bound it per
    // client IP (navigation loads it once — the limit only bites automated
    // hammering). xForwardedForHeader validation is off because the ui
    // runs behind an ingress that always sets the header while Express has
    // no trust proxy.
    const spaFallbackLimiter = rateLimit({
      windowMs: 60 * 1000,
      limit: 300,
      standardHeaders: true,
      legacyHeaders: false,
      validate: { xForwardedForHeader: false },
    });
    app.get('*', spaFallbackLimiter, (_req, res) => {
      res.sendFile(path.join(staticDir, 'index.html'));
    });
  }

  server.on('request', app);
  const wsRoutes: WsRoute[] = [attemptOutputRoute({ watchOutput: executionClient.watchOutput })];
  if (CHAT_BRIDGE_ENABLED) {
    wsRoutes.push(chatRoute({ agentClient: createAgentClient(AGENT_CHAT_GRPC_ADDR) }));
    console.log('Chat bridge enabled at /ws/chat (operator-only)');
  }
  attachWebSockets(server, { routes: wsRoutes, authenticate: auth.authenticateWs, allowedOrigin: auth.publicOrigin });
  console.log(`continuo UI running on http://localhost:${PORT} (auth mode: ${authConfig.mode})`);
}

main().catch((err) => {
  // Log only name/message/stack, never the raw error object: startup errors
  // can carry the config that produced them (OIDC client secret, session
  // keys) in extra properties, which must not reach the logs.
  const detail = err instanceof Error ? (err.stack ?? `${err.name}: ${err.message}`) : 'unknown error';
  console.error('ui failed to start:', detail);
  process.exit(1);
});
