import express from 'express';
import { GrpcClient } from './clients/grpc-client';
import { GrpcGraphClient } from './clients/grpc-graph-client';
import { createRunsRouter } from './routes/runs';
import { createNodesRouter } from './routes/nodes';
import { createSchedulesRouter } from './routes/schedules';
import { createAttemptsRouter } from './routes/attempts';
import { createConfigRouter } from './routes/config';
import { createFeaturesRouter } from './routes/features';
import { createTopologyRouter } from './routes/topology';
import { createReleasesRouter } from './routes/releases';
import { createLiveReleaseRouter } from './routes/live-release';
import { createLogsRouter } from './routes/logs';
import { createV1Router } from './routes/v1';
import { createReleaseChecksRouter } from './routes/release-checks';
import { createReleaseQueueRouter } from './routes/release-queue';
import { createRemediationRouter } from './routes/remediation';
import { createWorkersRouter } from './routes/workers';
import { createReleaseClient } from './clients/release-client';
import { maintenanceGate } from './maintenance';
import type { AppAuth } from './auth/types';
import type { RemediationClient } from './clients/remediation-client';
import type { ExecutionClient } from './clients/execution-client';
import type { PullRequestCreator } from './github/pull-request-creator';
import type { CommitAuthorResolver } from './github/commit-author';

// readStoredFileOf is execution-controller's ReadStoredFile, or a read that
// fails at once when the ui has no execution-controller to read through.
function readStoredFileOf(executionClient?: ExecutionClient): (key: string) => Promise<string> {
  return executionClient
    ? executionClient.readStoredFile
    : () => Promise.reject(new Error('execution-controller is not configured'));
}

export function createApp(
  client: GrpcClient,
  graphClient: GrpcGraphClient,
  auth: AppAuth,
  configFilePath = '/app/config/cancel-config.json',
  releaseControllerUrl = 'http://release-controller:8088',
  chatBridgeEnabled = false,
  remediationClient?: RemediationClient,
  prCreator?: PullRequestCreator,
  commitAuthorResolver?: CommitAuthorResolver,
  githubWebBaseUrl?: string,
  publicUrl?: string,
  maintenanceEnabled = false,
  executionClient?: ExecutionClient,
) {
  const app = express();
  app.use(express.json());

  // Public: Kubernetes probes (moved off GET /, which serves the SPA shell).
  app.get('/healthz', (_req, res) => res.json({ ok: true }));

  // Identity first (dev fixed user or Redis session), then the login machinery,
  // then the guarded API. Static SPA assets stay public — the shell holds no
  // data and renders the sign-in page when /auth/me is 401.
  app.use(...(auth.authn as [express.RequestHandler, ...express.RequestHandler[]]));
  app.use('/auth', auth.router);
  app.use('/api', ...auth.apiGuards);
  // Maintenance refuses the routes that start new work; it sits after the
  // guards so an unauthenticated caller still gets its 401.
  app.use('/api', maintenanceGate(maintenanceEnabled));

  app.use('/api/runs', createRunsRouter(client, executionClient?.listLiveNumbers));
  app.use('/api/nodes', createNodesRouter(client, graphClient));
  app.use('/api/schedules', createSchedulesRouter(client));
  app.use('/api/attempts', createAttemptsRouter(client, executionClient?.readLog, executionClient?.readStoredFile));
  app.use('/api/topology', createTopologyRouter(client));
  app.use('/api/config', createConfigRouter(configFilePath));
  app.use('/api/features', createFeaturesRouter(chatBridgeEnabled, maintenanceEnabled));
  const releaseClient = createReleaseClient(releaseControllerUrl);
  // Public, versioned API for CD pipelines; authorizes per action (see authorize.ts).
  app.use('/api/v1', createV1Router(releaseClient, publicUrl));
  app.use('/api/releases', createReleasesRouter(releaseClient, commitAuthorResolver, githubWebBaseUrl));
  app.use('/api/live-release', createLiveReleaseRouter(releaseClient));
  app.use('/api/logs', createLogsRouter(executionClient?.readStoredFile));
  app.use('/api/release-checks', createReleaseChecksRouter(releaseClient));
  app.use('/api/release-queue', createReleaseQueueRouter(releaseClient));
  if (remediationClient) {
    app.use('/api/remediation', createRemediationRouter(remediationClient, prCreator, readStoredFileOf(executionClient), publicUrl));
  }

  if (executionClient) {
    app.use('/api/workers', createWorkersRouter(executionClient));
  }

  app.use(auth.errorHandler);
  return app;
}
