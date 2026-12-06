// Starts the fake services of the mock of the ui's API (mock-backend.ts) on
// the addresses the ui server dials: RUN_CONTROLLER_GRPC_ADDR,
// REMEDIATION_GRPC_ADDR, CATALOG_GRPC_ADDR, EXECUTION_CONTROLLER_GRPC_ADDR and
// the host and port of RELEASE_CONTROLLER_URL. `npm run dev:mock` sets them
// and starts the ui server and vite beside it.
import { startMockBackend } from './mock-backend';
import { buildMockState } from './mock-scenarios';

function requiredEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required: the address the ui server dials, which the mock listens on`);
  return value;
}

async function main() {
  const addresses = {
    runController: requiredEnv('RUN_CONTROLLER_GRPC_ADDR'),
    remediation: requiredEnv('REMEDIATION_GRPC_ADDR'),
    catalog: requiredEnv('CATALOG_GRPC_ADDR'),
    releaseController: new URL(requiredEnv('RELEASE_CONTROLLER_URL')).host,
    execution: requiredEnv('EXECUTION_CONTROLLER_GRPC_ADDR'),
  };
  const state = buildMockState();
  await startMockBackend(state, addresses);
  console.error(
    `[mock-backend] serving ${state.schedules.length} schedules: ` +
      `RunService on ${addresses.runController}, RemediationFixes on ${addresses.remediation}, ` +
      `CatalogQuery on ${addresses.catalog}, WorkerQuery on ${addresses.execution}, ` +
      `release-controller on ${addresses.releaseController}`,
  );
}

main().catch((err) => {
  console.error('[mock-backend] failed to start:', err);
  process.exit(1);
});
