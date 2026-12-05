import { defineConfig, mergeConfig } from 'vite';
import base from './vite.config';

// The vite config of `npm run dev:mock`: the dev config on its own port,
// watching files by polling. In a sandboxed session macOS file events do not
// reach vite, so without polling it keeps serving the code from before an
// edit; polling sees every edit.
export default mergeConfig(
  base,
  defineConfig({
    server: {
      port: 5180,
      strictPort: true,
      watch: { usePolling: true, interval: 300 },
    },
  }),
);
