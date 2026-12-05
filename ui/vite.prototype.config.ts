// PROTOTYPE — throwaway: the app's Vite config with file polling, so edits show
// up where the file watcher gets no events (a sandbox, a network folder).
import { defineConfig, mergeConfig } from 'vite';
import base from './vite.config';

export default mergeConfig(base, defineConfig({ server: { watch: { usePolling: true, interval: 300 } } }));
