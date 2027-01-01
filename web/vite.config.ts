import vue from '@vitejs/plugin-vue'
import { mkdirSync, writeFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'

const defaultOutDir = fileURLToPath(new URL('../internal/webui/dist/', import.meta.url))
const configuredOutDir = process.env.WEBUI_OUT_DIR?.trim()
const outDir = configuredOutDir ? resolve(configuredOutDir) : defaultOutDir

export default defineConfig({
  plugins: [
    vue(),
    {
      name: 'nerv-dist-rgignore',
      apply: 'build',
      closeBundle() {
        mkdirSync(outDir, { recursive: true })
        writeFileSync(resolve(outDir, '.rgignore'), '!bundle/\n!bundle/**\n')
      },
    },
  ],
  build: {
    outDir,
    emptyOutDir: true,
    assetsDir: 'bundle',
  },
  server: {
    proxy: {
      '/api/v1/ws': { target: 'ws://127.0.0.1:8080', ws: true },
      '/api': { target: 'http://127.0.0.1:8080' },
    },
  },
  test: {
    environment: 'happy-dom',
    setupFiles: [fileURLToPath(new URL('./src/test/setup.ts', import.meta.url))],
    css: true,
    poolOptions: {
      forks: {
        // Keep Node's built-in Web Storage out of the worker where supported;
        // the setup shim provides a deterministic in-memory localStorage.
        execArgv: process.allowedNodeEnvironmentFlags.has('--no-experimental-webstorage')
          ? ['--no-experimental-webstorage']
          : [],
      },
    },
  },
})
