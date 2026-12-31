import vue from '@vitejs/plugin-vue'
import { writeFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'

const distDir = fileURLToPath(new URL('../internal/webui/dist/', import.meta.url))

export default defineConfig({
  plugins: [
    vue(),
    {
      name: 'nerv-dist-rgignore',
      apply: 'build',
      closeBundle() {
        writeFileSync(resolve(distDir, '.rgignore'), '!bundle/\n!bundle/**\n')
      },
    },
  ],
  build: {
    outDir: '../internal/webui/dist',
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
    css: true,
    poolOptions: {
      forks: {
        // Keep the browser's Storage implementation in the test worker.
        execArgv: process.allowedNodeEnvironmentFlags.has('--no-experimental-webstorage')
          ? ['--no-experimental-webstorage']
          : [],
      },
    },
  },
})
