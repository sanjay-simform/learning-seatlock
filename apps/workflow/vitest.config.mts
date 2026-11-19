import { defineConfig } from 'vitest/config';

export default defineConfig(() => ({
  root: import.meta.dirname,
  cacheDir: '../../node_modules/.vite/apps/workflow',
  test: {
    name: '@seatlock/workflow',
    watch: false,
    globals: true,
    environment: 'node',
    // expiry + saga e2e specs both spawn workflow/seat-writer on fixed ports: never run files concurrently.
    fileParallelism: false,
    include: ['{src,test}/**/*.{test,spec}.{js,mjs,cjs,ts,mts,cts,jsx,tsx}'],
    reporters: ['default'],
    coverage: {
      reportsDirectory: './test-output/vitest/coverage',
      provider: 'v8' as const,
    },
  },
}));
