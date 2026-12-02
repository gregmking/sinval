import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

const rootDir = path.dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  resolve: {
    alias: [
      {
        find: /^@sinval\/([a-z-]+)$/,
        replacement: path.join(rootDir, 'packages/$1/src/index.ts'),
      },
    ],
  },
  test: {
    environment: 'node',
    pool: 'forks',
    isolate: true,
    coverage: {
      provider: 'v8',
      include: ['packages/*/src/**/*.ts'],
      // Thresholds apply to the combined unit + integration run (`pnpm test:coverage`); the
      // relay and partition maintenance are only reachable against a real database.
      exclude: ['packages/*/src/**/*.test.ts', 'packages/verify/src/test-db.ts'],
      reporter: ['text-summary', 'html'],
      thresholds: { statements: 80, branches: 75, functions: 85, lines: 80 },
    },
    projects: [
      {
        extends: true,
        test: {
          name: 'unit',
          include: ['packages/*/src/**/*.test.ts'],
          exclude: ['**/*.integration.test.ts', '**/node_modules/**'],
          testTimeout: 30_000,
        },
      },
      {
        extends: true,
        test: {
          name: 'integration',
          include: ['packages/*/src/**/*.integration.test.ts'],
          // With SINVAL_TEST_DATABASE_URL (CI) every file shares one server, and each file's pool
          // plus relay sessions would together exceed the default max_connections of 100.
          poolOptions: { forks: { singleFork: true } },
          testTimeout: 120_000,
          hookTimeout: 120_000,
        },
      },
    ],
  },
});
