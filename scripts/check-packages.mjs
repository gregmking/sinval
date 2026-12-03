// Packs every published package, then checks what a consumer would receive:
//   1. publint: manifest and `exports` problems;
//   2. attw (Are the Types Wrong?): type resolution under Node16/bundler for an ESM-only package;
//   3. a fresh project installs the tarballs with npm, imports every package, and typechecks the
//      examples (examples/quickstart, vue, rtk-query and swr) against them, so the documented code
//      cannot drift;
//   4. the React and Vue bindings share one copy of @tanstack/query-core with the bridge;
//   5. the `sinval` and `sinval-standalone` CLIs run from their bins, and the scope-key vectors resolve through the exports.
// Run after `pnpm build`.
import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { packAll, root, run } from './packages.mjs';

const work = path.join(os.tmpdir(), `sinval-pack-check-${process.pid}`);
const packs = packAll(path.join(work, 'tarballs'));

for (const { name, tarball } of packs) {
  console.log(`\n== ${name}`);
  run('pnpm', ['exec', 'publint', 'run', '--strict', tarball], { cwd: root });
  run('pnpm', ['exec', 'attw', tarball, '--profile', 'esm-only'], { cwd: root });
}

// A consumer project outside the workspace, so nothing resolves through pnpm's links.
const app = path.join(work, 'app');
mkdirSync(app, { recursive: true });
writeFileSync(
  path.join(app, 'package.json'),
  JSON.stringify({ name: 'sinval-smoke', private: true, type: 'module' }, null, 2),
);
const peers = [
  'pg@8',
  '@types/pg@8',
  'fastify@5',
  '@tanstack/query-core@5',
  '@tanstack/react-query@5',
  '@tanstack/vue-query@5',
  'react@19',
  'vue@3',
  '@types/react@19',
  '@types/node@22',
  'typescript@5',
  'zod@3',
  '@reduxjs/toolkit@2',
  'react-redux@9',
  'swr@2',
];
run('npm', ['install', '--no-audit', '--no-fund', ...packs.map((p) => p.tarball), ...peers], {
  cwd: app,
});

writeFileSync(
  path.join(app, 'tsconfig.json'),
  JSON.stringify(
    {
      compilerOptions: {
        target: 'ES2022',
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        strict: true,
        noEmit: true,
        skipLibCheck: false,
        lib: ['ES2024', 'DOM', 'DOM.Iterable'],
        jsx: 'react-jsx',
        types: ['node'],
      },
      include: ['smoke.ts', 'quickstart', 'vue', 'rtk-query', 'swr'],
    },
    null,
    2,
  ),
);
const smoke = [
  ...packs.map((p, i) => `import * as m${i} from '${p.name}';`),
  `const modules: Record<string, object> = {`,
  ...packs.map((p, i) => `  '${p.name}': m${i},`),
  `};`,
  `for (const [name, m] of Object.entries(modules)) {`,
  '  if (Object.keys(m).length === 0) throw new Error(`${name} has no exports`);',
  '  console.log(`${name}: ${Object.keys(m).length} exports`);',
  `}`,
];
writeFileSync(path.join(app, 'smoke.ts'), smoke.join('\n') + '\n');
cpSync(path.join(root, 'examples', 'quickstart'), path.join(app, 'quickstart'), {
  recursive: true,
});
for (const example of ['vue', 'rtk-query', 'swr']) {
  cpSync(path.join(root, 'examples', example), path.join(app, example), { recursive: true });
}
run('npx', ['tsc', '-p', '.'], { cwd: app });

// Two copies of query-core would give the bridge a different QueryClient class than the app's.
const coreCopies = execFileSync('npm', ['ls', '@tanstack/query-core', '--all', '--parseable'], {
  cwd: app,
  encoding: 'utf8',
  shell: process.platform === 'win32',
})
  .split(/\r?\n/)
  .filter((line) => line.trim() !== '');
const distinct = new Set(coreCopies);
if (distinct.size !== 1) {
  throw new Error(
    `Expected one @tanstack/query-core, found ${distinct.size}:\n${[...distinct].join('\n')}`,
  );
}
console.log('\n@tanstack/query-core: one copy, shared by the bridge, React and Vue');
run('node', ['--experimental-strip-types', '--no-warnings', 'smoke.ts'], { cwd: app });

// The CLI installed as a bin, and the conformance vectors reachable through the package exports.
run('npx', ['sinval', '--help'], { cwd: app });
run('npx', ['sinval-standalone', '--help'], { cwd: app });
writeFileSync(
  path.join(app, 'vectors.mjs'),
  [
    "import v from '@sinvaljs/core/conformance/scope-key-vectors.json' with { type: 'json' };",
    "if (v.vectors.length === 0) throw new Error('no vectors');",
    'console.log(`scope-key vectors: ${v.vectors.length}`);',
  ].join('\n') + '\n',
);
run('node', ['vectors.mjs'], { cwd: app });
rmSync(work, { recursive: true, force: true });
console.log(`\nAll ${packs.length} packages packed, linted and installed cleanly.`);
