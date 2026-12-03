// The publishable packages, in dependency order, and a helper that packs them with pnpm
// (pnpm rewrites `workspace:*` to the real version; npm would publish it verbatim).
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import path from 'node:path';

export const root = path.resolve(import.meta.dirname, '..');

export const PUBLISHED = [
  'core',
  'pg',
  'client',
  'server',
  'broker-redis',
  'fastify',
  'tanstack-query',
  'react-query',
  'vue-query',
  'standalone',
  'rtk-query',
  'swr',
];

export function readManifest(dir) {
  return JSON.parse(readFileSync(path.join(root, 'packages', dir, 'package.json'), 'utf8'));
}

export function checkPackageList() {
  const publishable = readdirSync(path.join(root, 'packages')).filter(
    (dir) => readManifest(dir).private !== true,
  );
  const missing = publishable.filter((dir) => !PUBLISHED.includes(dir));
  const extra = PUBLISHED.filter((dir) => !publishable.includes(dir));
  if (missing.length > 0 || extra.length > 0) {
    throw new Error(
      `scripts/packages.mjs is out of date: not listed ${JSON.stringify(missing)}, private or missing ${JSON.stringify(extra)}`,
    );
  }
}

export function run(cmd, args, options = {}) {
  return execFileSync(cmd, args, {
    stdio: 'inherit',
    shell: process.platform === 'win32',
    ...options,
  });
}

/** Packs every published package into `outDir` and returns `{ dir, name, version, tarball }[]`. */
export function packAll(outDir) {
  checkPackageList();
  rmSync(outDir, { recursive: true, force: true });
  mkdirSync(outDir, { recursive: true });
  return PUBLISHED.map((dir) => {
    const { name, version } = readManifest(dir);
    run('pnpm', ['pack', '--pack-destination', outDir], {
      cwd: path.join(root, 'packages', dir),
      stdio: ['ignore', 'ignore', 'inherit'],
    });
    const tarball = path.join(outDir, `${name.replace('@', '').replace('/', '-')}-${version}.tgz`);
    return { dir, name, version, tarball };
  });
}
