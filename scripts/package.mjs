import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run this check with npm run test:package');
const dir = await mkdtemp(join(tmpdir(), 'ducklake-consumer-'));
const node = (args, cwd = dir) => execFileSync(process.execPath, args, { cwd, encoding: 'utf8' });

try {
  const [pkg] = JSON.parse(node([npm, 'pack', '--ignore-scripts', '--json', '--pack-destination', dir], root));
  const paths = new Set(pkg.files.map(file => file.path));
  for (const path of ['dist/index.js', 'dist/index.d.ts', 'examples/orders.ts', 'README.md', 'LICENSE']) {
    assert.ok(paths.has(path), `Missing ${path} in ${pkg.filename}`);
  }

  await writeFile(join(dir, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  node([npm, 'install', '--ignore-scripts', '--prefer-offline', '--no-audit', '--no-fund', './' + pkg.filename]);
  const example = join(dir, 'node_modules', pkg.name, 'examples', 'orders.ts');
  // Compile the shipped example as both an ESM import and a CommonJS require.
  await copyFile(example, join(dir, 'orders.ts'));
  await copyFile(example, join(dir, 'orders.cts'));
  node([
    join(root, 'node_modules', 'typescript', 'bin', 'tsc'),
    '--strict', '--target', 'es2023', '--module', 'nodenext',
    '--typeRoots', join(root, 'node_modules', '@types'), '--types', 'node',
    'orders.ts', 'orders.cts',
  ]);
  for (const entry of ['orders.js', 'orders.cjs']) {
    assert.deepEqual(JSON.parse(node([entry])), {
      original: [{ id: 1, city: 'Oslo' }, { id: 2, city: 'Paris' }],
      current: [{ id: 2, city: 'Paris' }],
    });
  }
  console.log(`${pkg.filename} passed strict TypeScript, ESM and CommonJS checks.`);
} finally {
  await rm(dir, { recursive: true, force: true });
}
