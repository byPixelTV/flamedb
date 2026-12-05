const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { mkdtempSync, readdirSync, writeFileSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const consumer = mkdtempSync(path.join(tmpdir(), 'flamedb-package-'));
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run via npm run verify');

function node(args, cwd = consumer) {
  const result = spawnSync(process.execPath, args, { cwd, encoding: 'utf8' });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stdout + result.stderr);
  return result.stdout;
}

try {
  node([npm, 'pack', '--ignore-scripts', '--pack-destination', consumer], root);
  const archives = readdirSync(consumer).filter(name => name.endsWith('.tgz'));
  assert.equal(archives.length, 1, 'npm pack must produce one archive');
  writeFileSync(path.join(consumer, 'package.json'), '{}');
  node([npm, 'install', '--offline', '--ignore-scripts', '--no-audit', path.join(consumer, archives[0])]);
  node(['-e', 'const { FlameDB } = require("flamedb-typescript-sdk"); if (typeof FlameDB.prototype.topology !== "function") process.exit(1)']);
  node(['--input-type=module', '-e', 'import { FlameDB } from "flamedb-typescript-sdk"; if (typeof FlameDB.prototype.getGrouped !== "function") process.exit(1)']);
  writeFileSync(path.join(consumer, 'index.ts'), `import { FlameDB, type GroupedResult } from "flamedb-typescript-sdk";
declare const db: FlameDB;
const result: Promise<GroupedResult> = db.getGrouped("game:tps", ["world"], { groupBy: "1m", aggregate: "AVG" });
void result;
`);
  node([path.join(root, 'node_modules/typescript/bin/tsc'), '--noEmit', '--strict', '--module', 'NodeNext', 'index.ts']);
  console.log('TYPESCRIPT_PACKAGE_VERIFIED');
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
