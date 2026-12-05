import { afterAll, beforeAll, expect, test } from 'bun:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FlameDB } from '../../pkg/typescript/src/index';

const metric = 'smp:visits';
const neighbor = 'smp:visits:extra';
const stamp = 1_779_124_772_000_000_345n;
let directory: string;
let dashboard: ReturnType<typeof Bun.spawn>;
let flamedb: ReturnType<typeof Bun.spawn>;
let client: FlameDB;
let origin: string;
let dbPort: number;

async function unusedPort() {
  const listener = createServer();
  await new Promise<void>((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  if (!address || typeof address === 'string') throw new Error('No test port');
  await new Promise<void>((resolve) => listener.close(() => resolve()));
  return address.port;
}

async function eventually(check: () => Promise<unknown>) {
  let last: unknown;
  for (let i = 0; i < 80; i++) {
    try { return await check(); } catch (error) { last = error; }
    await Bun.sleep(125);
  }
  throw last;
}

beforeAll(async () => {
  const binary = process.env.FLAMEDB_TEST_BINARY;
  if (!binary) throw new Error('Set FLAMEDB_TEST_BINARY to a FlameDB binary.');
  directory = await mkdtemp(join(tmpdir(), 'flamedb-dashboard-'));
  dbPort = await unusedPort();
  const webPort = await unusedPort();
  const config = join(directory, 'config.yml');
  await writeFile(config, JSON.stringify({
    server: { host: '127.0.0.1', port: dbPort, data_path: join(directory, 'db') },
    auth: { enabled: true, internal_key: 'internal-test-key', keys: [
      { name: 'Viewer', key: 'read-test-key', permissions: ['read'] },
      { name: 'Operator', key: 'write-test-key', permissions: ['read', 'write'] }
    ] },
    cluster: { enabled: false }
  }));
  flamedb = Bun.spawn([binary, config], { stdout: 'ignore', stderr: 'inherit' });
  client = new FlameDB({ host: '127.0.0.1', port: dbPort, apiKey: 'write-test-key', timeout: 500 });
  await eventually(() => client.authInfo());
  origin = `http://127.0.0.1:${webPort}`;
  dashboard = Bun.spawn([process.execPath, 'build/index.js'], {
    env: { ...process.env, FLAMEDB_HOST: '127.0.0.1', FLAMEDB_PORT: String(dbPort), FLAMEDB_TLS: 'false',
      HOST: '127.0.0.1', PORT: String(webPort), ORIGIN: origin },
    stdout: 'ignore',
    stderr: 'inherit'
  });
  await eventually(() => fetch(origin));
}, 25_000);

afterAll(async () => {
  client?.disconnect();
  dashboard?.kill();
  flamedb?.kill();
  await Promise.all([flamedb?.exited, dashboard?.exited]);
  if (directory) await rm(directory, { force: true, recursive: true });
});

function post(action: string, fields: Record<string, string>, cookie = '', requestOrigin = origin) {
  return fetch(`${origin}/?/${action}`, {
    method: 'POST',
    headers: { origin: requestOrigin, cookie, accept: 'text/html' },
    body: new URLSearchParams(fields),
    redirect: 'manual'
  });
}

async function login(apiKey: string) {
  const response = await post('login', { apiKey });
  expect(response.status).toBe(303);
  const cookie = response.headers.get('set-cookie')!;
  expect(cookie).toContain('HttpOnly');
  expect(cookie.toLowerCase()).toContain('samesite=strict');
  expect(cookie).not.toContain(apiKey);
  return cookie.split(';')[0];
}

async function get(path: string, cookie: string) {
  const response = await fetch(origin + path, { headers: { cookie } });
  expect(response.ok).toBe(true);
  expect(response.headers.get('cache-control')).toContain('no-store');
  return await response.text();
}

async function action(name: string, fields: Record<string, string>, cookie: string) {
  const response = await fetch(`${origin}/?/${name}`, {
    method: 'POST',
    headers: { origin, cookie, 'x-sveltekit-action': 'true', accept: 'application/json' },
    body: new URLSearchParams(fields)
  });
  return await response.json() as { type: string; status: number; data?: string };
}

test('real Bun dashboard enforces API key roles and manages events, boards and metric resets', async () => {
  expect(await get('/', '')).toContain('Connect to FlameDB');
  expect((await post('login', { apiKey: 'incorrect' })).status).toBe(401);
  expect((await post('login', { apiKey: 'internal-test-key' })).status).toBe(401);

  await client.write(metric, 5, { timestampNs: stamp, tags: { player: 'Alex' }, leaderboardEntity: 'Alex', leaderboardEntities: { season: 'Alex' } });
  await client.write(metric, 8, { timestampNs: stamp + 1n, tags: { player: 'Alex' } });
  await client.write(neighbor, 1, { tags: { player: 'Alex' }, leaderboardEntities: { season: 'Neighbor' } });
  const viewer = await login('read-test-key');
  const operator = await login('write-test-key');
  const viewerPage = await get(`/?metric=${metric}`, viewer);
  expect(viewerPage).toContain('Read only');
  expect(viewerPage).toContain('Alex');
  expect(viewerPage).not.toContain('Reset metric');
  expect((await post('addEvent', { metric, value: '10' }, viewer)).status).toBe(403);
  expect((await post('preview', { metric, scope: 'metric' }, viewer)).status).toBe(403);
  expect((await post('addEvent', { metric, value: '10' }, operator, 'https://other.invalid')).status).toBe(403);
  const reader = new FlameDB({ host: '127.0.0.1', port: dbPort, apiKey: 'read-test-key' });
  try {
    await expect(reader.delete(metric, { resetMetric: true })).rejects.toThrow('write required');
  } finally { reader.disconnect(); }

  expect((await action('editEvent', { metric, timestamp: String(stamp), value: '17' }, operator)).type).toBe('success');
  let rows = (await client.get(metric, { where: { player: 'Alex' } })).events!;
  expect(rows.map((item) => item.value)).toEqual([8, 17]);
  expect(rows[1].timestampNs).toBe(stamp);
  expect(await client.getScore(metric, 'Alex')).toBe(5);

  expect((await action('deleteEvent', { metric, timestamp: String(stamp) }, operator)).type).toBe('success');
  rows = (await client.get(metric, { where: { player: 'Alex' } })).events!;
  expect(rows.map((item) => item.timestampNs)).toEqual([stamp + 1n]);
  expect((await action('addEvent', { metric, value: '7', tags: 'player=Sam\nregion=eu' }, operator)).type).toBe('success');
  expect((await action('setScore', { metric, board: 'season', entity: 'Sam', value: '-3' }, operator)).type).toBe('success');
  expect(await get(`/?metric=${metric}&view=leaderboard&board=season`, operator)).toContain('Sam');
  expect((await action('deleteScore', { metric, board: 'season', entity: 'Sam' }, operator)).type).toBe('success');
  expect(await client.getScore(metric, 'Sam', { board: 'season' })).toBe(null);

  const emptyFilter = await action('preview', { metric, scope: 'events' }, operator);
  expect(emptyFilter.status).toBe(400);
  const filtered = await post('preview', { metric, scope: 'events', tag: 'player', match: 'Sam' }, operator);
  const filteredPage = await filtered.text();
  expect(filteredPage).toContain('1 events · 0 leaderboard entries');
  const filterToken = /name="token" value="([a-f0-9-]+)"/.exec(filteredPage)?.[1];
  expect(filterToken).toBeTruthy();
  expect((await action('confirm', { token: filterToken!, confirmation: metric }, operator)).type).toBe('success');
  expect((await client.get(metric, { where: { player: 'Sam' } })).events ?? []).toEqual([]);

  const preview = await post('preview', { metric, scope: 'metric' }, operator);
  const previewPage = await preview.text();
  expect(previewPage).toContain('1 events · 2 leaderboard entries');
  expect((await client.get(metric)).events?.length).toBe(1);
  const token = /name="token" value="([a-f0-9-]+)"/.exec(previewPage)?.[1];
  expect(token).toBeTruthy();
  expect((await action('confirm', { token: token!, confirmation: neighbor }, operator)).status).toBe(400);
  expect((await action('confirm', { token: token!, confirmation: metric }, operator)).type).toBe('success');
  expect((await action('confirm', { token: token!, confirmation: metric }, operator)).status).toBe(400);
  expect(await client.listMetrics()).toEqual([neighbor]);
  expect(await client.listBoards(metric)).toEqual([]);
  expect(await client.listBoards(neighbor)).toEqual(['season']);
  expect(await client.getScore(neighbor, 'Neighbor', { board: 'season' })).toBe(1);
  expect((await client.get(neighbor, { where: { player: 'Alex' } })).events).toHaveLength(1);
  expect(await client.getScore(metric, 'Alex')).toBe(null);
  expect(await client.getScore(metric, 'Alex', { board: 'season' })).toBe(null);
  expect((await post('logout', {}, operator)).status).toBe(303);
  expect(await get('/', operator)).toContain('Connect to FlameDB');
}, 25_000);
