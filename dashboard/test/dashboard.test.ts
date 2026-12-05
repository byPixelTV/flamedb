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
type TestKey = { name: string; key: string; permissions: string[] };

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

async function startDatabase(name: string, port: number, keys: TestKey[]) {
  const binary = process.env.FLAMEDB_TEST_BINARY;
  if (!binary) throw new Error('Set FLAMEDB_TEST_BINARY to a FlameDB binary.');
  const config = join(directory, `${name}.yml`);
  await writeFile(config, JSON.stringify({
    server: { host: '127.0.0.1', port, data_path: join(directory, name) },
    auth: { enabled: true, internal_key: 'internal-test-key', keys },
    cluster: { enabled: false }
  }));
  return Bun.spawn([binary, config], { stdout: 'ignore', stderr: 'inherit' });
}

beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), 'flamedb-dashboard-'));
  dbPort = await unusedPort();
  const webPort = await unusedPort();
  flamedb = await startDatabase('db', dbPort, [
    { name: 'Viewer', key: 'read-test-key', permissions: ['read'] },
    { name: 'Operator', key: 'write-test-key', permissions: ['read', 'write'] }
  ]);
  client = new FlameDB({ host: '127.0.0.1', port: dbPort, apiKey: 'write-test-key', timeout: 500 });
  await eventually(() => client.authInfo());
  origin = `http://127.0.0.1:${webPort}`;
  dashboard = Bun.spawn([process.execPath, 'build/index.js'], {
    env: { ...process.env, FLAMEDB_HOST: 'unused-login-default.invalid', FLAMEDB_PORT: '9876', FLAMEDB_TLS: 'true',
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

function loginFields(apiKey: string, port = dbPort) {
  return { apiKey, host: '127.0.0.1', port: String(port), tls: 'off' };
}

async function login(apiKey: string, port = dbPort) {
  const response = await post('login', loginFields(apiKey, port));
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
  expect((await post('login', loginFields('incorrect'))).status).toBe(401);
  expect((await post('login', loginFields('internal-test-key'))).status).toBe(401);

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
  expect(await client.getScore(metric, 'Alex')).toBe(null);
  expect(await client.getScore(metric, 'Alex', { board: 'season' })).toBe(null);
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
  expect(filteredPage).toContain('1 events · 0 leaderboard scores affected');
  const filterToken = /name="token" value="([a-f0-9-]+)"/.exec(filteredPage)?.[1];
  expect(filterToken).toBeTruthy();
  expect((await action('confirm', { token: filterToken!, confirmation: metric }, operator)).type).toBe('success');
  expect((await client.get(metric, { where: { player: 'Sam' } })).events ?? []).toEqual([]);

  const preview = await post('preview', { metric, scope: 'metric' }, operator);
  const previewPage = await preview.text();
  expect(previewPage).toContain('1 events · 0 leaderboard entries');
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

test('bulk reset matches whole metric names and only resets the confirmed preview targets', async () => {
  const kills = 'craftattack:kills';
  const deaths = 'craftattack:deaths';
  const scores = 'craftattack:season2';
  const keep = 'backup:craftattack:kills';
  const late = 'craftattack:late';
  await client.write(kills, 8, { leaderboardEntity: 'Alex' });
  await client.write(deaths, 1, { leaderboardEntities: { season: 'Sam' } });
  await client.set(scores, 3, 'Alex');
  await client.write(keep, 7);
  const operator = await login('write-test-key');
  const viewer = await login('read-test-key');
  expect(await get(`/?metric=${kills}`, viewer)).not.toContain('Bulk reset');
  expect((await action('previewBulk', { matchMode: 'glob', pattern: 'craftattack:*' }, viewer)).status).toBe(403);
  expect(await client.matchMetrics('craftattack:*')).toEqual([deaths, kills, scores]);
  expect(await client.matchMetrics('craftattack:season?', 'glob')).toEqual([scores]);
  expect(await client.matchMetrics('craftattack:(kills|deaths|season\\d+)', 'regex')).toEqual([deaths, kills, scores]);
  expect(await client.matchMetrics('kills', 'regex')).toEqual([]);
  await expect(client.matchMetrics('craftattack:.*)|backup(?:', 'regex')).rejects.toThrow('invalid metric pattern');
  expect((await action('previewBulk', { matchMode: 'regex', pattern: '[oops' }, operator)).status).toBe(400);

  const regex = await post('previewBulk', { matchMode: 'regex', pattern: 'craftattack:(kills|deaths)' }, operator);
  const regexPage = await regex.text();
  expect(regexPage).toContain('2 matching metrics');
  const preview = await post('previewBulk', { matchMode: 'glob', pattern: 'craftattack:*' }, operator);
  const html = await preview.text();
  const table = /<table aria-label="Metrics to reset">[\s\S]*?<\/table>/.exec(html)?.[0];
  expect(table).toContain(kills);
  expect(table).toContain(deaths);
  expect(table).toContain(scores);
  expect(table).not.toContain(keep);
  expect(html).toContain('2 events · 3 leaderboard entries');
  expect((await client.get(kills)).events).toHaveLength(1);
  const token = /name="token" value="([a-f0-9-]+)"/.exec(html)?.[1];
  expect(token).toBeTruthy();

  await client.write(late, 5);
  expect((await action('confirm', { token: token!, confirmation: '*' }, operator)).status).toBe(400);
  const confirmation = { token: token!, confirmation: 'craftattack:*' };
  expect((await action('confirm', confirmation, viewer)).status).toBe(403);
  const result = await post('confirm', confirmation, operator);
  expect(await result.text()).toContain('FlameDB confirmed 3 metric resets');
  expect(await client.matchMetrics('craftattack:*')).toEqual([late]);
  expect((await client.get(keep)).events).toHaveLength(1);
  expect((await client.get(late)).events).toHaveLength(1);
  expect((await client.get(deaths)).events ?? []).toEqual([]);
  expect(await client.getScore(kills, 'Alex')).toBe(null);
  expect(await client.getScore(deaths, 'Sam', { board: 'season' })).toBe(null);
  expect(await client.getScore(scores, 'Alex')).toBe(null);
  expect((await action('confirm', confirmation, operator)).status).toBe(400);
}, 25_000);

test('filtered dashboard deletion subtracts linked scores on every affected board', async () => {
  const metric = 'craftattack:linked';
  const results = await client.writeBatch([
    { metric, value: 4, options: { tags: { player: 'Alex', region: 'eu' }, leaderboardEntity: 'Alex', leaderboardEntities: { season: 'Clan' } } },
    { metric, value: 3, options: { tags: { player: 'Alex', region: 'us' }, leaderboardEntity: 'Alex', leaderboardEntities: { season: 'Clan' } } },
    { metric, value: 9, options: { tags: { player: 'Alex', region: 'eu' } } }
  ]);
  expect(results.accepted).toBe(3);
  const operator = await login('write-test-key');
  const response = await post('preview', {
    metric, scope: 'events', tag: 'region', match: 'eu', legacyEntityTag: 'player'
  }, operator);
  const html = await response.text();
  expect(html).toContain('2 events · 2 leaderboard scores affected');
  expect(await client.getScore(metric, 'Alex')).toBe(7);
  const token = /name="token" value="([a-f0-9-]+)"/.exec(html)?.[1];
  expect(token).toBeTruthy();
  const result = await post('confirm', { token: token!, confirmation: metric }, operator);
  expect(await result.text()).toContain('Deleted 2 events and adjusted 2 leaderboard scores.');
  expect(await client.getScore(metric, 'Alex')).toBe(3);
  expect(await client.getScore(metric, 'Clan', { board: 'season' })).toBe(3);
  expect((await client.get(metric)).events?.map((row) => row.value)).toEqual([3]);
}, 25_000);

test('one dashboard keeps independent connections and permissions for two FlameDB instances', async () => {
  expect(await get('/', '')).not.toContain('unused-login-default.invalid');
  expect((await post('login', { apiKey: 'write-test-key', tls: 'off' })).status).toBe(400);
  const missingTLS = await post('login', { ...loginFields('write-test-key'), tls: '' });
  expect(missingTLS.status).toBe(400);
  expect(await missingTLS.text()).toContain('Choose whether to use TLS');
  const wrongHost = await post('login', { ...loginFields('wrong-test-key'), host: 'http://127.0.0.1/path' });
  expect(wrongHost.status).toBe(400);
  const html = await wrongHost.text();
  expect(html).toContain('Enter a hostname or IP address.');
  expect(html).toContain('http://127.0.0.1/path');
  expect(html).not.toContain('wrong-test-key');
  expect((await post('login', loginFields('write-test-key', 65536))).status).toBe(400);

  const port = await unusedPort();
  const secondary = await startDatabase('second-db', port, [
    { name: 'Second Viewer', key: 'write-test-key', permissions: ['read'] },
    { name: 'Second Operator', key: 'second-write-test-key', permissions: ['read', 'write'] }
  ]);
  const second = new FlameDB({ host: '127.0.0.1', port, apiKey: 'second-write-test-key', timeout: 500 });
  try {
    await eventually(() => second.authInfo());
    await client.write('first:only', 11);
    await second.write('second:only', 22);
    const firstCookie = await login('write-test-key');
    const secondViewer = await login('write-test-key', port);
    const firstPage = await get('/', firstCookie);
    expect(firstPage).toContain(`127.0.0.1:${dbPort}`);
    expect(firstPage).toContain('Read / write');
    expect(firstPage).toContain('first:only');
    expect(firstPage).not.toContain('second:only');

    const secondPage = await get('/', secondViewer);
    expect(secondPage).toContain(`127.0.0.1:${port}`);
    expect(secondPage).toContain('Second Viewer');
    expect(secondPage).toContain('Read only');
    expect(secondPage).toContain('second:only');
    expect(secondPage).not.toContain('first:only');
    expect((await action('addEvent', { metric: 'second:only', value: '55' }, secondViewer)).status).toBe(403);

    const secondWriter = await login('second-write-test-key', port);
    expect((await action('addEvent', { metric: 'second:edited', value: '66' }, secondWriter)).type).toBe('success');
    expect((await second.get('second:edited')).events?.[0].value).toBe(66);
    expect(await client.get('second:edited')).toEqual({});
    expect((await post('logout', {}, secondWriter)).status).toBe(303);
    expect(await get('/', firstCookie)).toContain('first:only');
  } finally {
    second.disconnect();
    secondary.kill();
    await secondary.exited;
  }
}, 25_000);
