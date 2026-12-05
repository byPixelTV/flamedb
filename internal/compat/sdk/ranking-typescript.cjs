const assert = require('node:assert/strict');
const { FlameDB } = require(process.argv[2]);
async function main() {
  const address = new URL(`tcp://${process.argv[3]}`);
  const metric = process.argv[4]+'.ts';
  const db = new FlameDB({host:address.hostname,port:Number(address.port),apiKey:'compat-key',timeout:10000});
  try {
    for (const entity of ['b','a','zero']) await db.write(metric,entity === 'zero' ? 0 : 5,{leaderboardEntity:entity,leaderboardEntities:{team:entity},tags:{player:entity},timestampNs:1704067200000000001n+BigInt(entity.charCodeAt(0))});
    assert.equal(await db.getRank(metric,'b'),2); assert.equal(await db.getScore(metric,'zero'),0);
    assert.equal(await db.getRank(metric,'missing'),null); assert.equal(await db.getScore(metric,'missing'),null);
    assert.deepEqual(await db.getAroundEntity(metric,'b',1),[{entity_id:'a',score:5,rank:1},{entity_id:'b',score:5,rank:2},{entity_id:'zero',score:0,rank:3}]);
    assert.equal(await db.getLeaderboardCount(metric,{board:'team',limit:1,offset:2}),3);
    const window = {from:new Date('2024-01-01'),to:new Date('2024-01-02'),entityTag:'player'};
    assert.equal(await db.getRank(metric,'b',window),2); assert.equal(await db.getLeaderboardCount(metric,window),3);
    assert.deepEqual(await db.getAroundEntity(metric,'missing',0,window),[]);
    assert.equal((await db.topology()).replication_factor, 1);
    assert.equal((await db.execute(`GET ${metric} COUNT`)).aggregate.count, 3);
    assert.equal((await db.get(metric, { aggregate: 'SUM' })).aggregate.value, 10);
    const from = new Date('2024-01-01T00:00:00.000Z');
    const to = new Date('2024-01-01T00:01:00.000Z');
    const grouped = await db.getGrouped(metric, ['player'], { groupBy: '1m', from, to, aggregate: 'COUNT' });
    assert.equal(grouped.series.length, 3);
    assert.ok(grouped.series.every(group => group.points.length === 1 && group.points[0].value === 1));
    assert.equal((await db.getGrouped(metric, ['player'], { last: true })).latest.length, 3);
    assert.equal((await db.leaderboard(metric, window)).length, 3);
    assert.equal((await db.groupLeaderboard(metric, [{ name: 'team', members: ['a', 'b'] }], window))[0].score, 10);
    await db.set(metric, 12, { leaderboardEntities: { team: 'named' } });
    assert.equal(await db.getScore(metric, 'named', { board: 'team' }), 12);
    assert.equal((await db.delete(metric, { leaderboardEntities: { team: 'named' }, dryRun: true })).leaderboard_entries, 1);
    assert.equal((await db.delete(metric, { leaderboardEntities: { team: 'named' } })).leaderboard_entries, 1);
    assert.equal(await db.getScore(metric, 'named', { board: 'team' }), null);
    console.log('RANKING_TYPESCRIPT_SDK_OK');
  } finally { db.disconnect(); }
}
main().catch(error=>{console.error(error);process.exitCode=1;});
