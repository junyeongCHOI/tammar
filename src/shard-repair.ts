import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import type { Engine } from './engine.js';
import { origin, share } from './shard-budget.js';

// Every script refuses a shard without a gate, so a copy stays invisible until its last call opens the gate.
// A lapsed copy starts again from an empty configuration.
const text = String.raw`
local call=redis.call
local G=KEYS[1]
local op,token=ARGV[1],ARGV[2]
local clock=call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
if op=='read' then
    return {now,call('HGETALL',G),call('HGETALL',KEYS[2]),call('ZRANGE',KEYS[3],0,-1,'WITHSCORES'),
        call('ZRANGE',KEYS[4],0,-1,'WITHSCORES')}
end
if call('HEXISTS',G,'#gate')==1 then return 1 end
local holder,expiry=string.match(call('HGET',G,'#repair') or '','^(.*)|(%d+)$')
if holder~=token then
    if (holder and tonumber(expiry)>now) or op=='put' or op=='open' then return 0 end
    if holder or op=='lock' then call('DEL',unpack(KEYS)) end
end
-- A no-op delete lets a full server take the copy back, as every edit does.
call('HDEL',G,'')
if op=='open' or op=='create' then
    call('HSET',G,unpack(ARGV,3))
    call('HDEL',G,'#repair')
    return 1
end
call('HSET',G,'#repair',token..'|'..now+5000)
if op=='put' then call(ARGV[4],KEYS[tonumber(ARGV[3])],unpack(ARGV,5)) end
return 2
`;
export const repairScript = { text, sha: createHash('sha1').update(text).digest('hex') };

type Revision = NonNullable<Awaited<ReturnType<Engine['revision']>>>;

// These fields let the copy continue the donor's unfinished revision.
const revision = ['#gate', '#done', '#applied', '#reply', '#snapshot'];
const shared = /^(?:[^#]|#(?:publishEpoch|policy|fair|retention:)|$)/;

/** Give every lost shard the configuration of a surviving shard. A namespace without any starts empty. */
export async function repairShards(nodes: Engine[], revisions: (Revision | undefined)[], layout: string, rotate: boolean) {
  const donor = revisions.findIndex(row => row);
  const primary: string[] = [];
  if (donor > 0) {
    // The primary's request went with it. Its peers can close the edit if all or none of them applied it.
    const alive = revisions.filter(row => row) as Revision[];
    const rev = Math.max(...alive.map(row => row.latest));
    if (new Set(alive.map(row => row.applied === rev)).size > 1)
      throw new Error('Shard revisions diverged. Restore a consistent snapshot.');
    await Promise.all(nodes.map(async (node, index) => {
      const row = revisions[index];
      if (!row || (row.active && Number(row.done) === rev)) return;
      await node.run('m:hold', { rev: String(rev) });
      await node.run('m:release', { rev: String(rev) });
    }));
    // Skip tickets that a transfer interrupted by the loss may still use.
    primary.push('#seq', String(rev), '#transferSeq', String(Math.max(...alive.map(row => row.ticket)) + 1000));
  }
  await Promise.all(nodes.map(async (node, index) => {
    if (revisions[index]) return;
    const token = randomUUID();
    for (;;) {
      const reply = donor < 0 ? await node.configuration('create', token, '#gate', layout)
        : await copy(nodes[donor], node, donor, index, nodes.length, rotate, token, layout, index ? [] : primary);
      if (reply === 1) return;
      await wait(50);
    }
  }));
}

async function copy(source: Engine, target: Engine, from: number, to: number, size: number, rotate: boolean,
  token: string, layout: string, extra: string[]) {
  const locked = await target.configuration('lock', token);
  if (locked !== 2) return locked;
  const [now, groups, subscriptions, members, timers]: [number, ...Buffer[][]] = await source.configuration('read', token);
  const names = new Map<string, Buffer>();
  for (let i = 0; i < subscriptions.length; i += 2)
    if (subscriptions[i].toString('latin1', 0, 2) === 'n:') names.set(subscriptions[i + 1].toString(), subscriptions[i]);
  const policy = (raw: Buffer, name: Buffer | undefined) => {
    const q = JSON.parse(raw.toString());
    // The lost shard may have spent its share of this window. Leave it nothing until it borrows or a new window starts.
    delete q.exhausted;
    delete q.growth;
    delete q.jointMax;
    if (q.used !== undefined) q.used = '0';
    if (q.capacity) {
      q.start = now - now % (q.seconds * 1000);
      q.credit = '0';
    }
    if (q.fairBase !== undefined) q.fairShard = (q.fairShard + to - from + size) % size;
    else if (q.capacity) q.slice = String(share(BigInt(q.capacity), size, to, rotate && name ? origin(name, size) : 0));
    return Buffer.from(JSON.stringify(q));
  };
  const state = new Map<string, string | Buffer>();
  const rows: Buffer[] = [];
  for (let i = 0; i < groups.length; i += 2) {
    const field = groups[i].toString('latin1');
    if (revision.includes(field)) state.set(field, groups[i + 1]);
    else if (shared.test(field)) rows.push(groups[i], field[0] === 'q' ? policy(groups[i + 1], groups[i]) : groups[i + 1]);
  }
  for (let i = 0; i < subscriptions.length; i += 2)
    if (subscriptions[i].toString('latin1', 0, 2) === 'g:')
      subscriptions[i + 1] = policy(subscriptions[i + 1], names.get(subscriptions[i].toString('latin1', 2)));
  // The server returns a member before its score. ZADD takes the score first.
  for (const pairs of [members, timers])
    for (let i = 0; i < pairs.length; i += 2) [pairs[i], pairs[i + 1]] = [pairs[i + 1], pairs[i]];
  for (const [key, command, values] of [
    ['1', 'HSET', rows], ['2', 'HSET', subscriptions], ['3', 'ZADD', members], ['4', 'ZADD', timers],
  ] as const) {
    for (let i = 0; i < values.length; i += 1000) {
      const reply = await target.configuration('put', token, key, command, ...values.slice(i, i + 1000));
      if (reply !== 2) return reply;
    }
  }
  // Peers can finish a revision that they all applied without another release here, so open the copy at once.
  // Gate zero only fences a payment, and the copy starts without credit.
  const gate = String(state.get('#gate')), done = String(state.get('#done') ?? '0');
  if (gate === '0') state.set('#gate', layout);
  else if (gate !== layout && gate === String(state.get('#applied'))) state.set('#gate', layout).set('#done', gate);
  // Start again if the donor moved on during the copy.
  const current = await source.revision();
  if (current?.done !== done || current.active !== (gate === layout)) return 0;
  return target.configuration('open', token, ...extra, ...[...state].flat());
}
