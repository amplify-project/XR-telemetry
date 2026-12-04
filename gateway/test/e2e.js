'use strict';
// End-to-end: gateway + a real Redis, no headset.
//
//   npm test                         # starts a throwaway Redis in Docker (port 16379)
//   REDIS_URL=redis://host:6379 npm test   # or use one you have (keys under xrtest:*)
//
// Checks the spec, not the implementation: what lands in Redis, and what a
// WebSocket consumer and a plain Redis subscriber see — including a producer
// that writes to Redis itself the way Physiological-Signals does.

const { execSync } = require('child_process');
const Redis = require('ioredis');
const { WebSocket } = require('ws');
const { createGateway } = require('../src/gateway');
const { createArchiver } = require('../src/archiver');

const NS = 'xrtest';
const IN = 'in-secret', OUT = 'out-secret';
let failed = false, container = null, gw, ar, redis;

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const ok = (m) => console.log('  ✓ ' + m);
const fail = (m) => { console.error('  ✗ ' + m); failed = true; };
const check = (cond, m, detail) => (cond ? ok(m) : fail(m + (detail !== undefined ? ': ' + JSON.stringify(detail) : '')));

async function startRedis() {
  if (process.env.REDIS_URL) return process.env.REDIS_URL;
  container = 'xrtel-test-redis';
  execSync(`docker rm -f ${container} >/dev/null 2>&1 || true; docker run -d --rm --name ${container} -p 16379:6379 redis:7-alpine >/dev/null`);
  const url = 'redis://127.0.0.1:16379';
  const r = new Redis(url, { lazyConnect: true, retryStrategy: () => 200 });
  for (let i = 0; i < 50; i++) { try { await r.connect(); await r.ping(); break; } catch { await wait(200); } }
  r.disconnect();
  return url;
}

function status(url) {
  return new Promise((res) => {
    const ws = new WebSocket(url);
    ws.on('open', () => { ws.close(); res(101); });
    ws.on('unexpected-response', (_q, r) => res(r.statusCode));
    ws.on('error', () => res(-1));
  });
}

// A WebSocket client that answers clock probes with a deliberately skewed clock.
function client(url, skewMs = 0) {
  return new Promise((res, rej) => {
    const ws = new WebSocket(url);
    ws.events = [];
    ws.now = () => Date.now() - skewMs;
    ws.on('message', (raw) => {
      const m = JSON.parse(raw);
      if (m.ping !== undefined) return ws.send(JSON.stringify({ pong: m.ping, c: ws.now() }));
      ws.events.push(m);
    });
    ws.on('open', () => res(ws));
    ws.on('error', rej);
  });
}

(async () => {
  const redisUrl = await startRedis();
  redis = new Redis(redisUrl);
  const stale = await redis.keys(`${NS}:*`);
  if (stale.length) await redis.del(...stale);

  ar = createArchiver({ redisUrl, namespace: NS, dbPath: ':memory:', port: 0, scanMs: 200, log: false });
  await ar.ready;
  gw = createGateway({ redisUrl, namespace: NS, port: 0, ingestToken: IN, consumeToken: OUT, log: false,
                       archiverUrl: `http://127.0.0.1:${ar.server.address().port}` });
  await gw.ready;
  await wait(200);                                       // psubscribe settles
  const B = `ws://127.0.0.1:${gw.server.address().port}`;

  // ── auth ──
  check(await status(`${B}/ingest`) === 401, 'ingest without token → 401');
  check(await status(`${B}/consume?token=${IN}`) === 401, 'consume with the ingest token → 401');
  check(await status(`${B}/ingest?token=${IN}&session=a%2Fb`) === 400, 'bad session name → 400');

  // A plain Redis subscriber, standing in for a Python or Unity consumer.
  const rawSub = new Redis(redisUrl);
  const rawSeen = [];
  await rawSub.psubscribe(`${NS}:device:*:*`);
  rawSub.on('pmessage', (_p, ch, msg) => rawSeen.push({ ch, msg: JSON.parse(msg) }));

  const consAll = await client(`${B}/consume?token=${OUT}`);
  const consA = await client(`${B}/consume?token=${OUT}&session=rehearsal-a`);
  const consPose = await client(`${B}/consume?token=${OUT}&signals=pose`);
  const consOld = await client(`${B}/consume?token=${OUT}&format=legacy`);
  await wait(100);

  // ── spec producer, clock 5 h off ──
  const SKEW = 5 * 3600 * 1000;
  const quest = await client(`${B}/ingest?token=${IN}&session=rehearsal-a`, SKEW);
  quest.send(JSON.stringify({ hello: 'quest-07', meta: { kind: 'xr', platform: 'quest3', frame: 'room', participant: 'p12', role: 'xr' } }));
  await wait(150);                                       // first clock exchange
  const sentAt = Date.now();
  quest.send(JSON.stringify({ s: 'pose', b: [
    { t: quest.now(), w: quest.now() + SKEW, px: 1, py: 1.6, pz: -2, qx: 0, qy: 0, qz: 0, qw: 1, gx: 0, gy: 0, gz: -1, gaze_src: 'head' },
  ] }));
  quest.send(JSON.stringify({ s: 'event', b: [{ t: quest.now(), w: Date.now(), name: 'pinch', value: 'SAX' }] }));
  await wait(200);

  const [[, f]] = await redis.xrange(`${NS}:device:quest-07:pose`, '-', '+');
  const row = {}; for (let i = 0; i < f.length; i += 2) row[f[i]] = f[i + 1];
  check(row.device === 'quest-07' && row.px === '1' && row.qw === '1' && row.frame === 'room', 'pose landed in the Redis stream, flat', row);
  check(row.session === 'rehearsal-a' && row.participant === 'p12', 'stream row carries session and participant', row);
  const srvMs = +row.srv_ts * 1000;
  check(Math.abs(srvMs - sentAt) < 50, `srv_ts undoes a 5 h clock skew (off by ${Math.round(srvMs - sentAt)} ms, ±${row.srv_err_ms} ms)`);
  check(!!rawSeen.find((e) => e.ch === `${NS}:device:quest-07:pose` && e.msg.px === 1), 'a plain Redis subscriber got the pose (PUBLISH)');
  check((await redis.hget(`${NS}:device:quest-07:meta`, 'platform')) === 'quest3', 'device meta registered');
  check((await redis.hget(`${NS}:participant:p12`, 'xr')) === 'quest-07' &&
        (await redis.get(`${NS}:device:quest-07:participant`)) === 'p12', 'participant mapping written both ways');
  check((await redis.ttl(`${NS}:device:quest-07:alive`)) > 0, 'presence key alive with a TTL');

  // ── a producer that writes to Redis itself, as Physiological-Signals does ──
  const physio = { device: 'MD-V5-0000334', timestamp: Date.now() / 1000, hr: 72.5, eda_z: 0.4, calibrating: false, quality: { hr: 'ok' } };
  await redis.publish(`${NS}:device:MD-V5-0000334:physio_metrics`, JSON.stringify(physio));
  await redis.xadd(`${NS}:device:MD-V5-0000334:physio_metrics`, 'MAXLEN', '~', 20000, '*', 'device', physio.device, 'timestamp', physio.timestamp, 'hr', 72.5);
  await wait(150);

  const got = (c, sig, dev) => c.events.find((e) => e.type === 'sample' && e.signal === sig && e.device === dev);
  check(!!got(consAll, 'pose', 'quest-07'), 'WS consumer got the headset pose');
  check(got(consAll, 'physio_metrics', 'MD-V5-0000334')?.hr === 72.5, 'WS consumer got the direct-to-Redis physio sample');
  check(!!got(consAll, 'event', 'quest-07'), 'WS consumer got the event signal');
  check(!!got(consPose, 'pose', 'quest-07') && !got(consPose, 'physio_metrics', 'MD-V5-0000334') && !got(consPose, 'event', 'quest-07'),
        'signals=pose filters to poses only');

  // ── sessions ──
  const other = await client(`${B}/ingest?token=${IN}&session=rehearsal-b`);
  other.send(JSON.stringify({ hello: 'quest-99', meta: { kind: 'xr' } }));
  other.send(JSON.stringify({ s: 'pose', b: [{ t: 1, w: Date.now(), px: 0, py: 1.6, pz: 0, qx: 0, qy: 0, qz: 0, qw: 1 }] }));
  await wait(150);
  check(!got(consA, 'pose', 'quest-99') && !!got(consA, 'pose', 'quest-07'), 'session A consumer does not see session B');
  check(!!got(consA, 'physio_metrics', 'MD-V5-0000334'), 'samples without a session reach every session (spec §8)');

  // ── the Livestreamed player's original format, unchanged ──
  const player = await client(`${B}/ingest?token=${IN}`);
  player.send(JSON.stringify({ hello: 'lip-player', meta: { mode: 'vr', frame: 'local-floor', rec: 'take-1' } }));
  player.send(JSON.stringify({ b: [{ t: 1, w: Date.now(), mt: 12.5, p: [0, 1.6, 0], q: [0, 0, 0, 1], z: 0.3, f: 2 }] }));
  await wait(150);
  const lp = got(consAll, 'pose', 'lip-player');
  check(lp && lp.py === 1.6 && lp.qw === 1 && lp.gz === -1 && lp.gaze_src === 'head' && lp.media_t === 12.5 && lp.z === 0.3 && lp.f === 2 && lp.rec === 'take-1',
        'legacy player batch mapped to a spec pose (gaze derived, z/f/rec kept)', lp);

  const up = consOld.events.find((e) => e.type === 'update' && e.id === 'lip-player');
  check(up && up.p.join() === '0,1.6,0' && up.q.join() === '0,0,0,1' && up.gaze.join() === '0,0,-1' && up.mt === 12.5 && up.z === 0.3 && up.f === 2 &&
        up.rec === 'take-1' && consOld.events.every((e) => e.type !== 'sample'), 'format=legacy gives a relay consumer its old update messages, poses only', up);

  // ── hand / controller poses (h) ride on the pose, flattened ──
  const hp = await client(`${B}/ingest?token=${IN}`);
  hp.send(JSON.stringify({ hello: 'lip-hands', meta: { mode: 'vr', frame: 'local-floor', input: 'controller' } }));
  hp.send(JSON.stringify({ b: [{ t: 1, w: Date.now(), mt: 1, p: [0, 1.6, 0], q: [0, 0, 0, 1], z: 0, f: -1,
                                 h: { l: [0.1, 1, -0.3, 0, 0, 0, 1], r: [-0.2, 1.1, -0.4, 0, 0.7071, 0, 0.7071] } }] }));
  hp.send(JSON.stringify({ b: [{ t: 2, w: Date.now(), mt: 2, p: [0, 1.6, 0], q: [0, 0, 0, 1], z: 0, f: -1, h: { l: [0.3, 1, -0.3, 0, 0, 0, 1] } }] }));
  await wait(150);
  const hs = consAll.events.filter((e) => e.type === 'sample' && e.signal === 'pose' && e.device === 'lip-hands');
  const h1 = hs[0], h2 = hs[1];
  check(h1 && h1.lx === 0.1 && h1.lqw === 1 && h1.rx === -0.2 && h1.rqy === 0.7071 && h1.input === 'controller',
        'h is flattened to lx…lqw / rx…rqw on the pose (and the hello input kept)', h1);
  check(h2 && h2.lx === 0.3 && h2.rx === undefined, 'a side that is not tracked is simply absent', h2);
  const hu = consOld.events.filter((e) => e.type === 'update' && e.id === 'lip-hands')[0];
  check(hu && hu.h && hu.h.l.join() === '0.1,1,-0.3,0,0,0,1' && hu.h.r.join() === '-0.2,1.1,-0.4,0,0.7071,0,0.7071',
        'format=legacy returns h again as {l, r}', hu);
  const nu = consOld.events.find((e) => e.type === 'update' && e.id === 'lip-player');
  check(nu && nu.h === null, 'and h is null for a pose without hands', nu);

  // ── the player's interaction events keep their extra fields (media_t, hand) ──
  hp.send(JSON.stringify({ s: 'event', b: [{ t: 5, w: Date.now(), media_t: 12.5, name: 'select', value: 'SAX', hand: 'right' }] }));
  await wait(150);
  const pe = consAll.events.find((e) => e.type === 'sample' && e.signal === 'event' && e.device === 'lip-hands');
  check(pe && pe.name === 'select' && pe.value === 'SAX' && pe.media_t === 12.5 && pe.hand === 'right',
        'player events keep name/value plus media_t and hand', pe);

  // ── snapshot for a late consumer ──
  const late = await client(`${B}/consume?token=${OUT}`);
  await wait(100);
  const snap = late.events.find((e) => e.type === 'snapshot');
  const ids = (snap?.samples || []).map((s) => `${s.device}/${s.signal}`).sort();
  check(ids.includes('quest-07/pose') && ids.includes('MD-V5-0000334/physio_metrics'), 'late consumer gets a snapshot of the latest samples', ids);

  // ── operator sessions, marks, archive, export ──
  const H = `http://127.0.0.1:${gw.server.address().port}`;
  const call = (method, p, body, token = OUT) => fetch(H + p, { method,
    headers: { ...(token ? { authorization: `Bearer ${token}` } : {}), ...(body ? { 'content-type': 'application/json' } : {}) },
    body: body ? JSON.stringify(body) : undefined });
  check((await call('GET', '/sessions', null, null)).status === 401 && (await call('POST', '/session/start', { id: 'x' }, IN)).status === 401,
        'API needs the consume token (not the ingest one)');
  const started = await (await call('POST', '/session/start', { id: 'pilot-x', meta: { note: 'two headsets' } })).json();
  check(started.current === 'pilot-x' && started.source === 'operator' && started.meta.note === 'two headsets' && !!started.meta.started,
        'operator starts a session when they choose', started);
  player.send(JSON.stringify({ b: [{ t: player.now(), w: Date.now(), mt: 13, p: [0.5, 1.6, 0], q: [0, 0, 0, 1] }] }));     // no session of its own
  const physio2 = { device: 'MD-V5-0000334', timestamp: Date.now() / 1000, hr: 80 };                         // nor this one
  await redis.xadd(`${NS}:device:MD-V5-0000334:physio_metrics`, '*', 'device', physio2.device, 'timestamp', physio2.timestamp, 'hr', 80);
  // A wearable whose PC clock runs 2.5 s ahead, writing straight to Redis.
  for (let i = 0; i < 5; i++) {
    await redis.xadd(`${NS}:device:MD-SKEW:physio_metrics`, '*', 'device', 'MD-SKEW', 'timestamp', Date.now() / 1000 + 2.5, 'hr', 60 + i);
    await wait(40);
  }
  await wait(100);
  const mk = await call('POST', '/mark', { name: 'song-2', value: 'SAX' });
  check(mk.status === 200, 'mark accepted');
  await wait(1500);                                      // archiver: discover + read
  const list = await (await call('GET', '/sessions')).json();
  const px = list.sessions.find((x) => x.session === 'pilot-x');
  check(list.current === 'pilot-x' && px && px.devices.includes('lip-player') && px.devices.includes('MD-V5-0000334'),
        'archived: headset and direct-to-Redis wearable both filed under the operator session', px);
  check(!!list.sessions.find((x) => x.session === 'rehearsal-a'), 'archived: a session named by the producer is kept apart');
  const detail = await (await call('GET', '/sessions/pilot-x')).json();
  check(detail.marks.map((m) => m.name).join() === 'session_start,song-2' && detail.meta?.note === 'two headsets',
        'session detail lists the marks and the note', detail.marks);
  const clocks = Object.fromEntries(detail.clocks.map((c) => [c.device, c]));
  check(clocks['MD-SKEW']?.status === 'off' && Math.abs(clocks['MD-SKEW'].offset_s + 2.5) < 0.1 &&
        clocks['MD-V5-0000334']?.status === 'ok' && clocks['lip-player']?.clock === 'reference',
        'clock check: a wearable 2.5 s ahead is flagged, an accurate one is ok, headsets are on the reference clock', detail.clocks);
  const skewRow = (await (await call('GET', '/sessions/pilot-x/export?format=ndjson&device=MD-SKEW')).text()).trim().split('\n').map(JSON.parse)[0];
  check(Math.abs(skewRow.t_ref - (skewRow.timestamp - 2.5)) < 0.1, 'export t_ref corrects that wearable onto the reference clock', skewRow);
  const csv = await (await call('GET', '/sessions/pilot-x/export?signal=pose')).text();
  const [head, ...rows] = csv.trim().split('\n');
  check(head.startsWith('t_ref,ts,signal,device,session') && head.includes('px') && head.includes('media_t') && rows.length === 3 && rows.some((r) => r.includes('lip-player')) && rows.some((r) => r.includes('lip-hands')) &&
        head.includes('lqw') && head.includes('rx'),
        'CSV export of one signal (hand columns included)', csv.slice(0, 300));
  const nd = (await (await call('GET', '/sessions/pilot-x/export?format=ndjson')).text()).trim().split('\n').map(JSON.parse);
  check(nd.some((r) => r.signal === 'physio_metrics' && r.hr === 80) && nd.some((r) => r.name === 'song-2'), 'NDJSON export of everything, numbers as numbers');
  check((await call('GET', '/sessions/nope/export')).status === 404, 'export of an unknown session → 404');
  await redis.set(`${NS}:engagement:session_id`, 'concert-folder');                 // Physiological-Signals' join key
  const stopped = await (await call('POST', '/session/stop')).json();
  check((await redis.get(`${NS}:engagement:session_id`)) === 'concert-folder', 'start/stop never touch engagement:session_id (owned by Physiological-Signals)');
  const now = await (await call('GET', '/session')).json();
  check(stopped.stopped === 'pilot-x' && !!stopped.stoppedMeta.ended && now.current === 'concert-folder' && now.source === 'engagement',
        'operator stops; the engagement PC\'s session shows through, marked as such', now);
  await redis.del(`${NS}:engagement:session_id`);

  // ── retention ──
  const day = 86400, old = Date.now() / 1000 - 40 * day;
  const fake = ar.db.prepare(`INSERT INTO samples (session, device, signal, ts, srv_ts, timestamp, stream_id, fields) VALUES (?, 'old-dev', 'pose', ?, ?, ?, ?, '{}')`);
  const fakeSum = ar.db.prepare(`INSERT INTO session_streams (session, device, signal, n, first_ts, last_ts) VALUES (?, 'old-dev', 'pose', 1, ?, ?)`);
  fake.run('ancient', old, old, old, '1-0'); fakeSum.run('ancient', old, old);
  fake.run('_none', old, old, old, '2-0');
  const listed = await (await call('GET', '/sessions')).json();
  check(listed.retention_days === 30 && listed.sessions.find((x) => x.session === 'pilot-x')?.expires_ts > Date.now() / 1000 + 29 * day,
        'sessions report when they will be deleted (30 days after the last sample)');
  const purged = await ar.purge();
  const after = (await (await call('GET', '/sessions')).json()).sessions.map((x) => x.session);
  check(purged.dropped.join() === 'ancient' && purged.trimmed === 1 && !after.includes('ancient') && after.includes('pilot-x') && after.includes('rehearsal-a'),
        'retention deletes a 40-day-old session and old samples outside sessions, keeps the rest', { purged, after });

  // ── operator console page ──
  const ui = await fetch(H + '/ui/');
  check(ui.status === 200 && (await ui.text()).includes('XR-telemetry') && (await fetch(H + '/', { redirect: 'manual' })).status === 302,
        'operator console served at /ui/ (and / redirects to it)');

  // ── leave ──
  quest.close();
  await wait(150);
  check(consAll.events.some((e) => e.type === 'leave' && e.device === 'quest-07'), 'consumers told when a producer leaves');
  check((await redis.exists(`${NS}:device:quest-07:alive`)) === 0, 'presence key removed on leave');

  const h = gw.health();
  check(h.ok && h.namespace === NS, 'health reports Redis ready', h);

  for (const ws of [consAll, consA, consPose, consOld, other, player, late]) ws.close();
  rawSub.disconnect();
  await finish();
})().catch(async (e) => { console.error(e); failed = true; await finish(); });

async function finish() {
  try { const k = await redis.keys(`${NS}:*`); if (k.length) await redis.del(...k); } catch {}
  try { redis.disconnect(); } catch {}
  try { await gw?.close(); } catch {}
  try { await ar?.close(); } catch {}
  if (container) execSync(`docker rm -f ${container} >/dev/null 2>&1 || true`);
  console.log(failed ? '\nE2E FAILED' : '\nE2E PASSED');
  process.exit(failed ? 1 : 0);
}
