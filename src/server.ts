import { MontraSync } from './montra';
import { TraderSync } from './traders';
import http from 'http';
import zlib from 'zlib';
import { WebSocketServer, WebSocket } from 'ws';
import { Indexer, Pool, Trade } from './indexer';
import { Bar } from './candles';
import { PORT, TF, CHAIN_ID, EXPLORER, PULSE } from './config';
import { rpcStats, cuReport, rpcPhase } from './rpc';
import { Persist } from './persist';
import { TradeCache } from './tradecache';
import { ipfsCid, fetchIpfs } from './media';

const ix = new Indexer();
const montra = new MontraSync(ix);
const persist = new Persist(ix);
const cache = new TradeCache(ix, persist);
const traders = new TraderSync(ix, cache);
const FLUSH_MS = 200;

// ---------------- websocket hub ----------------
interface Client { ws: WebSocket; subs: Set<string>; alive: boolean; }
const clients = new Set<Client>();
const subIndex = new Map<string, Set<Client>>();
function sub(c: Client, ch: string) { if (c.subs.has(ch) || c.subs.size > 64) return false; c.subs.add(ch); let s = subIndex.get(ch); if (!s) subIndex.set(ch, s = new Set()); s.add(c); return true; }
function unsub(c: Client, ch: string) { c.subs.delete(ch); subIndex.get(ch)?.delete(c); }
function send(c: Client, msg: string) {
  if (c.ws.readyState !== WebSocket.OPEN) return;
  if (c.ws.bufferedAmount > 8 * 1024 * 1024) { c.ws.terminate(); return; } // slow consumer
  c.ws.send(msg);
}
function pub(ch: string, obj: any) { const s = subIndex.get(ch); if (!s || !s.size) return; const m = JSON.stringify(obj); for (const c of s) send(c, m); }

const barObj = (b: Bar, mult = 1) => ({ time: b[0], open: b[1] * mult, high: b[2] * mult, low: b[3] * mult, close: b[4] * mult, volume: b[5] });

// live 1s stream heartbeat: every second, subscribed candles:*:1s:* channels whose pool had no trade in the
// previous second get a forward-filled flat bar, so 1s charts advance continuously (a later trade in the same
// second simply overwrites the bar with the same time).
setInterval(() => {
  const t = Math.floor(Date.now() / 1000) - 1;
  for (const [ch, subs] of subIndex) {
    if (!subs.size || !ch.endsWith(':1s:usd') && !ch.endsWith(':1s:native')) continue;
    const [, id, , unit] = ch.split(':'); const p = ix.pools.get(id); if (!p?.ready || !p.candles) continue;
    const arr = unit === 'usd' ? p.candles.usd['1s'] : p.candles.nat['1s']; const last = arr[arr.length - 1];
    if (!last || last[0] >= t) continue;
    const c = last[4]; pub(ch, { t: 'candle', id, tf: '1s', unit, bar: { time: t, open: c, high: c, low: c, close: c, volume: 0 }, filled: true, st: Date.now() });
  }
}, 1000).unref();
const tradeObj = (p: Pool, t: Trade) => ({ id: p.id, logIndex: t.li, time: t.t, block: t.b, tx: t.h, side: t.side, quoteAmt: t.qa, baseAmt: t.ba, usd: t.usd, price: t.p, priceQ: t.pq, maker: t.mk, mc: t.p * (ix.tokens.get(p.base!)?.supply || 0) });

// pulse diff state
type Row = ReturnType<Indexer['row']>;
const COLS = ['new', 'stretch', 'migrated'] as const;
let lastCols: Record<string, string[]> = { new: [], stretch: [], migrated: [] };
const lastRows = new Map<string, Row>();
let snapshot: Record<string, Row[]> = { new: [], stretch: [], migrated: [] };

function computePulse() {
  const cols = ix.columns(); const out: Record<string, Row[]> = {};
  for (const k of COLS) out[k] = (cols as any)[k].map((p: Pool) => ix.row(p));
  return out;
}

function flushPulse() {
  if (!ix.ready) return;
  const next = computePulse(); snapshot = next;
  const listeners = subIndex.get('pulse')?.size || 0;
  const msgs: any[] = []; const upd: any[] = []; const live = new Set<string>();
  for (const k of COLS) {
    const prevIds = new Set(lastCols[k]); const ids = next[k].map(r => r.id);
    const idsSet = new Set(ids);
    for (const id of lastCols[k]) if (!idsSet.has(id)) msgs.push({ t: 'pulse:rm', col: k, id });
    next[k].forEach((r, i) => {
      live.add(r.id);
      if (!prevIds.has(r.id)) { msgs.push({ t: 'pulse:add', col: k, idx: i, row: r }); lastRows.set(r.id, r); return; }
      const old = lastRows.get(r.id); const d: any = { id: r.id }; let n = 0;
      for (const key of Object.keys(r) as (keyof Row)[]) if (!old || old[key] !== r[key]) { d[key] = r[key]; n++; }
      if (n) { upd.push(d); lastRows.set(r.id, r); }
    });
    lastCols[k] = ids;
  }
  for (const id of [...lastRows.keys()]) if (!live.has(id)) lastRows.delete(id);
  if (!listeners) return;
  const now = Date.now();
  for (const m of msgs) pub('pulse', { ...m, st: now });
  if (upd.length) pub('pulse', { t: 'pulse:upd', rows: upd, st: now });
}

ix.on('pool:new', (p: Pool) => {
  // instant path: push the new pair before the periodic diff
  if (!ix.ready) return;
  const r = ix.row(p); if (!r.price) return;
  if (lastCols.new.includes(p.id)) return;
  lastCols.new.unshift(p.id); lastRows.set(p.id, r);
  pub('pulse', { t: 'pulse:add', col: 'new', idx: 0, row: r, seen: p.seenMs, st: Date.now() });
  stats.newPools.push({ id: p.id, block: p.cB, seen: p.seenMs || 0, ts: p.cT });
  if (stats.newPools.length > 50) stats.newPools.shift();
});
ix.on('swap', (p: Pool, tr: Trade, bars: Record<string, { usd: Bar; nat: Bar }>) => {
  const ch = 'token:' + p.id; const st = Date.now();
  if (subIndex.get(ch)?.size) {
    const tok = ix.tokens.get(p.base!);
    pub(ch, { t: 'tick', id: p.id, price: p.pu, priceQ: p.pq, mc: p.mc, liq: p.liq, block: tr.b, time: tr.t, side: tr.side, usd: tr.usd, supply: tok?.supply, seen: tr.seen, st });
  }
  for (const tf of Object.keys(TF)) for (const unit of ['usd', 'native'] as const) {
    const c = `candles:${p.id}:${tf}:${unit}`; const s = subIndex.get(c); if (!s?.size) continue;
    const b = unit === 'usd' ? bars[tf].usd : bars[tf].nat;
    pub(c, { t: 'candle', id: p.id, tf, unit, bar: barObj(b), seen: tr.seen, st });
  }
});
ix.on('trade', (p: Pool, tr: Trade) => {
  const st = Date.now(); const to = tradeObj(p, tr);
  pub('token:' + p.id, { t: 'trade', trade: to, seen: tr.seen, st });
  if (tr.mk) pub('wallet:' + tr.mk, { t: 'wallet:trade', wallet: tr.mk, trade: { ...to, token: p.base, sym: ix.tokens.get(p.base!)?.symbol || null, imageUrl: ix.tokens.get(p.base!)?.image || null }, seen: tr.seen, st });
  if (tr.mk && subIndex.get('traders:' + p.id)?.size) pub('traders:' + p.id, { t: 'traders:upd', id: p.id, trader: ix.posView(p, tr.mk), st });
});
let lastBlockPub = 0;
ix.on('block', (n: number, head: number) => {
  const now = Date.now(); if (now - lastBlockPub < 500) return; lastBlockPub = now;
  pub('blocks', { t: 'block', block: n, head, hype: ix.hypeUsd(), st: now });
});

const stats = { newPools: [] as { id: string; block: number; seen: number; ts: number }[] };

// ---------------- REST ----------------
function json(req: http.IncomingMessage, res: http.ServerResponse, code: number, obj: any, cache = 'no-store') {
  const body = Buffer.from(JSON.stringify(obj));
  const h: Record<string, string> = { 'content-type': 'application/json', 'cache-control': cache, ...cors };
  if (body.length > 2048 && /gzip/.test(String(req.headers['accept-encoding'] || ''))) {
    h['content-encoding'] = 'gzip'; res.writeHead(code, h); res.end(zlib.gzipSync(body, { level: 4 }));
  } else { res.writeHead(code, h); res.end(body); }
}
const cors = { 'access-control-allow-origin': '*', 'access-control-allow-methods': 'GET,OPTIONS', 'access-control-allow-headers': 'content-type' };

const server = http.createServer((req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, cors); return res.end(); }
  const url = new URL(req.url || '/', 'http://x'); const parts = url.pathname.split('/').filter(Boolean);
  try {
    if (!parts.length || parts[0] === 'health') {
      return json(req, res, 200, {
        ok: true, ready: ix.ready, chainId: CHAIN_ID, block: ix.processed, head: ix.head, lagBlocks: ix.head - ix.processed,
        hypeUsd: ix.hypeUsd(), quotes: Object.fromEntries(ix.quoteUsd), pools: ix.pools.size, tokens: ix.tokens.size,
        clients: clients.size, uptimeSec: Math.round((Date.now() - ix.startedAt) / 1000), pollMs: ix.lat.pollMs, polls: ix.lat.polls,
        rpc: { calls: rpcStats.calls, errors: rpcStats.errors, lastLatencyMs: rpcStats.lastLatencyMs, publicRateLimited: rpcStats.publicRateLimited },
        feed: { mode: ix.lat.mode, ws: ix.cws ? { up: ix.cws.up, ...ix.cws.stats, msSinceLastMsg: ix.cws.lastMsg ? Date.now() - ix.cws.lastMsg : null } : null, wsLogs: ix.lat.wsLogs, gapFills: ix.lat.gapFills, gapLogs: ix.lat.gapLogs, recons: ix.lat.recons, reconMissed: ix.lat.reconMissed, transferPolls: ix.lat.transferPolls, makers: ix.makerStats }, holders: ix.holderReport(),
        cu: cuReport(), persist: persist.status(), hist: cache.status(), montra: montra.stats, traders: traders.stats,
        mem: Math.round(process.memoryUsage().rss / 1e6) + 'MB', heap: Math.round(process.memoryUsage().heapUsed / 1e6) + 'MB',
      });
    }
    if (parts[0] === 'pulse') return json(req, res, 200, { ready: ix.ready, block: ix.processed, hypeUsd: ix.hypeUsd(), rules: PULSE, ...snapshot }, 'public, max-age=1');
    if (parts[0] === 'usage') return json(req, res, 200, cuReport());
    if (parts[0] === 'latency') return json(req, res, 200, { recentNewPools: stats.newPools.slice(-20), pollMs: ix.lat.pollMs, lagBlocks: ix.head - ix.processed, rpcLatencyMs: rpcStats.lastLatencyMs, serverNow: Date.now() });
    const id = parts[1];
    if (parts[0] === 'img' && id) {
      const a = id.toLowerCase(); const t = ix.tokens.get(a);
      const hit = ix.imgCache.get(a);
      if (hit) { res.writeHead(200, { 'content-type': hit.type, 'cache-control': 'public, max-age=86400, immutable', ...cors }); return res.end(hit.body); }
      if (!t?.image) { res.writeHead(404, cors); return res.end(); }
      const cid = ipfsCid(t.imageUri || t.image);
      if (!cid) { res.writeHead(302, { location: t.image, ...cors }); return res.end(); }
      fetchIpfs(cid).then(r => {
        if (r && /^image\//.test(r.type)) { ix.imgCache.set(a, r); res.writeHead(200, { 'content-type': r.type, 'cache-control': 'public, max-age=86400, immutable', ...cors }); res.end(r.body); }
        else { res.writeHead(302, { location: t.image!, ...cors }); res.end(); }
      }).catch(() => { res.writeHead(502, cors); res.end(); });
      return;
    }
    if (parts[0] === 'wallet' && id && parts[2] === 'trades') {
      const w = id.toLowerCase(); const limit = Math.min(100, Number(url.searchParams.get('limit') || 50));
      const list = (ix.walletIdx.get(w) || []).slice(-limit).reverse();
      return json(req, res, 200, { wallet: w, trades: list.map(({ pool, tr }) => { const p = ix.pools.get(pool)!; const t = ix.tokens.get(p.base!); return { ...tradeObj(p, tr), token: p.base, sym: t?.symbol || null, imageUrl: t?.image || null }; }) });
    }
    if (['token', 'candles', 'trades', 'holders', 'traders'].includes(parts[0])) {
      const p = id && ix.findPool(id);
      if (!p || !p.ready) return json(req, res, 404, { error: 'unknown pool or token', id });
      if (parts[0] === 'token') {
        const tok = ix.tokens.get(p.base!); montra.request(p); traders.request(p, { traders: true, candles: true });
        return json(req, res, 200, { ...ix.row(p), topAvg: ix.topAvg(p), gradPq: ix.gradPq(p), pool: { id: p.id, kind: p.kind, dex: p.dex, launchpad: p.lp, manager: p.src, hooks: p.hooks, token0: p.t0, token1: p.t1, fee: p.fee, tickSpacing: p.ts }, explorer: `${EXPLORER}/address/${tok?.a}`, holdersTop: ix.topHolders(p, 20) });
      }
      if (parts[0] === 'candles') {
        traders.request(p, { candles: true, traders: true });
        const tf = url.searchParams.get('tf') || '1m'; if (!TF[tf]) return json(req, res, 400, { error: 'tf must be one of ' + Object.keys(TF).join(',') });
        const unit = url.searchParams.get('unit') === 'native' ? 'native' : 'usd';
        const limit = Math.min(8000, Number(url.searchParams.get('limit') || 2000));
        const before = Number(url.searchParams.get('before') || 0) || undefined;
        const mc = url.searchParams.get('mc') === '1' ? (ix.tokens.get(p.base!)?.supply || 1) : 1;
        // fill=1 (default for 1s): continuous series with forward-filled empty buckets up to now
        const fill = (url.searchParams.get('fill') ?? (tf === '1s' ? '1' : '0')) === '1';
        const nowS = Math.floor(Date.now() / 1000);
        const cset = p.candles!;
        const bars = (fill ? cset.getFilled(tf, unit, limit, before, before ? undefined : nowS) : cset.get(tf, unit, limit, before)).map(b => barObj(b, mc));
        return json(req, res, 200, {
          id: p.id, tf, unit, mc: mc !== 1,
          initialPrice: unit === 'usd' ? cset.lastUsd || p.pu : cset.lastNat || p.pq,
          state: p.candleState || (p.candles && p.candles.keepAll ? 'partial' : 'loading'), complete: p.candleState === 'ready',
          swapsIndexed: p.candleSwaps || 0, source: 'indexer', partial: p.candleState === 'partial',
          oldest: cset.oldest(tf, unit), newest: cset.newest(tf, unit),
          createdAt: p.cT || null,
          candles: bars,
        });
      }
      if (parts[0] === 'trades') {
        const limit = Math.min(400, Number(url.searchParams.get('limit') || 100));
        return json(req, res, 200, { id: p.id, trades: p.trades!.slice(-limit).reverse().map(t => tradeObj(p, t)) });
      }
      if (parts[0] === 'holders') {
        const limit = Math.min(1000, Number(url.searchParams.get('limit') || 100)), offset = Number(url.searchParams.get('offset') || 0);
        const full = ix.holdersFull(p, limit, offset);
        return json(req, res, 200, { id: p.id, token: p.base, price: p.pu, ...ix.holderInfo(p), state: full.state, total: full.total, holders: full.holders, note: 'bought/sold/PnL cover trades indexed by this server (backfill window + live)' });
      }
      if (parts[0] === 'traders') {
        const sort = (url.searchParams.get('sort') || 'pnl') as any; const limit = Math.min(500, Number(url.searchParams.get('limit') || 100));
        traders.request(p, { traders: true, candles: true });
        const tState = p.traderState || (p.pos?.size ? 'partial' : 'loading');
        const rows = ix.topTraders(p, sort, limit);
        const note = tState === 'ready' ? undefined
          : tState === 'partial' ? ('Updating history… ' + (p.traderSwaps || 0) + ' swaps indexed so far')
          : rows.length ? undefined
          : (tState === 'loading' ? 'Indexing this new pool in the background…' : undefined);
        return json(req, res, 200, {
          id: p.id, token: p.base, price: p.pu, sort, state: tState,
          swapsIndexed: p.traderSwaps || 0, complete: tState === 'ready', partial: tState === 'partial',
          remainingSource: 'balanceOf', balancesAt: p.balOfAt || null, balancesBlock: p.balOfBlock || null, balances: p.balOf?.size || 0,
          note, traders: rows,
        });
      }
    }
    if (parts[0] === 'search') {
      const q = (url.searchParams.get('q') || '').toLowerCase(); if (q.length < 2) return json(req, res, 200, { results: [] });
      const out: Row[] = [];
      for (const p of ix.pools.values()) {
        if (!p.ready || p.excluded || !p.pq) continue; const t = ix.tokens.get(p.base!)!;
        if (p.id === q || t.a === q || (t.symbol || '').toLowerCase().includes(q) || (t.name || '').toLowerCase().includes(q)) out.push(ix.row(p));
        if (out.length > 200) break;
      }
      out.sort((a, b) => b.liq - a.liq); return json(req, res, 200, { results: out.slice(0, 25) });
    }
    json(req, res, 404, { error: 'not found', routes: ['/health', '/pulse', '/token/:id', '/candles/:id?tf=1s|15s|1m|5m|15m|1h|4h|1d&unit=usd|native&mc=1&before=&limit=', '/trades/:id', '/holders/:id?limit=&offset=', '/traders/:id?sort=pnl|volume|buys|sells', '/wallet/:addr/trades', '/search?q=', '/latency', '/img/:token', 'ws: /ws'] });
  } catch (e: any) { json(req, res, 500, { error: e.message }); }
});

const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 64 * 1024 });
server.on('upgrade', (req, sock, head) => {
  if (!(req.url || '').startsWith('/ws')) { sock.destroy(); return; }
  wss.handleUpgrade(req, sock, head, ws => wss.emit('connection', ws, req));
});
wss.on('connection', (ws: WebSocket) => {
  const c: Client = { ws, subs: new Set(), alive: true }; clients.add(c);
  ws.on('pong', () => { c.alive = true; });
  ws.on('close', () => { for (const s of c.subs) subIndex.get(s)?.delete(c); clients.delete(c); });
  ws.on('error', () => {});
  send(c, JSON.stringify({ t: 'hello', chainId: CHAIN_ID, block: ix.processed, hype: ix.hypeUsd(), ready: ix.ready, now: Date.now(), tfs: Object.keys(TF) }));
  ws.on('message', raw => {
    let m: any; try { m = JSON.parse(String(raw)); } catch { return; }
    if (m.op === 'ping') return send(c, JSON.stringify({ t: 'pong', id: m.id, now: Date.now() }));
    const chans: string[] = Array.isArray(m.ch) ? m.ch : m.ch ? [m.ch] : [];
    for (let ch of chans) {
      ch = String(ch).toLowerCase();
      if (m.op === 'unsub') { unsub(c, ch); continue; }
      if (m.op !== 'sub') continue;
      if (!/^(pulse|blocks|wallet:0x[0-9a-f]{40}|traders:0x[0-9a-f]{40,64}|token:0x[0-9a-f]{40,64}|candles:0x[0-9a-f]{40,64}:(1s|15s|1m|5m|15m|1h|4h|1d):(usd|native))$/.test(ch)) { send(c, JSON.stringify({ t: 'error', ch, error: 'bad channel' })); continue; }
      // resolve token addresses to their main pool
      const pm = ch.match(/^(token|candles|traders):(0x[0-9a-f]+)(.*)$/);
      if (pm) { const p = ix.findPool(pm[2]); if (!p) { send(c, JSON.stringify({ t: 'error', ch, error: 'unknown pool' })); continue; } ch = `${pm[1]}:${p.id}${pm[3]}`; }
      if (!sub(c, ch)) continue;
      if (ch.startsWith('wallet:')) { const w = ch.slice(7); send(c, JSON.stringify({ t: 'wallet:snap', wallet: w, trades: (ix.walletIdx.get(w) || []).slice(-50).reverse().map(({ pool, tr }) => { const p = ix.pools.get(pool)!; return { ...tradeObj(p, tr), token: p.base, sym: ix.tokens.get(p.base!)?.symbol || null }; }) })); continue; }
      if (ch.startsWith('traders:')) { const p = ix.pools.get(ch.slice(8))!; send(c, JSON.stringify({ t: 'traders:snap', id: p.id, traders: p.ready ? ix.topTraders(p, 'pnl', 100) : [] })); continue; }
      if (ch === 'pulse') send(c, JSON.stringify({ t: 'pulse:snap', ready: ix.ready, block: ix.processed, hype: ix.hypeUsd(), ...snapshot, st: Date.now() }));
      else if (ch.startsWith('token:')) {
        const p = ix.pools.get(ch.slice(6))!;
        send(c, JSON.stringify({ t: 'token:snap', ch, row: p.ready ? ix.row(p) : null, trades: (p.trades || []).slice(-100).reverse().map(t => tradeObj(p, t)) }));
      } else if (ch.startsWith('candles:')) {
        const [, id, tf, unit] = ch.split(':'); const p = ix.pools.get(id)!;
        const bars = !p.ready ? [] : tf === '1s' ? p.candles!.getFilled(tf, unit as any, 1800, undefined, Math.floor(Date.now() / 1000)) : p.candles!.get(tf, unit as any, 1500);
        send(c, JSON.stringify({ t: 'candles:snap', ch, id, tf, unit, filled: tf === '1s', candles: bars.map(b => barObj(b)) }));
      }
    }
  });
});
setInterval(() => { for (const c of clients) { if (!c.alive) { c.ws.terminate(); continue; } c.alive = false; try { c.ws.ping(); } catch {} } }, 20000);
setInterval(flushPulse, FLUSH_MS);

server.listen(PORT, () => console.log(`[http] listening on :${PORT}`));

(async () => {
  rpcPhase.startupSpent = await persist.startupSpent();
  if (rpcPhase.startupSpent) console.log(`[rpc] startup keyed allowance already used ${rpcPhase.startupSpent} CU (shared across restarts)`);
  const spentTimer = setInterval(() => { if (rpcPhase.startup) persist.setStartupSpent(rpcPhase.startupSpent); else clearInterval(spentTimer); }, 5000);
  persist.start();
  const restored = await persist.load().catch(e => { console.log('[persist] load failed', e?.message || e); return false; });
  await cache.restoreKnown().catch(e => console.log('[hist] restore failed', e?.message || e));
  if (!restored) await ix.backfill();
  else await ix.catchUp();
  flushPulse();
  await traders.warm().catch(e => console.log('[traders] warm failed', e?.message || e));
  ix.live();
  ix.makerWorker(); ix.holderWorker(); ix.refreshSupplies();
  ix.imageWorker(() => [...new Set(Object.values(snapshot).flat().map(r => r.token))]);
  persist.setStartupSpent(rpcPhase.startupSpent);
  montra.start().catch(e => console.log('[montra] start failed', e?.message || e));
  const prune = () => { try { ix.pruneMem(420); } catch (e: any) { console.log('[mem] prune error', e?.message || e); } };
  setInterval(prune, 30_000);
  prune();
})().catch(e => { console.error('fatal', e?.message || e); setTimeout(() => process.exit(1), 5000); });
process.on('unhandledRejection', e => console.log('[unhandled]', (e as any)?.message || e));
