import zlib from 'zlib';
import fs from 'fs';
import Redis from 'ioredis';
import { REDIS_URL } from './config';
import { Indexer, Pool } from './indexer';
import { CandleSet } from './candles';

const KEY = 'meridian:snap:v1';
const KEY2 = 'meridian:snap:v2';
const FILE = process.env.SNAPSHOT_FILE || '';

/** Periodic gzip-JSON snapshot to Render Key Value (Redis). Restores registry, tokens, candles, trades, stats. */
export class Persist {
  redis: Redis | null = null; lastSave = 0; lastBytes = 0; lastErr = ''; restoredFrom = 0;
  constructor(private ix: Indexer) {
    if (REDIS_URL) {
      // Keep request retries modest so a down Redis cannot hang boot; load() also has its own retry loop.
      this.redis = new Redis(REDIS_URL, { maxRetriesPerRequest: 2, lazyConnect: false, enableOfflineQueue: false, connectTimeout: 4000 });
      this.redis.on('error', e => { this.lastErr = e.message; });
    }
  }
  status() { return { enabled: !!this.redis || !!FILE, backend: this.redis ? 'redis' : FILE ? 'file' : 'none', lastSave: this.lastSave, bytes: this.lastBytes, level: this.level, restoredFromBlock: this.restoredFrom, err: this.lastErr || null }; }

  /** one-off cold-start keyed CU allowance is shared across restarts for 6h (crash loops can't re-spend it) */
  async startupSpent(): Promise<number> { try { return this.redis ? Number(await this.redis.get(KEY + ':startupcu')) || 0 : 0; } catch { return 0; } }
  async setStartupSpent(n: number) { try { if (this.redis) await this.redis.set(KEY + ':startupcu', String(Math.round(n)), 'EX', 6 * 3600); } catch {} }

  private ingest(j: { tokens?: any[]; pools?: any[] }) {
    const ix = this.ix;
    for (const t of j.tokens || []) ix.tokens.set(t.a, t);
    for (const q of j.pools || []) {
      const p: Pool = q;
      if (q.ready) {
        p.candles = CandleSet.from(q.candles); p.makers = new Set(q.makers || []); p.trades = q.trades || []; p.mins = q.mins || [];
        p.buys = q.buys || 0; p.sells = q.sells || 0; p.pos = new Map(q.pos || []);
      }
      delete (p as any).pending;
      ix.pools.set(p.id, p);
    }
  }
  private async readPart(name: string): Promise<Buffer | null> {
    if (this.redis) return this.redis.getBuffer(KEY2 + ':' + name);
    const f = FILE + '.' + name; return FILE && fs.existsSync(f) ? fs.readFileSync(f) : null;
  }
  async load(): Promise<boolean> {
    // Persist failure is always non-fatal: the caller backfills from chain. Retry a flaky Redis a few times.
    for (let i = 0; i < 3; i++) {
      try { return await this.loadOnce(); }
      catch (e: any) {
        this.lastErr = e?.message || String(e);
        console.log(`[persist] load attempt ${i + 1} failed`, this.lastErr);
        await new Promise(r => setTimeout(r, 400 * (i + 1)));
      }
    }
    return false;
  }

  private async loadOnce(): Promise<boolean> {
    const ix = this.ix;
    // v2: chunked snapshot (meta + parts) — bounded memory on 512MB instances
    const metaBuf = await this.readPart('meta').catch(() => null);
    if (metaBuf) {
      const meta = JSON.parse(zlib.gunzipSync(metaBuf).toString());
      for (const [k, v] of meta.montra) ix.montra.set(k, v);
      for (const [k, v] of meta.quotes) ix.quoteUsd.set(k, v);
      for (let i = 0; i < meta.parts; i++) {
        const b = await this.readPart(meta.gen + ':' + i); if (!b) throw new Error('missing snapshot part ' + i);
        this.ingest(JSON.parse(zlib.gunzipSync(b).toString()));
        await new Promise(r => setImmediate(r));
      }
      // a pool whose token metadata didn't make it into the snapshot is re-prepared lazily instead of crashing
      let fixed = 0;
      for (const p of ix.pools.values()) if (p.ready && (!ix.tokens.has(p.t0) || !ix.tokens.has(p.t1))) { (p as any).ready = false; fixed++; }
      if (fixed) console.log(`[persist] ${fixed} pools missing token metadata -> will re-resolve`);
      ix.processed = meta.processed; this.restoredFrom = meta.processed;
      console.log(`[persist] restored v2 (${meta.parts} parts) ${ix.pools.size} pools, ${ix.tokens.size} tokens at block ${meta.processed}`);
      return true;
    }
    let buf: Buffer | null = null;
    if (this.redis) buf = await this.redis.getBuffer(KEY);
    else if (FILE && fs.existsSync(FILE)) buf = fs.readFileSync(FILE);
    if (!buf) return false;
    const j = JSON.parse(zlib.gunzipSync(buf).toString());
    for (const [k, v] of j.montra) ix.montra.set(k, v);
    for (const [k, v] of j.quotes) ix.quoteUsd.set(k, v);
    this.ingest(j);
    ix.processed = j.processed; this.restoredFrom = j.processed;
    let fixed = 0;
    for (const p of ix.pools.values()) if (p.ready && (!ix.tokens.has(p.t0) || !ix.tokens.has(p.t1))) { (p as any).ready = false; fixed++; }
    if (fixed) console.log(`[persist] ${fixed} pools missing token metadata -> will re-resolve`);
    console.log(`[persist] restored ${ix.pools.size} pools, ${ix.tokens.size} tokens at block ${j.processed}`);
    return true;
  }

  private saving = false;
  async save() {
    if (!this.redis && !FILE) return; if (this.saving) return; this.saving = true;
    try {
      // progressively slimmer snapshots until it fits the 22MB budget (Render free Key Value = 25MB)
      const levels = [{ days: 7, tr: 200, mk: 5000 }, { days: 3, tr: 120, mk: 2000 }, { days: 1.5, tr: 60, mk: 800 }, { days: 0.75, tr: 40, mk: 400 }];
      let start = this.levelIdx; if (++this.saves % 15 === 0 && start > 0) start--;
      for (let i = start; i < levels.length; i++) {
        const L = levels[i]; const parts = await this.build(L, 22 * 1024 * 1024);
        if (parts) { this.levelIdx = i; await this.write(parts, L); return; }
        this.lastErr = 'snapshot too large at level ' + JSON.stringify(L);
      }
    } finally { this.saving = false; }
  }
  private gen = 0;
  private async write(parts: Buffer[], L: any) {
    const ix = this.ix; const gen = (Date.now() % 1e9).toString(36);
    const meta = zlib.gzipSync(JSON.stringify({ v: 2, gen, parts: parts.length, processed: ix.processed, savedAt: Date.now(), quotes: [...ix.quoteUsd], montra: [...ix.montra] }));
    if (this.redis) {
      for (let i = 0; i < parts.length; i++) await this.redis.set(KEY2 + ':' + gen + ':' + i, parts[i], 'EX', 3 * 86400);
      const old = await this.redis.getBuffer(KEY2 + ':meta').catch(() => null);
      if (old) {
        try {
          const om = JSON.parse(zlib.gunzipSync(old).toString());
          if ((om.processed || 0) > (ix.processed || 0) + 50) {
            this.lastErr = 'skip snapshot overwrite (have block ' + ix.processed + ', redis ' + om.processed + ')';
            return;
          }
        } catch {}
      }
      await this.redis.set(KEY2 + ':meta', meta);
      await this.redis.del(KEY).catch(() => 0); // drop the v1 blob (frees Key Value memory)
      if (old) { try { const om = JSON.parse(zlib.gunzipSync(old).toString()); if (om.gen !== gen) for (let i = 0; i < om.parts; i++) await this.redis.del(KEY2 + ':' + om.gen + ':' + i); } catch {} }
    } else {
      for (let i = 0; i < parts.length; i++) fs.writeFileSync(FILE + '.' + gen + ':' + i, parts[i]);
      const mf = FILE + '.meta'; let old: any = null; try { old = JSON.parse(zlib.gunzipSync(fs.readFileSync(mf)).toString()); } catch {}
      fs.writeFileSync(mf + '.tmp', meta); fs.renameSync(mf + '.tmp', mf);
      if (old && old.gen !== gen) for (let i = 0; i < old.parts; i++) { try { fs.unlinkSync(FILE + '.' + old.gen + ':' + i); } catch {} }
    }
    this.lastSave = Date.now(); this.lastBytes = parts.reduce((a, b) => a + b.length, 0); this.lastErr = ''; this.level = L;
  }
  level: any = null; private levelIdx = 0; private saves = 0;
  /** gzip in chunks (tokens 2000 / pools 250 per part) so no huge JSON string is ever built; null if over budget */
  private async build(L: { days: number; tr: number; mk: number }, budget: number): Promise<Buffer[] | null> {
    const ix = this.ix; const cutoff = Math.floor(Date.now() / 1000) - L.days * 86400;
    const gz = (o: any) => new Promise<Buffer>((res, rej) => zlib.gzip(JSON.stringify(o), { level: 6 }, (e, b) => e ? rej(e) : res(b)));
    const parts: Buffer[] = []; let total = 0;
    const push = async (o: any) => { const b = await gz(o); parts.push(b); total += b.length; await new Promise(r => setImmediate(r)); return total <= budget; };
    let batch: any[] = [];
    for (const p of ix.pools.values()) {
      const active = p.ready && (p.lastT > cutoff || p.cT > cutoff);
      const base: any = { id: p.id, kind: p.kind, dex: p.dex, lp: p.lp, src: p.src, t0: p.t0, t1: p.t1, fee: p.fee, ts: p.ts, hooks: p.hooks, cB: p.cB, cT: p.cT, creator: p.creator, sqrtP: p.sqrtP, sqrt0: p.sqrt0, grad: p.grad, mprog: p.mprog, feeQ: p.feeQ, feeAt: p.feeAt, gradPq: p.gradPq, pq: 0, pu: 0, mc: 0, liq: 0, lastT: 0, lastB: 0 };
      if (active) Object.assign(base, {
        ready: true, base: p.base, quote: p.quote, baseIs0: p.baseIs0, excluded: p.excluded, L: p.L, r0: p.r0, r1: p.r1, rr0: p.rr0, rr1: p.rr1, realOk: p.realOk,
        pq: p.pq, pu: p.pu, mc: p.mc, liq: p.liq, lastT: p.lastT, lastB: p.lastB, migAt: p.migAt,
        mins: p.mins, trades: (p.trades || []).slice(-L.tr), makers: [], pos: [], buys: p.buys, sells: p.sells,
        candles: p.candles ? slimCandles(p.candles) : null, // 1s-trimmed live window only; full hist is TradeCache
      });
      batch.push(base);
      if (batch.length >= 250) { if (!await push({ pools: batch })) return null; batch = []; }
    }
    if (batch.length && !await push({ pools: batch })) return null;
    const toks = [...ix.tokens.values()]; // after pools: includes every token a saved pool references
    for (let i = 0; i < toks.length; i += 2000) if (!await push({ tokens: toks.slice(i, i + 2000) })) return null;
    return parts;
  }

  start() {
    if (!this.redis && !FILE) return;
    // first snapshot as soon as we're ready (a crash before it would mean another cold backfill), then every 2 min
    const loop = async () => { let ok = false; try { if (this.ix.ready) { await this.save(); ok = this.lastSave > 0; } else if (this.ix.processed > 0 && Date.now() - this.lastSave > 180_000) await this.save(); /* checkpoint mid-backfill */ } catch (e: any) { this.lastErr = e.message; } setTimeout(loop, ok ? 120_000 : 5_000); };
    setTimeout(loop, 3_000);
  }
}

function slimCandles(c: CandleSet) {
  // 1s candles are large; persist a recent window only. Higher TFs (incl. full-history keepAll sets) are kept.
  // After a restart the 1s tail is restored; a chart open re-walks swaps to refill older 1s bars.
  const cut = Math.floor(Date.now() / 1000) - (c.keepAll ? 6 * 3600 : 1800);
  const j = c.toJSON();
  j.u = { ...j.u, '1s': (j.u['1s'] || []).filter((b: any) => b[0] >= cut) };
  j.n = { ...j.n, '1s': (j.n['1s'] || []).filter((b: any) => b[0] >= cut) };
  return j;
}
