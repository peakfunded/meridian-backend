import zlib from 'zlib';
import fs from 'fs';
import Redis from 'ioredis';
import { REDIS_URL } from './config';
import { Indexer, Pool } from './indexer';
import { CandleSet } from './candles';

const KEY = 'meridian:snap:v1';
const FILE = process.env.SNAPSHOT_FILE || '';

/** Periodic gzip-JSON snapshot to Render Key Value (Redis). Restores registry, tokens, candles, trades, stats. */
export class Persist {
  redis: Redis | null = null; lastSave = 0; lastBytes = 0; lastErr = ''; restoredFrom = 0;
  constructor(private ix: Indexer) {
    if (REDIS_URL) {
      this.redis = new Redis(REDIS_URL, { maxRetriesPerRequest: 2, lazyConnect: false, enableOfflineQueue: true });
      this.redis.on('error', e => { this.lastErr = e.message; });
    }
  }
  status() { return { enabled: !!this.redis || !!FILE, backend: this.redis ? 'redis' : FILE ? 'file' : 'none', lastSave: this.lastSave, bytes: this.lastBytes, level: this.level, restoredFromBlock: this.restoredFrom, err: this.lastErr || null }; }

  /** one-off cold-start keyed CU allowance is shared across restarts for 6h (crash loops can't re-spend it) */
  async startupSpent(): Promise<number> { try { return this.redis ? Number(await this.redis.get(KEY + ':startupcu')) || 0 : 0; } catch { return 0; } }
  async setStartupSpent(n: number) { try { if (this.redis) await this.redis.set(KEY + ':startupcu', String(Math.round(n)), 'EX', 6 * 3600); } catch {} }

  async load(): Promise<boolean> {
    let buf: Buffer | null = null;
    if (this.redis) buf = await this.redis.getBuffer(KEY);
    else if (FILE && fs.existsSync(FILE)) buf = fs.readFileSync(FILE);
    if (!buf) return false;
    const j = JSON.parse(zlib.gunzipSync(buf).toString());
    const ix = this.ix;
    for (const t of j.tokens) ix.tokens.set(t.a, t);
    for (const [k, v] of j.montra) ix.montra.set(k, v);
    for (const [k, v] of j.quotes) ix.quoteUsd.set(k, v);
    for (const q of j.pools) {
      const p: Pool = q;
      if (q.ready) {
        p.candles = CandleSet.from(q.candles); p.makers = new Set(q.makers || []); p.trades = q.trades || []; p.mins = q.mins || [];
        p.buys = q.buys || 0; p.sells = q.sells || 0; p.pos = new Map(q.pos || []);
      }
      delete (p as any).pending;
      ix.pools.set(p.id, p);
    }
    ix.processed = j.processed; this.restoredFrom = j.processed;
    console.log(`[persist] restored ${ix.pools.size} pools, ${ix.tokens.size} tokens at block ${j.processed}`);
    return true;
  }

  async save() {
    if (!this.redis && !FILE) return;
    // progressively slimmer snapshots until it fits the 22MB budget (Render free Key Value = 25MB)
    const levels = [{ days: 7, tr: 200, mk: 5000 }, { days: 3, tr: 120, mk: 2000 }, { days: 1.5, tr: 60, mk: 800 }, { days: 0.75, tr: 40, mk: 400 }];
    // start at the last level that fit; retry one level richer every ~30 min
    let start = this.levelIdx; if (++this.saves % 15 === 0 && start > 0) start--;
    for (let i = start; i < levels.length; i++) { const L = levels[i]; const gz = await this.build(L); if (gz.length <= 22 * 1024 * 1024) { this.levelIdx = i; return this.write(gz, L); } this.lastErr = 'snapshot too large ' + gz.length + ' at level ' + JSON.stringify(L); }
  }
  private async write(gz: Buffer, L: any) {
    if (this.redis) await this.redis.set(KEY, gz); else { fs.writeFileSync(FILE + '.tmp', gz); fs.renameSync(FILE + '.tmp', FILE); }
    this.lastSave = Date.now(); this.lastBytes = gz.length; this.lastErr = ''; this.level = L;
  }
  level: any = null; private levelIdx = 0; private saves = 0;
  private async build(L: { days: number; tr: number; mk: number }): Promise<Buffer> {
    const ix = this.ix; const cutoff = Math.floor(Date.now() / 1000) - L.days * 86400;
    const pools: any[] = [];
    for (const p of ix.pools.values()) {
      const active = p.ready && (p.lastT > cutoff || p.cT > cutoff);
      const base: any = { id: p.id, kind: p.kind, dex: p.dex, lp: p.lp, src: p.src, t0: p.t0, t1: p.t1, fee: p.fee, ts: p.ts, hooks: p.hooks, cB: p.cB, cT: p.cT, creator: p.creator, sqrtP: p.sqrtP, pq: 0, pu: 0, mc: 0, liq: 0, lastT: 0, lastB: 0 };
      if (active) Object.assign(base, {
        ready: true, base: p.base, quote: p.quote, baseIs0: p.baseIs0, excluded: p.excluded, L: p.L, r0: p.r0, r1: p.r1, rr0: p.rr0, rr1: p.rr1, realOk: p.realOk,
        pq: p.pq, pu: p.pu, mc: p.mc, liq: p.liq, lastT: p.lastT, lastB: p.lastB, migAt: p.migAt,
        mins: p.mins, trades: (p.trades || []).slice(-L.tr), makers: p.makers ? [...p.makers].slice(-L.mk) : [], pos: p.pos ? [...p.pos.entries()].slice(-L.mk) : [], buys: p.buys, sells: p.sells,
        candles: p.candles ? slimCandles(p.candles) : null,
      });
      pools.push(base);
    }
    const tokens = [...ix.tokens.values()];
    const body = JSON.stringify({ v: 1, processed: ix.processed, savedAt: Date.now(), quotes: [...ix.quoteUsd], montra: [...ix.montra], tokens, pools });
    return await new Promise<Buffer>((res, rej) => zlib.gzip(body, { level: 6 }, (e, b) => e ? rej(e) : res(b))); // threadpool: keeps the event loop free
  }

  start() {
    if (!this.redis && !FILE) return;
    // first snapshot as soon as we're ready (a crash before it would mean another cold backfill), then every 2 min
    const loop = async () => { let ok = false; try { if (this.ix.ready) { await this.save(); ok = this.lastSave > 0; } } catch (e: any) { this.lastErr = e.message; } setTimeout(loop, ok ? 120_000 : 5_000); };
    setTimeout(loop, 3_000);
  }
}

function slimCandles(c: CandleSet) {
  // 1s candles are short-lived; keep the rest
  // keep the last 30 min of 1s bars (the catch-up re-ingest rebuilds the gap); older 1s history is rebuilt by backfill
  const cut = Math.floor(Date.now() / 1000) - 1800; const j = c.toJSON();
  j.u = { ...j.u, '1s': (j.u['1s'] || []).filter((b: any) => b[0] >= cut) }; j.n = { ...j.n, '1s': (j.n['1s'] || []).filter((b: any) => b[0] >= cut) }; return j;
}
