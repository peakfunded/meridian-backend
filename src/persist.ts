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
  status() { return { enabled: !!this.redis || !!FILE, backend: this.redis ? 'redis' : FILE ? 'file' : 'none', lastSave: this.lastSave, bytes: this.lastBytes, restoredFromBlock: this.restoredFrom, err: this.lastErr || null }; }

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
    const ix = this.ix; const cutoff = Math.floor(Date.now() / 1000) - 7 * 86400;
    const pools: any[] = [];
    for (const p of ix.pools.values()) {
      const active = p.ready && (p.lastT > cutoff || p.cT > cutoff);
      const base: any = { id: p.id, kind: p.kind, dex: p.dex, lp: p.lp, src: p.src, t0: p.t0, t1: p.t1, fee: p.fee, ts: p.ts, hooks: p.hooks, cB: p.cB, cT: p.cT, creator: p.creator, sqrtP: p.sqrtP, pq: 0, pu: 0, mc: 0, liq: 0, lastT: 0, lastB: 0 };
      if (active) Object.assign(base, {
        ready: true, base: p.base, quote: p.quote, baseIs0: p.baseIs0, excluded: p.excluded, L: p.L, r0: p.r0, r1: p.r1, rr0: p.rr0, rr1: p.rr1, realOk: p.realOk,
        pq: p.pq, pu: p.pu, mc: p.mc, liq: p.liq, lastT: p.lastT, lastB: p.lastB, migAt: p.migAt,
        mins: p.mins, trades: (p.trades || []).slice(-200), makers: p.makers ? [...p.makers].slice(-5000) : [], pos: p.pos ? [...p.pos.entries()].slice(-5000) : [], buys: p.buys, sells: p.sells,
        candles: p.candles ? slimCandles(p.candles) : null,
      });
      pools.push(base);
    }
    const tokens = [...ix.tokens.values()];
    const body = JSON.stringify({ v: 1, processed: ix.processed, savedAt: Date.now(), quotes: [...ix.quoteUsd], montra: [...ix.montra], tokens, pools });
    const gz = zlib.gzipSync(body, { level: 6 });
    if (gz.length > 22 * 1024 * 1024) { this.lastErr = 'snapshot too large ' + gz.length; return; }
    if (this.redis) await this.redis.set(KEY, gz); else { fs.writeFileSync(FILE + '.tmp', gz); fs.renameSync(FILE + '.tmp', FILE); }
    this.lastSave = Date.now(); this.lastBytes = gz.length; this.lastErr = '';
  }

  start() {
    if (!this.redis && !FILE) return;
    const loop = async () => { try { if (this.ix.ready) await this.save(); } catch (e: any) { this.lastErr = e.message; } setTimeout(loop, 120_000); };
    setTimeout(loop, 30_000);
  }
}

function slimCandles(c: CandleSet) {
  // 1s candles are short-lived; keep the rest
  const j = c.toJSON(); j.u = { ...j.u, '1s': [] }; j.n = { ...j.n, '1s': [] }; return j;
}
