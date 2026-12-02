// Persistent per-pool trader aggregates + full-history candles (disk + Redis).
// Survives restarts. Kept off the 22MB snapshot so Key Value stays within the free 25MB budget.
import fs from 'fs';
import path from 'path';
import zlib from 'zlib';
import { Indexer, Pool, Pos } from './indexer';
import { CandleSet } from './candles';
import { Persist } from './persist';

const KEY = 'meridian:hist:v1:';
const INDEX = 'meridian:hist:v1:index';
const DIR = process.env.CACHE_DIR || (process.env.SNAPSHOT_FILE ? path.join(path.dirname(process.env.SNAPSHOT_FILE), 'hist') : path.join(process.cwd(), 'data', 'hist'));
const EX = 30 * 86400;
const MAX_PART = 900_000; // ~900KB gzip per pool; drop 1s first if bigger

export type HistBlob = {
  v: 1; id: string; savedAt: number;
  traderSwaps: number; traderBlock: number;
  candleSwaps: number; candleBlock: number;
  pos: [string, Pos][];
  candles: any;
  balOf?: [string, number][]; balOfAt?: number; balOfBlock?: number;
};

function slim1s(j: any, hours = 6) {
  if (!j) return j;
  const cut = Math.floor(Date.now() / 1000) - hours * 3600;
  const out = { ...j, ka: 1, u: { ...j.u }, n: { ...j.n } };
  for (const side of ['u', 'n'] as const) {
    if (out[side]?.['1s']) out[side] = { ...out[side], '1s': (out[side]['1s'] || []).filter((b: any) => b[0] >= cut) };
  }
  return out;
}

export class TradeCache {
  lastSave = 0; lastBytes = 0; lastErr = ''; saved = 0; loaded = 0;
  constructor(private ix: Indexer, private persist: Persist) {
    try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  }
  status() { return { dir: DIR, saved: this.saved, loaded: this.loaded, lastSave: this.lastSave, bytes: this.lastBytes, err: this.lastErr || null }; }

  private file(id: string) { return path.join(DIR, id + '.json.gz'); }

  async load(id: string): Promise<HistBlob | null> {
    try {
      const redis = this.persist.redis;
      let buf: Buffer | null = null;
      if (redis) buf = await redis.getBuffer(KEY + id).catch(() => null);
      if (!buf) {
        const f = this.file(id);
        if (fs.existsSync(f)) buf = fs.readFileSync(f);
      }
      if (!buf) return null;
      const j = JSON.parse(zlib.gunzipSync(buf).toString()) as HistBlob;
      if (!j || j.v !== 1 || !Array.isArray(j.pos)) return null;
      this.loaded++;
      return j;
    } catch (e: any) { this.lastErr = e?.message || String(e); return null; }
  }

  install(p: Pool, j: HistBlob) {
    p.pos = new Map(j.pos);
    p.makers = new Set(j.pos.map(([w]) => w));
    p.traderSwaps = j.traderSwaps || j.pos.length;
    p.traderBlock = Math.max(j.traderBlock || 0, p.lastB || 0);
    p.traderState = 'partial';
    p.traderHot = Date.now();
    if (j.candles) {
      const cs = CandleSet.from(j.candles);
      cs.keepAll = true;
      if (p.candles) cs.mergeLiveTail(p.candles);
      p.candles = cs;
      p.candleSwaps = j.candleSwaps || 0;
      p.candleBlock = Math.max(j.candleBlock || 0, p.lastB || 0);
      p.candleState = 'partial';
      p.candleHot = Date.now();
    }
    if (j.balOf) {
      p.balOf = new Map(j.balOf);
      p.balOfAt = j.balOfAt || 0;
      p.balOfBlock = j.balOfBlock || 0;
    }
  }

  async save(p: Pool) {
    if (!p.ready || !p.pos) return;
    if (!(p.traderState === 'ready' || p.traderState === 'partial')) return;
    try {
      const raw: HistBlob = {
        v: 1, id: p.id, savedAt: Date.now(),
        traderSwaps: p.traderSwaps || 0, traderBlock: p.traderBlock || p.lastB || 0,
        candleSwaps: p.candleSwaps || 0, candleBlock: p.candleBlock || p.lastB || 0,
        pos: [...p.pos.entries()],
        candles: p.candles ? slim1s(p.candles.toJSON()) : null,
        balOf: p.balOf ? [...p.balOf.entries()] : undefined,
        balOfAt: p.balOfAt, balOfBlock: p.balOfBlock,
      };
      let body = zlib.gzipSync(JSON.stringify(raw), { level: 6 });
      if (body.length > MAX_PART && raw.candles) {
        raw.candles = slim1s(raw.candles, 1);
        body = zlib.gzipSync(JSON.stringify(raw), { level: 6 });
      }
      const redis = this.persist.redis;
      if (redis) {
        await redis.set(KEY + p.id, body, 'EX', EX);
        await redis.sadd(INDEX, p.id).catch(() => {});
        await redis.expire(INDEX, EX).catch(() => {});
      }
      try { fs.writeFileSync(this.file(p.id) + '.tmp', body); fs.renameSync(this.file(p.id) + '.tmp', this.file(p.id)); } catch (e: any) { if (!redis) this.lastErr = e?.message || String(e); }
      this.lastSave = Date.now(); this.lastBytes = body.length; this.saved++; this.lastErr = '';
    } catch (e: any) { this.lastErr = e?.message || String(e); }
  }

  async restoreKnown(): Promise<number> {
    const ids = await this.knownIds();
    let n = 0;
    for (const id of ids) {
      const p = this.ix.pools.get(id) || this.ix.findPool(id);
      if (!p) continue;
      if (p.traderState === 'ready') { n++; continue; }
      const blob = await this.load(id);
      if (blob) { this.install(p, blob); n++; }
    }
    console.log(`[hist] restored ${n}/${ids.length} cached pools`);
    return n;
  }

  async knownIds(): Promise<string[]> {
    const ids = new Set<string>();
    try {
      const redis = this.persist.redis;
      if (redis) {
        const members = await redis.smembers(INDEX).catch(() => [] as string[]);
        for (const id of members) ids.add(id);
      }
    } catch {}
    try {
      if (fs.existsSync(DIR)) for (const f of fs.readdirSync(DIR)) if (f.endsWith('.json.gz')) ids.add(f.replace(/\.json\.gz$/, ''));
    } catch {}
    return [...ids];
  }
}
