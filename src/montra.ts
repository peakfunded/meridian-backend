// Montra launchpad sync: graduation history + Final Stretch progress + per-pool hook fees ("F").
// Primary signal is on-chain (LaunchHook Graduated events, live + a 7-day getLogs at boot); Montra's public
// read-only API (the indexer behind montraxyz.com) backfills progress for pools whose opening price we never saw,
// the graduation tick, and the pool's total hook fees. Everything is bounded: two list calls a minute and at most
// one token-detail call every 1.5s for pools that are on screen.
import { Indexer, Pool } from './indexer';
import { MONTRA_API, MONTRA_HOOK, T } from './config';
import { rpc, Log, withPrio } from './rpc';

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
async function getJson(path: string, ms = 8000): Promise<any | null> {
  const c = new AbortController(); const t = setTimeout(() => c.abort(), ms);
  try { const r = await fetch(MONTRA_API + path, { signal: c.signal, headers: { 'user-agent': 'meridian-indexer/1.0' } }); if (!r.ok) return null; return await r.json(); }
  catch { return null; } finally { clearTimeout(t); }
}

export class MontraSync {
  stats = { lists: 0, details: 0, adopted: 0, onchainGrads: 0, lastListAt: 0, lastErr: '', step: '' };
  private want = new Set<string>(); // pool ids someone asked about (token page) — detail refresh
  constructor(private ix: Indexer) {}
  request(p: Pool) { if (this.ix.isMontra(p) && this.want.size < 200) this.want.add(p.id); }

  async start() {
    this.onchainBackfill().catch(e => { this.stats.lastErr = 'backfill ' + (e?.message || e); });
    this.listLoop();
    this.detailLoop();
  }

  /** 7 days of Graduated(poolId) logs from the Montra hook: one filtered getLogs (≈250 logs). */
  private async onchainBackfill() {
    const head = this.ix.head || parseInt(await rpc<string>('eth_blockNumber'), 16);
    const from = Math.max(0, head - 6_100_000);
    const logs = await rpc<Log[]>('eth_getLogs', [{ fromBlock: '0x' + from.toString(16), toBlock: 'latest', address: MONTRA_HOOK, topics: [T.MONTRA_GRAD] }], 20000);
    for (const l of logs) this.ix.onGrad(l);
    this.stats.onchainGrads = logs.length;
  }

  private async listLoop() {
    for (;;) {
      try {
        this.stats.step = 'fetch';
        const g = await getJson('/api/tokens?stage=graduated&sort=graduated&limit=100');
        const s = await getJson('/api/tokens?stage=graduating&sort=progress&limit=100');
        const cards: any[] = [...(g?.tokens || []), ...(s?.tokens || [])];
        const adopt: any[] = [];
        for (const c of cards) {
          if (!c?.poolId) continue; const id = String(c.poolId).toLowerCase();
          const p = this.ix.pools.get(id);
          const gAt = c.graduation?.stage === 'graduated' ? c.graduation?.graduatedAt : null;
          if (!p || !p.ready) { if (gAt || (c.graduation?.progressBps || 0) >= 5000) adopt.push({ poolId: id, price: c.price, graduatedAt: gAt }); continue; }
          if (p.hooks !== MONTRA_HOOK) continue;
          if (gAt && (!p.grad || gAt / 1000 < p.grad)) { p.grad = Math.floor(gAt / 1000); }
          p.mprog = typeof c.graduation?.progressBps === 'number' ? c.graduation.progressBps : p.mprog;
        }
        this.stats.lists++; this.stats.lastListAt = Date.now(); this.stats.step = 'adopt ' + adopt.length;
        if (adopt.length) {
          const ok = await Promise.race([withPrio('live', () => this.ix.adopt(adopt.slice(0, 30))).then(() => true), sleep(45_000).then(() => false)]);
          if (ok) this.stats.adopted += Math.min(30, adopt.length); else this.stats.lastErr = 'adopt timeout';
        }
        this.stats.step = 'idle';
      } catch (e: any) { this.stats.lastErr = 'list ' + (e?.message || e); }
      await sleep(60_000);
    }
  }

  private async detailLoop() {
    for (;;) {
      await sleep(1500);
      try {
        const cols = this.ix.columns();
        const cand: Pool[] = [];
        for (const id of this.want) { const p = this.ix.pools.get(id); if (p) cand.push(p); }
        cand.push(...cols.migrated, ...cols.stretch);
        const now = Date.now();
        const p = cand.find(p => this.ix.isMontra(p) && now - (p.feeAt || 0) > 5 * 60_000);
        if (!p) continue;
        p.feeAt = now; this.want.delete(p.id);
        const j = await getJson('/api/tokens/' + p.base);
        this.stats.details++;
        if (!j || String(j.poolId || '').toLowerCase() !== p.id) continue;
        const qd = Number(j.quote?.decimals ?? 18);
        if (j.stats?.hookFees != null) p.feeQ = Number(j.stats.hookFees) / 10 ** qd;
        if (typeof j.pool?.graduationTick === 'number' && !p.sqrt0) { const g = this.ix.pqAtTick(p, j.pool.graduationTick); if (g > 0) p.gradPq = g; }
        if (j.graduation?.stage === 'graduated' && j.graduation.graduatedAt && !p.grad) p.grad = Math.floor(j.graduation.graduatedAt / 1000);
      } catch (e: any) { this.stats.lastErr = 'detail ' + (e?.message || e); }
    }
  }
}
