// On-demand full-history Top Traders rebuild for one pool at a time.
// Walks every Uniswap v4 Swap log for the pool since it was created, joins token Transfers in the
// same transactions to find the real trader, and accumulates cost basis into a fresh pos map.
// Does not keep the raw logs or change candles / the 240-trade tape. One job at a time so a 512MiB
// box stays within budget; live ingest is untouched.
import { Indexer, Pool, Pos } from './indexer';
import { T, V4_MANAGERS } from './config';
import { getLogsRange, withPrio, Log } from './rpc';

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
const STEP = 250_000; // ~7h of 0.1s blocks; a single poolId filter is usually well under the 10k-log cap

export class TraderSync {
  stats = { jobs: 0, running: '', swaps: 0, lastErr: '', lastMs: 0 };
  private q: string[] = [];
  private busy = false;
  constructor(private ix: Indexer) {}

  request(p: Pool) {
    if (!p.ready || p.traderState === 'ready' || p.traderState === 'loading') {
      if (p.traderState === 'ready') p.traderHot = Date.now();
      return;
    }
    p.traderState = 'loading';
    if (!this.q.includes(p.id)) this.q.push(p.id);
    if (!this.busy) this.loop().catch(e => { this.stats.lastErr = String(e?.message || e); this.busy = false; });
  }

  private async loop() {
    this.busy = true;
    while (this.q.length) {
      const id = this.q.shift()!;
      const p = this.ix.pools.get(id);
      if (!p?.ready) continue;
      const t0 = Date.now();
      this.stats.running = p.id;
      try {
        const n = await withPrio('live', () => this.rebuild(p));
        this.stats.jobs++; this.stats.swaps = n; this.stats.lastMs = Date.now() - t0; this.stats.lastErr = '';
      } catch (e: any) {
        p.traderState = 'error';
        this.stats.lastErr = (e?.message || e) + '';
      }
    }
    this.stats.running = '';
    this.busy = false;
  }

  private async rebuild(p: Pool): Promise<number> {
    if (!p.base || !p.cB) { p.traderState = 'error'; return 0; }
    await this.ix.ensureTokens([p.t0, p.t1]).catch(() => {});
    const head = this.ix.head || 0;
    const from = Math.max(0, p.cB);
    const into = new Map<string, Pos>();
    let swaps = 0, unmatched = 0;
    for (let a = from; a <= head; a += STEP) {
      const b = Math.min(a + STEP - 1, head);
      const managers = Object.keys(V4_MANAGERS);
      const swapLogs = p.kind === 'v4'
        ? await getLogsRange({ address: managers, topics: [T.V4_SWAP, p.id] }, a, b)
        : await getLogsRange({ address: p.id, topics: [[T.V3_SWAP, T.V2_SWAP, T.VELO_SWAP]] }, a, b);
      if (!swapLogs.length) continue;
      const xfers = await getLogsRange({ address: p.base, topics: [T.TRANSFER] }, a, b);
      const byTx = this.ix.groupTransfers(xfers);
      swapLogs.sort((x, y) => parseInt(x.blockNumber, 16) - parseInt(y.blockNumber, 16) || parseInt(x.logIndex, 16) - parseInt(y.logIndex, 16));
      for (const l of swapLogs) {
        const tr = this.ix.parseSwapTrade(p, l);
        if (!tr) continue;
        swaps++;
        if (this.ix.makerFromTransfers(p, tr, byTx.get(tr.h))) this.ix.applyPosInto(into, tr);
        else unmatched++;
      }
      // yield so live ingest / RPC buckets can breathe
      await sleep(20);
    }
    this.ix.installPos(p, into, swaps);
    return swaps;
  }
}

