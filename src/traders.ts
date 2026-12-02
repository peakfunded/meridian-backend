// On-demand full-history rebuild for one pool at a time: Top Traders cost basis and/or OHLCV candles
// back to pool creation. Walks every Uniswap v4 Swap log since the pool was created. Transfer logs are
// fetched only when cost basis is needed. Candle aggregation never invents prices — only real swaps,
// bucketed by block timestamp. Does not keep raw logs or rewrite the 240-trade tape. One job at a time
// so a 512MiB box stays within budget; live ingest is untouched.
import { Indexer, Pool, Pos } from './indexer';
import { CandleSet } from './candles';
import { T, V4_MANAGERS } from './config';
import { getLogsRange, withPrio, rpcBatch, Log } from './rpc';

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
const STEP = 250_000; // ~7h of 0.1s blocks; a single poolId filter is usually well under the 10k-log cap

async function ensureLogTimes(logs: Log[]) {
  const need = [...new Set(logs.filter(l => !l.blockTimestamp).map(l => l.blockNumber))];
  if (!need.length) return;
  const blocks = await rpcBatch(need.map(b => ['eth_getBlockByNumber', [b, false]] as [string, unknown[]]), 20000, 10, 4);
  const ts = new Map<string, string>();
  for (let i = 0; i < need.length; i++) {
    const t = blocks[i]?.timestamp;
    if (t) ts.set(need[i], typeof t === 'string' ? t : '0x' + Number(t).toString(16));
  }
  for (const l of logs) if (!l.blockTimestamp && ts.has(l.blockNumber)) l.blockTimestamp = ts.get(l.blockNumber);
}

export class TraderSync {
  stats = { jobs: 0, running: '', swaps: 0, lastErr: '', lastMs: 0 };
  private q: string[] = [];
  private busy = false;
  constructor(private ix: Indexer) {}

  request(p: Pool, want: { traders?: boolean; candles?: boolean } = { traders: true }) {
    if (!p.ready) return;
    if (p.traderState === 'ready') p.traderHot = Date.now();
    if (p.candleState === 'ready') p.candleHot = Date.now();
    const needT = want.traders !== false && p.traderState !== 'ready';
    const needC = !!want.candles && p.candleState !== 'ready';
    if (!needT && !needC) return;
    if (needT) p.traderState = 'loading';
    if (needC) p.candleState = 'loading';
    if (!this.q.includes(p.id) && this.stats.running !== p.id) this.q.push(p.id);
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
        // A candles request may have arrived mid-walk; re-queue if something is still marked loading.
        if ((p.traderState === 'loading' || p.candleState === 'loading') && !this.q.includes(p.id)) this.q.push(p.id);
      } catch (e: any) {
        if (p.traderState === 'loading') p.traderState = 'error';
        if (p.candleState === 'loading') p.candleState = 'error';
        this.stats.lastErr = (e?.message || e) + '';
      }
    }
    this.stats.running = '';
    this.busy = false;
  }

  private async rebuild(p: Pool): Promise<number> {
    if (!p.base || !p.cB) {
      if (p.traderState === 'loading') p.traderState = 'error';
      if (p.candleState === 'loading') p.candleState = 'error';
      return 0;
    }
    const wantT = p.traderState !== 'ready';
    const wantC = p.candleState !== 'ready';
    if (!wantT && !wantC) return p.traderSwaps || p.candleSwaps || 0;
    await this.ix.ensureTokens([p.t0, p.t1]).catch(() => {});
    const head = this.ix.head || 0;
    const from = Math.max(0, p.cB);
    const into = wantT ? new Map<string, Pos>() : null;
    const hist = wantC ? new CandleSet() : null;
    if (hist) hist.keepAll = true;
    let swaps = 0;
    for (let a = from; a <= head; a += STEP) {
      const b = Math.min(a + STEP - 1, head);
      const managers = Object.keys(V4_MANAGERS);
      const swapLogs = p.kind === 'v4'
        ? await getLogsRange({ address: managers, topics: [T.V4_SWAP, p.id] }, a, b)
        : await getLogsRange({ address: p.id, topics: [[T.V3_SWAP, T.V2_SWAP, T.VELO_SWAP]] }, a, b);
      if (!swapLogs.length) continue;
      await ensureLogTimes(swapLogs);
      const byTx = wantT
        ? this.ix.groupTransfers(await getLogsRange({ address: p.base, topics: [T.TRANSFER] }, a, b))
        : null;
      swapLogs.sort((x, y) => parseInt(x.blockNumber, 16) - parseInt(y.blockNumber, 16) || parseInt(x.logIndex, 16) - parseInt(y.logIndex, 16));
      for (const l of swapLogs) {
        const tr = this.ix.parseSwapTrade(p, l);
        if (!tr || !tr.t) continue;
        swaps++;
        if (hist) hist.apply(tr.t, tr.p, tr.pq, tr.usd, tr.qa);
        if (into && this.ix.makerFromTransfers(p, tr, byTx!.get(tr.h))) this.ix.applyPosInto(into, tr);
      }
      if (hist) { p.candleSwaps = swaps; }
      // yield so live ingest / RPC buckets can breathe
      await sleep(20);
    }
    if (into) this.ix.installPos(p, into, swaps);
    if (hist) this.ix.installCandles(p, hist, swaps);
    return swaps;
  }
}
