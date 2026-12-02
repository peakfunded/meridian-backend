// Precomputed full-history Top Traders + OHLCV for board/Pulse coins.
// Walks every Uniswap v4 Swap log since pool creation once, persists aggregates + candles
// (Redis + disk), then incrementally catches up per new block. /traders and /candles return
// the cache immediately and never block on a walk. One job at a time so a 512MiB box stays
// within budget; live ingest is untouched except a short histLock during a rebuild.
import { Indexer, Pool, Pos } from './indexer';
import { CandleSet } from './candles';
import { BOARD_POOLS, T, V4_MANAGERS } from './config';
import { getLogsRange, withPrio, rpcBatch, Log, balanceOfData } from './rpc';
import { TradeCache } from './tradecache';

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
const STEP = 250_000; // ~7h of 0.1s blocks; a single poolId filter is usually well under the 10k-log cap
const STALE_BLOCKS = 50;
const BAL_TTL_MS = 120_000;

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
  stats = { jobs: 0, running: '', swaps: 0, lastErr: '', lastMs: 0, warmed: 0, cached: 0, balances: 0 };
  private q: string[] = [];
  private busy = false;
  private balQ: string[] = [];
  private warmedAt = 0;
  private balBusy = false;
  constructor(private ix: Indexer, private cache: TradeCache) {}

  /** After the indexer is live: restore board history and refresh balanceOf. Pulse coins load on request only (512Mi). */
  async warm() {
    const targets = this.targets();
    let cached = 0;
    for (const p of targets) {
      p.pinned = BOARD_POOLS.has(p.id);
      if (p.traderState === 'ready' && p.candleState === 'ready' && !this.stale(p)) { cached++; continue; }
      const blob = await this.cache.load(p.id);
      if (blob) {
        this.cache.install(p, blob);
        cached++;
        if (!p.balOf?.size) this.queueBalances(p, true);
        // Catch-up walks wait until Remaining has had a chance to fill and RSS is safe.
      } else if (!p.balOf?.size) {
        this.queueBalances(p, true);
      }
    }
    this.stats.cached = cached;
    this.stats.warmed = targets.length; this.warmedAt = Date.now();
    console.log(`[traders] warm targets=${targets.length} restored=${cached} queued=${this.q.length}`);
    if (!this.busy && this.q.length) this.loop().catch(e => { this.stats.lastErr = String(e?.message || e); this.busy = false; });
    setInterval(() => { this.enqueueTargets(); this.flushSaves(); for (const p of this.balanceTargets()) this.queueBalances(p); }, 15_000).unref();
  }

  /** Board coins only — pinning every Pulse pool would pin hist in RAM and OOM the 512Mi box. */
  targets(): Pool[] {
    const seen = new Set<string>();
    const out: Pool[] = [];
    const add = (p?: Pool) => { if (p?.ready && !seen.has(p.id)) { seen.add(p.id); p.pinned = p.pinned || BOARD_POOLS.has(p.id); out.push(p); } };
    for (const id of BOARD_POOLS) add(this.ix.pools.get(id) || this.ix.findPool(id));
    return out;
  }

  private rssMb() { return process.memoryUsage().rss / 1e6; }

  private enqueueTargets() {
    if (this.rssMb() > 360) return;
    if (this.warmedAt && Date.now() - this.warmedAt < 90_000) return; // let balanceOf fill first
    for (const p of this.targets()) {
      if ((p.traderState === 'ready' || p.traderState === 'partial') && !this.stale(p) && p.candleState === 'ready') continue;
      if (!this.q.includes(p.id) && this.stats.running !== p.id) this.q.push(p.id);
    }
    if (!this.busy && this.q.length) this.loop().catch(e => { this.stats.lastErr = String(e?.message || e); this.busy = false; });
  }

  private stale(p: Pool) {
    if (p.histRewalk) return true;
    const head = this.ix.head || this.ix.processed || 0;
    const tb = p.traderBlock || 0, cb = p.candleBlock || 0;
    return head - Math.min(tb || head, cb || head) > STALE_BLOCKS;
  }

  request(p: Pool, want: { traders?: boolean; candles?: boolean } = { traders: true }) {
    if (!p.ready) return;
    if (BOARD_POOLS.has(p.id)) p.pinned = true;
    // During boot, /traders must not start a genesis walk that would race the cache restore.
    if (!this.ix.ready && p.traderState !== 'ready' && p.traderState !== 'partial') return;
    if (p.traderState === 'ready' || p.traderState === 'partial') p.traderHot = Date.now();
    if (p.candleState === 'ready' || p.candleState === 'partial') p.candleHot = Date.now();
    if (want.traders !== false) this.queueBalances(p, true);
    const needT = want.traders !== false && p.traderState !== 'ready';
    const needC = !!want.candles && p.candleState !== 'ready';
    const needCatch = (p.traderState === 'ready' || p.candleState === 'ready') && this.stale(p);
    if (!needT && !needC && !needCatch) return;
    // Keep existing rows on screen: only mark loading when we have nothing to show.
    if (needT && !p.pos?.size && p.traderState !== 'partial' && p.traderState !== 'ready') p.traderState = 'loading';
    if (needC && p.candleState !== 'partial' && p.candleState !== 'ready') p.candleState = 'loading';
    if (!this.q.includes(p.id) && this.stats.running !== p.id) this.q.push(p.id);
    if (!this.busy) this.loop().catch(e => { this.stats.lastErr = String(e?.message || e); this.busy = false; });
  }

  private async loop() {
    this.busy = true;
    while (this.q.length) {
      if (this.rssMb() > 360) { console.log('[traders] defer rebuild, rss', Math.round(this.rssMb()), 'MB'); break; }
      const id = this.q.shift()!;
      const p = this.ix.pools.get(id);
      if (!p?.ready) continue;
      const t0 = Date.now();
      this.stats.running = p.id;
      try {
        const n = await withPrio('bg', () => this.rebuild(p));
        this.stats.jobs++; this.stats.swaps = n; this.stats.lastMs = Date.now() - t0; this.stats.lastErr = '';
        await this.cache.save(p);
        this.queueBalances(p);
        if ((p.traderState === 'loading' || p.candleState === 'loading' || this.stale(p)) && !this.q.includes(p.id)) this.q.push(p.id);
      } catch (e: any) {
        if (p.traderState === 'loading') p.traderState = p.pos?.size ? 'partial' : 'error';
        if (p.candleState === 'loading') p.candleState = (p.candles && p.candleSwaps) ? 'partial' : 'error';
        this.stats.lastErr = (e?.message || e) + '';
        console.log('[traders] rebuild failed', p.id, this.stats.lastErr);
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
    const to = this.ix.head || this.ix.processed || 0;
    const rewalk = !!p.histRewalk;
    const haveT = !rewalk && (p.traderState === 'ready' || p.traderState === 'partial' || !!(p.pos && p.pos.size));
    const haveC = !rewalk && (p.candleState === 'ready' || p.candleState === 'partial' || !!(p.candles && p.candles.keepAll));
    const fromT = haveT && p.traderBlock ? p.traderBlock + 1 : Math.max(0, p.cB);
    const fromC = haveC && p.candleBlock ? p.candleBlock + 1 : Math.max(0, p.cB);
    const from = Math.min(fromT, fromC);
    if (from > to) {
      if (haveT) p.traderState = 'ready';
      if (haveC) p.candleState = 'ready';
      p.histRewalk = false;
      return p.traderSwaps || p.candleSwaps || 0;
    }
    await this.ix.ensureTokens([p.t0, p.t1]).catch(() => {});
    // Rewalk builds a fresh map so the API can keep serving the previous cache until we swap it in.
    const into: Map<string, Pos> = haveT && p.pos ? p.pos : new Map();
    // Always walk into a fresh set. A restored partial set already holds live bars newer than the walk cursor, and
    // appending older swaps to it collapses them into the newest bar (poisoned prices/volume). absorb() merges by time.
    const base = haveC && p.candles && p.candles.keepAll && p.candleBlock ? p.candles : null; // no cursor => untrusted bars, rebuild from creation
    const hist = new CandleSet();
    hist.keepAll = true;
    p.histLock = true;
    if (!rewalk) p.pos = into;
    let walkT = rewalk ? 0 : (p.traderBlock || 0);
    let walkC = rewalk ? 0 : (p.candleBlock || 0);
    let swaps = haveT ? (p.traderSwaps || 0) : 0;
    let newSwaps = 0;
    try {
      for (let a = from; a <= to; a += STEP) {
        const b = Math.min(a + STEP - 1, to);
        const managers = Object.keys(V4_MANAGERS);
        const swapLogs = p.kind === 'v4'
          ? await getLogsRange({ address: managers, topics: [T.V4_SWAP, p.id] }, a, b)
          : await getLogsRange({ address: p.id, topics: [[T.V3_SWAP, T.V2_SWAP, T.VELO_SWAP]] }, a, b);
        if (swapLogs.length) {
          await ensureLogTimes(swapLogs);
          const byTx = this.ix.groupTransfers(await getLogsRange({ address: p.base, topics: [T.TRANSFER] }, a, b));
          swapLogs.sort((x, y) => parseInt(x.blockNumber, 16) - parseInt(y.blockNumber, 16) || parseInt(x.logIndex, 16) - parseInt(y.logIndex, 16));
          for (const l of swapLogs) {
            const tr = this.ix.parseSwapTrade(p, l);
            if (!tr || !tr.t) continue;
            const bn = tr.b;
            if (bn <= walkC && bn <= walkT) continue;
            newSwaps++; swaps++;
            if (bn > walkC) hist.apply(tr.t, tr.p, tr.pq, tr.usd, tr.qa);
            if (bn > walkT && this.ix.makerFromTransfers(p, tr, byTx.get(tr.h))) this.ix.applyPosInto(into, tr);
          }
        }
        walkT = b; walkC = b;
        if (!rewalk) {
          p.traderSwaps = swaps;
          p.candleSwaps = swaps;
          p.traderBlock = b; p.candleBlock = b; // last fully walked block, never the live head
          if (p.traderState !== 'ready') p.traderState = into.size ? 'partial' : p.traderState;
          p.candleState = p.candleState === 'ready' ? 'ready' : 'partial';
        }
        if (this.rssMb() > 450) {
          console.log('[traders] pause walk, rss', Math.round(this.rssMb()), 'MB', p.id, 'at', b);
          // Stay partial with a walkedTo cursor so we can resume; never mark complete.
          p.traderState = into.size ? 'partial' : p.traderState;
          p.candleState = 'partial';
          p.traderBlock = walkT; p.candleBlock = walkC;
          p.traderSwaps = swaps; p.candleSwaps = swaps;
          if (rewalk) { p.pos = into; p.makers = new Set(into.keys()); }
          if (base) { base.absorb(hist); base.heal(); p.candles = base; } else if (!p.candles || !p.candles.keepAll) { hist.mergeLiveTail(p.candles || new CandleSet()); p.candles = hist; } else p.candles.absorb(hist);
          return swaps;
        }
        await sleep(20);
      }
      p.traderBlock = to;
      p.candleBlock = to;
      p.histRewalk = false;
      this.ix.installPos(p, into, swaps, to);
      if (base) {
        base.absorb(hist); base.heal(); p.candles = base;
        p.candleState = 'ready'; p.candleSwaps = swaps; p.candleHot = Date.now(); p.candleBlock = to;
      } else this.ix.installCandles(p, hist, swaps, to);
    } finally {
      this.ix.replayLiveBuf(p);
    }
    return swaps;
  }

  /** Board coins plus anything a client just opened/prefetched — not the entire Pulse list. */
  balanceTargets(): Pool[] {
    const now = Date.now();
    const out: Pool[] = [];
    const seen = new Set<string>();
    const add = (p?: Pool) => { if (p?.pos?.size && p.base && !seen.has(p.id)) { seen.add(p.id); out.push(p); } };
    for (const id of BOARD_POOLS) add(this.ix.pools.get(id) || this.ix.findPool(id));
    for (const p of this.ix.pools.values()) if (p.traderHot && now - p.traderHot < 30 * 60_000) add(p);
    return out;
  }

  queueBalances(p: Pool, front = false) {
    if (!p.base || !p.pos?.size) return;
    if (p.balOfAt && Date.now() - p.balOfAt < BAL_TTL_MS) return;
    this.balQ = this.balQ.filter(id => id !== p.id);
    if (front) this.balQ.unshift(p.id); else this.balQ.push(p.id);
    if (!this.balBusy) this.balLoop().catch(e => { this.balBusy = false; this.stats.lastErr = 'balances ' + String((e as any)?.message || e); });
  }

  private async balLoop() {
    this.balBusy = true;
    while (this.balQ.length) {
      const id = this.balQ.shift()!;
      const p = this.ix.pools.get(id);
      if (p) {
        await this.refreshBalances(p).catch(e => { this.stats.lastErr = 'balances ' + String((e as any)?.message || e); });
        if (p.balOf?.size) await this.cache.save(p);
      }
      await sleep(30);
    }
    this.balBusy = false;
  }

  /** Current ERC-20 balanceOf for the wallets we will show. Never substitutes bought-sold. */
  async refreshBalances(p: Pool) {
    if (!p.base || !p.pos?.size) return;
    const tok = this.ix.tokens.get(p.base);
    const dec = tok?.dec ?? 18;
    const excl = new Set<string>();
    const wallets = this.ix.topTraders(p, 'pnl', 200).map(t => t.wallet).filter(w => !excl.has(w));
    if (!wallets.length) return;
    const bal = p.balOf || (p.balOf = new Map());
    // 4-wide batches: a 20-item public batch only ships when the 23 token bucket is full, so it
    // starves behind a history walk and can hang balLoop indefinitely.
    for (let i = 0; i < wallets.length; i += 4) {
      const chunk = wallets.slice(i, i + 4);
      const res = await withPrio('live', () => rpcBatch(chunk.map(a => ['eth_call', [{ to: p.base, data: balanceOfData(a) }, 'latest']] as [string, unknown[]]), 8000, 4, 2));
      for (let j = 0; j < chunk.length; j++) {
        const raw = res[j];
        if (typeof raw !== 'string' || raw === '0x') continue;
        try {
          const n = Number(BigInt(raw)) / 10 ** dec;
          if (Number.isFinite(n) && n >= 0) bal.set(chunk[j], n);
        } catch {}
      }
    }
    p.balOfAt = Date.now();
    p.balOfBlock = this.ix.head || this.ix.processed || 0;
    this.stats.balances++;
  }

  private saving = new Set<string>();
  private flushSaves() {
    for (const p of this.targets()) {
      if (!p.pos?.size || this.saving.has(p.id)) continue;
      if (!(p.traderState === 'ready' || p.traderState === 'partial')) continue;
      this.saving.add(p.id);
      this.cache.save(p).finally(() => this.saving.delete(p.id));
    }
  }
}
