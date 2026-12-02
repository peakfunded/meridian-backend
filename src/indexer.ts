import { EventEmitter } from 'events';
import {
  T, V4_MANAGERS, V4_HOOKS, FACTORIES, Kind, LIVE_TOPICS, NATIVE, QUOTES, STABLES, HYPE_LIKE, MONTRA_LAUNCHER,
  BACKFILL_BLOCKS, POLL_MS, PULSE, WHYPE, ELEOS_LAUNCHER, MONTRA_HOOK, MONTRA_GRAD_TICKS, RPC_WSS, WS_SUB_HEADS, WS_COALESCE_MS, RECON_MS, TRANSFER_POLL_MS,
  BOARD_POOLS,
} from './config';
import { ChainWS } from './chainws';
import { rpcPhase, markLive, withPrio } from './rpc';
import { rpc, rpcBatch, getLogsRange, Log, word, u, sN, s256, addr, decodeString, SEL, balanceOfData, hex } from './rpc';
import { CandleSet, Bar } from './candles';
import { holdState, pnlPct } from './holdstate';
import { publicImageUrl, imageFromTokenUri, dexscreenerImages, geckoImages, fetchIpfs, ipfsCid, ImgCache, montraImage } from './media';

const Q96 = 2 ** 96;
const PUBLIC_BASE = (process.env.PUBLIC_URL || '').replace(/\/$/, '');
const DEAD = new Set([NATIVE, '0x000000000000000000000000000000000000dead']);
const nowS = () => Math.floor(Date.now() / 1000);

export interface Token { a: string; name: string | null; symbol: string | null; dec: number; supply: number; ok: boolean; supAt?: number; tries?: number;
  image: string | null; imageUri: string | null; tokenUri: string | null; creator: string | null; imgSrc?: string; imgTried?: number; socials?: any; }
export interface Trade { t: number; b: number; li: number; h: string; side: 'buy' | 'sell'; qa: number; ba: number; usd: number; p: number; pq: number; mk: string | null; seen: number; }
export interface Pos { b: number; s: number; bu: number; su: number; nb: number; ns: number; first: number; last: number; }
interface Minute { m: number; vol: number; b: number; s: number; bv: number; sv: number; }

export interface Pool {
  id: string; kind: Kind; dex: string; lp: string | null; src: string; // src = PoolManager or factory
  t0: string; t1: string; fee: number; ts: number; hooks: string | null;
  cB: number; cT: number; // created block / timestamp(sec)
  creator: string | null; creatorTried?: boolean;
  base?: string; quote?: string; baseIs0?: boolean; ready?: boolean; excluded?: boolean;
  sqrtP?: number; L?: number; r0?: number; r1?: number; // raw state
  rr0?: number; rr1?: number; realOk?: boolean; // v4 real reserves (raw), tracked from Initialize onwards
  pq: number; pu: number; mc: number; liq: number; lastT: number; lastB: number;
  mins?: Minute[]; candles?: CandleSet; trades?: Trade[]; makers?: Set<string>; pos?: Map<string, Pos>; buys?: number; sells?: number;
  migAt?: number; seenMs?: number;
  grad?: number; sqrt0?: number; mprog?: number; feeQ?: number; feeAt?: number; gradPq?: number; pending?: Log[]; announce?: boolean; traderState?: 'loading' | 'ready' | 'error' | 'partial'; traderSwaps?: number; traderHot?: number; traderBlock?: number; candleState?: 'loading' | 'ready' | 'error' | 'partial'; candleSwaps?: number; candleHot?: number; candleBlock?: number; pinned?: boolean; histLock?: boolean; liveBuf?: Trade[]; balOf?: Map<string, number>; balOfAt?: number; balOfBlock?: number; histRewalk?: boolean; // grad*: Montra launchpad graduation; remaining balances are balanceOf only; histRewalk = full rebuild of a lastB-contaminated cache
}

interface Holders { hint: number; bal: Map<string, bigint>; state: 'queued' | 'loading' | 'ready' | 'failed'; buf: Log[]; count: number; top10: number | null; topAt: number; }

export class Indexer extends EventEmitter {
  pools = new Map<string, Pool>();
  tokens = new Map<string, Token>();
  montra = new Map<string, { token: string; creator: string }>(); // poolId -> launch
  holders = new Map<string, Holders>();
  quoteUsd = new Map<string, number>([[STABLES.values().next().value as string, 1]]);
  anchor = new Map<string, Map<string, { usd: number; w: number; t: number }>>();
  head = 0; processed = 0; ready = false; startedAt = Date.now();
  lat = { pollMs: 0, lastLagBlocks: 0, polls: 0, logs: 0, lastBlockSeenMs: 0, samples: [] as number[], mode: 'starting' as 'starting' | 'wss' | 'http-poll', wsLogs: 0, gapFills: 0, gapLogs: 0, recons: 0, reconMissed: 0, transferPolls: 0 };
  cws: ChainWS | null = null;
  private tokenWait = new Map<string, Promise<void>>();
  private makerQueue: { pool: Pool; tr: Trade }[] = [];
  private holderQueue: string[] = [];
  holderAddrs = 0; holderStats = { ready: 0, failed: 0 };
  holderReport() { let live = 0; for (const h of this.holders.values()) if (h.state === 'ready') live += h.bal.size; return { tracked: this.holders.size, queued: this.holderQueue.length, ...this.holderStats, addrs: live, budget: HOLDER_MAX_ADDRS }; }

  constructor() { super(); for (const s of STABLES) this.quoteUsd.set(s, 1); this.setMaxListeners(0); }

  hypeUsd() { return this.quoteUsd.get(NATIVE) || this.quoteUsd.get(WHYPE) || 0; }

  // ---------------- registry ----------------
  private regV4(l: Log): Pool | null {
    const pm = l.address.toLowerCase();
    if (!V4_MANAGERS[pm]) return null;
    const id = l.topics[1].toLowerCase();
    if (this.pools.has(id)) return this.pools.get(id)!;
    const hooks = addr(word(l.data, 2));
    const p: Pool = {
      id, kind: 'v4', dex: V4_MANAGERS[pm], lp: V4_HOOKS[hooks] || null, src: pm,
      t0: addr(l.topics[2]), t1: addr(l.topics[3]), fee: Number(u(word(l.data, 0))), ts: Number(sN(word(l.data, 1), 24)), hooks,
      cB: parseInt(l.blockNumber, 16), cT: parseInt(l.blockTimestamp || '0', 16), creator: null,
      sqrtP: Number(u(word(l.data, 3))), sqrt0: Number(u(word(l.data, 3))), L: 0, pq: 0, pu: 0, mc: 0, liq: 0, lastT: 0, lastB: 0,
    };
    const m = this.montra.get(id); if (m) { p.creator = m.creator; p.lp = 'Montra'; }
    const g = this.pendingGrad.get(id); if (g) { p.grad = g; p.mprog = 10000; this.pendingGrad.delete(id); }
    this.pools.set(id, p); return p;
  }
  private regFactory(l: Log): Pool | null {
    const f = l.address.toLowerCase(); const fx = FACTORIES[f]; if (!fx) return null;
    const [dex, kind] = fx; const t0 = addr(l.topics[1]), t1 = addr(l.topics[2]);
    let id: string, fee = 0, ts = 0;
    const tp = l.topics[0];
    if (tp === T.V3_POOL) { fee = Number(u(l.topics[3])); ts = Number(sN(word(l.data, 0), 24)); id = addr(word(l.data, 1)); }
    else if (tp === T.AERO_CL_POOL) { ts = Number(sN(l.topics[3], 24)); id = addr(word(l.data, 0)); }
    else if (tp === T.V2_PAIR) { id = addr(word(l.data, 0)); fee = 3000; }
    else { id = addr(word(l.data, 0)); fee = 0; } // solidly / velo: (stable indexed) pair, uint
    if (this.pools.has(id)) return this.pools.get(id)!;
    const p: Pool = { id, kind: kind === 'solidly' ? 'solidly' : kind, dex, lp: null, src: f, t0, t1, fee, ts, hooks: null,
      cB: parseInt(l.blockNumber, 16), cT: parseInt(l.blockTimestamp || '0', 16), creator: null, pq: 0, pu: 0, mc: 0, liq: 0, lastT: 0, lastB: 0 };
    this.pools.set(id, p); return p;
  }
  launchMeta = new Map<string, { image?: string | null; creator?: string; socials?: any; desc?: string }>();
  private regEleos(l: Log) {
    if (l.address.toLowerCase() !== ELEOS_LAUNCHER || l.topics.length < 4) return;
    const token = addr(l.topics[1]), creator = addr(l.topics[2]), pid = l.topics[3].toLowerCase();
    let meta: any = null;
    try { const txt = Buffer.from(l.data.slice(2), 'hex').toString('utf8'); const i = txt.indexOf('{"'), j = txt.lastIndexOf('}'); if (i >= 0 && j > i) meta = JSON.parse(txt.slice(i, j + 1)); } catch {}
    const img = meta?.image || meta?.image_url || null;
    const socials = meta ? { websites: meta.website ? [{ url: meta.website }] : [], socials: [meta.twitter && { type: 'twitter', url: meta.twitter }, meta.telegram && { type: 'telegram', url: meta.telegram }].filter(Boolean) } : null;
    this.launchMeta.set(token, { image: img, creator, socials, desc: meta?.description });
    const t = this.tokens.get(token); if (t) this.applyLaunchMeta(t);
    const p = this.pools.get(pid); if (p) { p.creator = creator; p.lp = p.lp || 'Eleos'; }
  }
  private applyLaunchMeta(t: Token) {
    const m = this.launchMeta.get(t.a); if (!m) return;
    if (m.image && !t.image) { t.imageUri = m.image; t.image = publicImageUrl(m.image); t.imgSrc = 'onchain:launch'; this.warmImage(t); }
    if (m.creator && !t.creator) t.creator = m.creator;
    if (m.socials && !t.socials) t.socials = m.socials;
  }
  private regMontra(l: Log) {
    if (l.address.toLowerCase() !== MONTRA_LAUNCHER) return;
    const token = addr(l.topics[1]), creator = addr(l.topics[2]), pid = l.topics[3].toLowerCase();
    this.montra.set(pid, { token, creator });
    const p = this.pools.get(pid); if (p) { p.creator = creator; p.lp = 'Montra'; }
  }

  /** Full-history scan of pool-creation events from whitelisted PoolManagers/factories. */
  async scanRegistry(to: number) {
    const t0 = Date.now();
    const step = 1_000_000; const jobs: Promise<void>[] = [];
    const ranges: [number, number][] = [];
    for (let s = 0; s <= to; s += step) ranges.push([s, Math.min(to, s + step - 1)]);
    const fetchAll = async (filter: any) => {
      const out: Log[] = []; let i = 0;
      await Promise.all(Array.from({ length: 6 }, async () => { while (i < ranges.length) { const [a, b] = ranges[i++]; out.push(...await getLogsRange(filter, a, b)); } }));
      return out.sort(cmpLog);
    };
    const fac = await fetchAll({ address: Object.keys(FACTORIES), topics: [[T.V3_POOL, T.AERO_CL_POOL, T.V2_PAIR, T.SOLIDLY_PAIR, T.VELO_POOL]] });
    for (const l of fac) this.regFactory(l);
    const m: Log[] = [], v4: Log[] = []; void jobs;
    console.log(`[registry] montra=${m.length} v4=${v4.length} v2/v3=${fac.length} pools=${this.pools.size} in ${Date.now() - t0}ms`);
  }

  private v4Missing = new Set<string>();
  private v4Pending = new Map<string, Log[]>();
  /** Look up Initialize events for v4 pool ids we have not seen (pools older than our window). */
  async resolveV4(ids: string[]) {
    ids = [...new Set(ids)].filter(id => !this.pools.has(id) && !this.v4Missing.has(id));
    const chunks: string[][] = []; for (let i = 0; i < ids.length; i += 80) chunks.push(ids.slice(i, i + 80));
    let ci = 0;
    await Promise.all(Array.from({ length: Math.min(4, chunks.length) }, async () => {
      while (ci < chunks.length) {
        const chunk = chunks[ci++]; let logs: Log[] = [];
        try { logs = await rpc<Log[]>('eth_getLogs', [{ fromBlock: '0x0', toBlock: 'latest', address: Object.keys(V4_MANAGERS), topics: [T.V4_INIT, chunk] }], 20000); }
        catch { try { logs = await getLogsRange({ address: Object.keys(V4_MANAGERS), topics: [T.V4_INIT, chunk] }, 0, this.head || parseInt(await rpc<string>('eth_blockNumber'), 16)); } catch { continue; } }
        for (const l of logs) this.regV4(l);
        for (const id of chunk) if (!this.pools.has(id)) this.v4Missing.add(id);
      }
    }));
  }

  // ---------------- tokens ----------------
  async ensureTokens(addrs: string[]) {
    const now = Date.now();
    const stale = (t: Token | undefined) => !t || (!t.ok && (t.tries || 0) < 4 && now - (t.supAt || 0) > 5000);
    const need = [...new Set(addrs)].filter(a => stale(this.tokens.get(a)) && !this.tokenWait.has(a));
    if (need.length) {
      const job = (async () => {
        const rest = need.filter(a => a !== NATIVE);
        for (const a of need) if (a === NATIVE) this.tokens.set(a, { a, name: 'Hyperliquid', symbol: 'HYPE', dec: 18, supply: 0, ok: true, image: null, imageUri: null, tokenUri: null, creator: null });
        const sels = [SEL.name, SEL.symbol, SEL.decimals, SEL.totalSupply, SEL.logo, SEL.tokenURI, SEL.creator];
        const calls: [string, unknown[]][] = [];
        for (const a of rest) for (const s of sels) calls.push(['eth_call', [{ to: a, data: s }, 'latest']]);
        let res: any[] = [];
        try { res = await rpcBatch(calls, 8000, 4, 16); } catch { res = []; }
        rest.forEach((a, k) => {
          const [n, s, d, ts, logo, turi, cr] = res.slice(k * 7, k * 7 + 7);
          const prev = this.tokens.get(a);
          const dec0 = d && d !== '0x' ? Number(u(d.slice(2, 66))) : NaN;
          const dec = isFinite(dec0) && dec0 <= 36 ? dec0 : prev?.dec ?? 18;
          const logoUri = decodeString(logo); const tokenUri = decodeString(turi);
          const tok: Token = {
            a, name: decodeString(n) ?? prev?.name ?? null, symbol: decodeString(s) ?? prev?.symbol ?? null, dec,
            supply: ts && ts !== '0x' ? Number(u(ts.slice(2, 66))) / 10 ** dec : prev?.supply || 0,
            ok: !!(s && n && d && ts), supAt: Date.now(), tries: (prev?.tries || 0) + 1,
            imageUri: logoUri || prev?.imageUri || null, tokenUri: tokenUri || prev?.tokenUri || null,
            image: publicImageUrl(logoUri) || prev?.image || null, imgSrc: logoUri ? 'onchain:logo' : prev?.imgSrc,
            creator: cr && cr.length >= 66 && /^0x0{24}/.test(cr) && !/^0x0+$/.test(cr) ? addr(cr) : prev?.creator || null,
          };
          this.tokens.set(a, tok);
          this.applyLaunchMeta(tok);
          if (tok.image) this.warmImage(tok);
        });
      })();
      for (const a of need) this.tokenWait.set(a, job);
      try { await job; } finally { for (const a of need) this.tokenWait.delete(a); }
    }
    await Promise.all(addrs.map(a => this.tokenWait.get(a)).filter(Boolean));
  }

  // ---------------- images ----------------
  imgCache = new ImgCache();
  private warmImage(t: Token) {
    const cid = ipfsCid(t.imageUri || t.image || ''); if (!cid || this.imgCache.get(t.a)) return;
    fetchIpfs(cid).then(r => { if (r && /^image\//.test(r.type)) this.imgCache.set(t.a, r); }).catch(() => {});
  }
  /** Resolve an image for a token (tokenURI JSON fallback). Resolves within capMs (may finish later). */
  async resolveImage(a: string, capMs = 1000): Promise<void> {
    const t = this.tokens.get(a); if (!t || t.image || !t.tokenUri || (t.imgTried || 0) >= 2) return;
    t.imgTried = (t.imgTried || 0) + 1;
    const job = imageFromTokenUri(t.tokenUri).then(img => { if (img && !t.image) { t.imageUri = img; t.image = publicImageUrl(img); t.imgSrc = 'onchain:tokenURI'; this.warmImage(t); } });
    await Promise.race([job, sleep(capMs)]);
  }
  /** Enrich visible tokens lacking images from DexScreener, then GeckoTerminal. */
  async imageWorker(visible: () => string[]) {
    const tried = new Map<string, number>();
    for (;;) {
      await sleep(15000);
      try {
        const need = visible().filter(a => { const t = this.tokens.get(a); return t && !t.image && Date.now() - (tried.get(a) || 0) > 120_000; }).slice(0, 60);
        if (!need.length) continue; for (const a of need) tried.set(a, Date.now());
        for (const a of need) await this.resolveImage(a, 3000);
        const leftM = need.filter(a => !this.tokens.get(a)!.image);
        for (const a of leftM.slice(0, 20)) { const img = await montraImage(a); const t = this.tokens.get(a)!; if (img && !t.image) { t.image = img; t.imgSrc = 'montra-api'; } }
        const left = need.filter(a => !this.tokens.get(a)!.image);
        const ds = await dexscreenerImages(left);
        for (const [a, v] of ds) { const t = this.tokens.get(a); if (t) { t.socials = v.socials; if (v.image && !t.image) { t.image = v.image; t.imgSrc = 'dexscreener'; } } }
        const left2 = left.filter(a => !this.tokens.get(a)!.image);
        if (left2.length) { const gk = await geckoImages(left2); for (const [a, img] of gk) { const t = this.tokens.get(a); if (t && !t.image) { t.image = img; t.imgSrc = 'geckoterminal'; } } }
      } catch (e: any) { console.log('[images]', e.message); }
    }
  }

  /** Decimals for a token, or null if metadata is missing — never throw. */
  private tokenDec(a: string | undefined | null): number | null {
    if (!a) return null;
    const t = this.tokens.get(a);
    return t && Number.isFinite(t.dec) ? t.dec : null;
  }

  /** Resolve base/quote orientation once token metadata is known. */
  prepare(p: Pool): boolean {
    if (p.ready) return true;
    const a = this.tokens.get(p.t0), b = this.tokens.get(p.t1);
    if (!a || !b) return false;
    const qa = QUOTES.indexOf(p.t0), qb = QUOTES.indexOf(p.t1);
    let baseIs0: boolean;
    if (qa < 0 && qb < 0) baseIs0 = true; // neither is a known quote — treat token1 as quote
    else if (qa < 0) baseIs0 = true; else if (qb < 0) baseIs0 = false; else baseIs0 = qa > qb;
    p.baseIs0 = baseIs0; p.base = baseIs0 ? p.t0 : p.t1; p.quote = baseIs0 ? p.t1 : p.t0;
    p.excluded = (qa >= 0 && qb >= 0) || (qa < 0 && qb < 0); // quote/quote anchors & exotic pairs are not shown in Pulse
    p.mins = []; p.candles = new CandleSet(); p.trades = []; p.makers = new Set(); p.pos = new Map(); p.buys = 0; p.sells = 0;
    p.ready = true;
    if (p.sqrtP && p.cT > nowS() - BACKFILL_BLOCKS / 10) { const pq = this.priceFromSqrt(p, p.sqrtP); if (pq > 0) { p.pq = pq; p.pu = pq * (this.quoteUsd.get(p.quote) || 0); this.mark(p); p.candles.seed(p.pu, p.pq); } }
    return true;
  }

  private priceFromSqrt(p: Pool, sqrtP: number): number {
    const d0 = this.tokenDec(p.t0), d1 = this.tokenDec(p.t1);
    if (d0 == null || d1 == null) return 0;
    const r = sqrtP / Q96; const p1per0 = r * r * 10 ** (d0 - d1);
    if (!isFinite(p1per0) || p1per0 <= 0) return 0;
    return p.baseIs0 ? p1per0 : 1 / p1per0;
  }

  private mark(p: Pool) { // MC & liquidity
    const bt = this.tokens.get(p.base!); const qu = this.quoteUsd.get(p.quote!) || 0;
    const d0 = this.tokenDec(p.t0), d1 = this.tokenDec(p.t1);
    if (!bt || d0 == null || d1 == null) return;
    p.mc = bt.supply * p.pu;
    let quoteReserve = 0; // human units
    if (p.kind === 'v2' || p.kind === 'solidly') {
      if (p.r0 !== undefined) quoteReserve = p.baseIs0 ? p.r1! / 10 ** d1 : p.r0 / 10 ** d0;
    } else if (p.realOk && (p.rr0 || p.rr1)) { // v4 pool tracked since Initialize: real reserves, both sides at market
      const r0 = (p.rr0 || 0) / 10 ** d0, r1 = (p.rr1 || 0) / 10 ** d1;
      const baseAmt = p.baseIs0 ? r0 : r1, quoteAmt = p.baseIs0 ? r1 : r0;
      p.liq = baseAmt * p.pu + quoteAmt * qu;
      return;
    } else if (p.L && p.sqrtP) { // active virtual reserves: x = L/sqrtP, y = L*sqrtP
      const r = p.sqrtP / Q96;
      quoteReserve = p.baseIs0 ? (p.L * r) / 10 ** d1 : (p.L / r) / 10 ** d0;
    }
    p.liq = 2 * quoteReserve * qu;
  }

  // ---------------- anchor (quote USD) prices ----------------
  private updAnchor(p: Pool, tsSec: number) {
    if (!p.excluded || !p.pq || !p.base || !p.quote) return;
    if (!QUOTES.includes(p.base) || !QUOTES.includes(p.quote)) return;
    if (STABLES.has(p.base) && STABLES.has(p.quote)) return;
    if (HYPE_LIKE.has(p.base) && HYPE_LIKE.has(p.quote)) return;
    let target: string, usd: number;
    if (STABLES.has(p.base)) { target = p.quote; usd = (this.quoteUsd.get(p.base) || 1) / p.pq; } // e.g. USDC/WHYPE -> HYPE = 1/pq
    else { const qu = this.quoteUsd.get(p.quote); if (!qu) return; target = p.base; usd = p.pq * qu; }
    if (STABLES.has(target) || !isFinite(usd) || usd <= 0) return;
    const w = Math.max(p.liq, 1);
    if (w < 5000 && this.quoteUsd.has(target)) return; // ignore dust pools once a price exists
    // HYPE must come from stable pairs only (avoid circularity through KNTQ/MONTRA)
    if (HYPE_LIKE.has(target) && !STABLES.has(p.base) && !STABLES.has(p.quote)) return;
    let m = this.anchor.get(target); if (!m) this.anchor.set(target, m = new Map());
    m.set(p.id, { usd, w, t: tsSec });
    const arr = [...m.values()].filter(x => tsSec - x.t < 3600).sort((a, b) => a.usd - b.usd);
    if (!arr.length) return;
    const tot = arr.reduce((s, x) => s + x.w, 0); let acc = 0, med = arr[0].usd;
    for (const x of arr) { acc += x.w; if (acc >= tot / 2) { med = x.usd; break; } }
    if (HYPE_LIKE.has(target)) { for (const h of HYPE_LIKE) this.quoteUsd.set(h, med); } else this.quoteUsd.set(target, med);
  }

  async seedAnchors() {
    // Seed HYPE/USD from deepest v3 USDC/WHYPE pools' slot0 so historical USD values are sane before the first anchor swap.
    const seeds = ['0xd329b88ba62483918c3f6c9421178345cf9eebc2', '0x97796d80b6a1db78632f7451196b04f307329eb6'];
    for (const id of seeds) {
      const p = this.pools.get(id); if (!p) continue;
      await this.ensureTokens([p.t0, p.t1]); if (!this.prepare(p)) continue;
      const s = await rpc<string>('eth_call', [{ to: id, data: SEL.slot0 }, 'latest']).catch(() => null);
      if (!s) continue;
      const pq = this.priceFromSqrt(p, Number(u(s.slice(2, 66))));
      const qu = this.quoteUsd.get(p.quote!) || 0;
      if (STABLES.has(p.base!)) { const hype = 1 / pq; if (hype > 0) { for (const h of HYPE_LIKE) this.quoteUsd.set(h, hype); } }
      else if (qu) for (const h of HYPE_LIKE) this.quoteUsd.set(h, pq * qu);
      if (this.hypeUsd()) break;
    }
    // MONTRA / KNTQ seeds via their deepest WHYPE v3 pools
    for (const id of ['0xde07161f99a7c01c56f602e73f31918cbdac9bbc', '0xfaaf52394737a2cca1853798e5641a6d8e7e4d92']) {
      const p = this.pools.get(id); if (!p) continue;
      await this.ensureTokens([p.t0, p.t1]); if (!this.prepare(p)) continue;
      const s = await rpc<string>('eth_call', [{ to: id, data: SEL.slot0 }, 'latest']).catch(() => null);
      if (!s) continue; const pq = this.priceFromSqrt(p, Number(u(s.slice(2, 66))));
      const qu = this.quoteUsd.get(p.quote!) || 0; if (pq && qu) this.quoteUsd.set(p.base!, pq * qu);
    }
    console.log('[anchors] seeded', Object.fromEntries(this.quoteUsd));
  }

  // ---------------- log processing ----------------
  /** Process an ordered batch of logs. live=true emits realtime events. */
  tokPending = new Map<string, Log[]>();
  async processLogs(logs: Log[], live: boolean, seenAt?: number, extra?: Pool[]) {
    const seen = seenAt || Date.now();
    // unknown v4 pools (created before our window): resolve their Initialize first
    const unknown = new Set<string>();
    for (const l of logs) { const t = l.topics[0]; if ((t === T.V4_SWAP || t === T.V4_MODLIQ) && V4_MANAGERS[l.address.toLowerCase()]) { const id = l.topics[1].toLowerCase(); if (!this.pools.has(id) && !this.v4Missing.has(id)) unknown.add(id); } }
    const inits = new Set(logs.filter(l => l.topics[0] === T.V4_INIT).map(l => l.topics[1].toLowerCase()));
    for (const id of inits) unknown.delete(id);
    if (unknown.size) {
      if (!live) await this.resolveV4([...unknown]);
      else {
        // defer this pool's logs (keeps per-pool ordering) without blocking the live loop
        const fresh: string[] = [];
        const keep: Log[] = [];
        for (const l of logs) {
          const id = (l.topics[0] === T.V4_SWAP || l.topics[0] === T.V4_MODLIQ) ? l.topics[1].toLowerCase() : '';
          if (id && (unknown.has(id) || this.v4Pending.has(id))) { let b = this.v4Pending.get(id); if (!b) { this.v4Pending.set(id, b = []); fresh.push(id); } b.push(l); }
          else keep.push(l);
        }
        logs = keep;
        if (fresh.length) withPrio('critical', () => this.resolveV4(fresh)).then(async () => {
          for (const id of fresh) { const buf = this.v4Pending.get(id) || []; this.v4Pending.delete(id); if (buf.length && this.pools.has(id)) await this.processLogs(buf, true, seen); }
        }).catch(() => { for (const id of fresh) this.v4Pending.delete(id); });
      }
    } else if (live && this.v4Pending.size) {
      logs = logs.filter(l => { const id = (l.topics[0] === T.V4_SWAP || l.topics[0] === T.V4_MODLIQ) ? l.topics[1].toLowerCase() : ''; if (id && this.v4Pending.has(id)) { this.v4Pending.get(id)!.push(l); return false; } return true; });
    }
    const newPools: Pool[] = [];
    // 1) registry events first (a pool's Initialize precedes its swaps by logIndex anyway)
    for (const l of logs) {
      const t = l.topics[0];
      if (t === T.MONTRA_LAUNCH) this.regMontra(l);
      else if (t === T.ELEOS_LAUNCH) this.regEleos(l);
      else if (t === T.MONTRA_GRAD) this.onGrad(l);
      else if (t === T.V4_INIT) { if (!this.pools.has(l.topics[1].toLowerCase())) { const p = this.regV4(l); if (p) { p.seenMs = seen; p.realOk = true; p.rr0 = 0; p.rr1 = 0; newPools.push(p); } } }
      else if (t === T.V3_POOL || t === T.AERO_CL_POOL || t === T.V2_PAIR || t === T.SOLIDLY_PAIR || t === T.VELO_POOL) {
        const before = this.pools.size; const p = this.regFactory(l); if (p && this.pools.size > before) { p.seenMs = seen; newPools.push(p); }
      }
    }
    // 2) token metadata for every pool touched in this batch
    const touched = new Set<Pool>();
    for (const l of logs) { const p = this.poolOf(l); if (p) touched.add(p); }
    for (const p of newPools) touched.add(p);
    if (live) for (const p of newPools) p.announce = true;
    const needTok: string[] = [];
    for (const p of touched) if (!p.ready) needTok.push(p.t0, p.t1);
    if (live) {
      // never block the live queue on token metadata: park logs of pools whose tokens are still unknown,
      // fetch metadata (critical lane) and replay them in order once it lands; everything else flows on.
      const known = (a: string) => { const t = this.tokens.get(a); return !!t && (t.ok || (t.tries || 0) >= 4 || Date.now() - (t.supAt || 0) <= 5000); };
      const park = new Set<string>();
      for (const p of touched) if (!p.ready && (!known(p.t0) || !known(p.t1) || this.tokPending.has(p.id))) park.add(p.id);
      for (const id of this.tokPending.keys()) park.add(id);
      if (park.size) {
        const keep: Log[] = []; const fresh: Pool[] = [];
        for (const l of logs) {
          const p = this.isRegistry(l) ? undefined : this.poolOf(l);
          if (p && park.has(p.id)) { let b = this.tokPending.get(p.id); if (!b) { this.tokPending.set(p.id, b = []); fresh.push(p); } b.push(l); }
          else keep.push(l);
        }
        for (const p of newPools) if (park.has(p.id) && !this.tokPending.has(p.id)) { this.tokPending.set(p.id, []); fresh.push(p); }
        logs = keep;
        for (const p of [...touched]) if (park.has(p.id)) touched.delete(p);
        if (fresh.length) {
          this.ensureTokens(fresh.flatMap(p => [p.t0, p.t1])).catch(() => {}).then(() => this.enqueue(async () => {
            const replay: Log[] = []; const pools: Pool[] = [];
            for (const p of fresh) { replay.push(...(this.tokPending.get(p.id) || [])); this.tokPending.delete(p.id); pools.push(p); }
            replay.sort(cmpLog); await this.processLogs(replay, true, seen, pools);
          }));
        }
        needTok.length = 0; for (const p of touched) if (!p.ready) needTok.push(p.t0, p.t1);
      }
    }
    for (const p of extra || []) touched.add(p);
    if (needTok.length) await this.ensureTokens(needTok);
    for (const p of touched) this.prepare(p);
    // 3) state events in order
    const swapsOut: { p: Pool; tr: Trade; bars: Record<string, { usd: Bar; nat: Bar }> }[] = [];
    for (const l of logs) {
      const t = l.topics[0];
      if (t === T.TRANSFER) { this.onTransfer(l); continue; }
      const p = this.poolOf(l); if (!p || !p.ready) continue;
      if (t === T.V4_MODLIQ) {
        const dl = Number(s256(word(l.data, 2))); const tl = Number(sN(word(l.data, 0), 24)), tu = Number(sN(word(l.data, 1), 24));
        if (p.sqrtP) {
          const sp = p.sqrtP / Q96; const tick = Math.log(sp * sp) / Math.log(1.0001); if (tick >= tl && tick < tu) p.L = Math.max(0, (p.L || 0) + dl);
          if (p.realOk) { // Uniswap liquidity math: token amounts for dl over [tl,tu) at current price
            const sa = Math.sqrt(1.0001 ** tl), sb = Math.sqrt(1.0001 ** tu); let a0 = 0, a1 = 0;
            if (sp <= sa) a0 = dl * (sb - sa) / (sa * sb); else if (sp >= sb) a1 = dl * (sb - sa); else { a0 = dl * (sb - sp) / (sp * sb); a1 = dl * (sp - sa); }
            p.rr0 = Math.max(0, (p.rr0 || 0) + a0); p.rr1 = Math.max(0, (p.rr1 || 0) + a1);
          }
        }
        this.mark(p);
      } else if (t === T.SYNC || t === T.SYNC_SOLIDLY) {
        p.r0 = Number(u(word(l.data, 0))); p.r1 = Number(u(word(l.data, 1)));
        if (p.r0 > 0 && p.r1 > 0) {
          const d0 = this.tokenDec(p.t0), d1 = this.tokenDec(p.t1);
          if (d0 == null || d1 == null) continue;
          const p1per0 = (p.r1 / 10 ** d1) / (p.r0 / 10 ** d0); p.pq = p.baseIs0 ? p1per0 : 1 / p1per0;
          p.pu = p.pq * (this.quoteUsd.get(p.quote!) || 0); this.mark(p);
        }
      } else if (t === T.V4_SWAP || t === T.V3_SWAP || t === T.V2_SWAP || t === T.VELO_SWAP) {
        const r = this.onSwap(p, l, seen); if (r) swapsOut.push(r);
      }
    }
    if (live) {
      const announce = [...touched].filter(p => p.announce && p.ready);
      for (const p of touched) if (p.announce && (p.ready || !this.tokPending.has(p.id))) delete p.announce;
      for (const p of announce) if (!p.excluded) {
        const bt = this.tokens.get(p.base!); if (bt?.creator && !p.creator) p.creator = bt.creator;
        if (bt && !bt.image && bt.tokenUri) withPrio('live', () => this.resolveImage(bt.a, 900)).then(() => this.emit('pool:new', p)); // brief wait so the first event has the image
        else this.emit('pool:new', p);
      }
      for (const s of swapsOut) { this.emit('swap', s.p, s.tr, s.bars); }
      // resolve makers (tx.from) for the trade tape & unique-trader counts
      const mk = swapsOut.filter(s => !s.p.excluded);
      if (mk.length) {
        const tx = this.groupTransfers(logs.filter(l => l.topics[0] === T.TRANSFER));
        for (const s of mk) { if (this.makerFromTransfers(s.p, s.tr, tx.get(s.tr.h))) this.commitMaker(s.p, s.tr); else this.waitMaker(s.p, s.tr); }
      }
      for (const p of announce) if (!p.excluded) withPrio('bg', () => { this.resolveCreator(p).catch(() => {}); this.queueHolders(p.base!, true, p.cB); });
    } else {
      for (const s of swapsOut) if (!s.p.excluded && s.p.cT > nowS() - 86400) this.makerQueue.push({ pool: s.p, tr: s.tr });
      for (const p of touched) if (p.ready && !p.creator) { const bt = this.tokens.get(p.base!); if (bt?.creator) p.creator = bt.creator; }
    }
  }

  private poolOf(l: Log): Pool | undefined {
    const t = l.topics[0];
    if (t === T.V4_SWAP || t === T.V4_MODLIQ || t === T.V4_INIT) { return V4_MANAGERS[l.address.toLowerCase()] ? this.pools.get(l.topics[1].toLowerCase()) : undefined; }
    if (t === T.V3_SWAP || t === T.V2_SWAP || t === T.VELO_SWAP || t === T.SYNC || t === T.SYNC_SOLIDLY) return this.pools.get(l.address.toLowerCase());
    if (t === T.V3_POOL || t === T.AERO_CL_POOL) return this.pools.get(addr(word(l.data, t === T.V3_POOL ? 1 : 0)));
    if (t === T.V2_PAIR || t === T.SOLIDLY_PAIR || t === T.VELO_POOL) return this.pools.get(addr(word(l.data, 0)));
    return undefined;
  }

  private onSwap(p: Pool, l: Log, seen: number) {
    const t = l.topics[0]; const d0 = this.tokenDec(p.t0), d1 = this.tokenDec(p.t1);
    if (d0 == null || d1 == null) return null;
    let a0: number, a1: number; // user's perspective: negative = user paid into pool
    if (t === T.V4_SWAP || t === T.V3_SWAP) {
      if (t === T.V4_SWAP) { a0 = Number(sN(word(l.data, 0), 128)); a1 = Number(sN(word(l.data, 1), 128)); } // v4 BalanceDelta: swapper-perspective
      else { a0 = -Number(s256(word(l.data, 0))); a1 = -Number(s256(word(l.data, 1))); } // v3: pool-perspective -> flip
      const sq = Number(u(word(l.data, 2))), L = Number(u(word(l.data, 3)));
      if (t === T.V4_SWAP && p.realOk) { p.rr0 = Math.max(0, (p.rr0 || 0) - a0); p.rr1 = Math.max(0, (p.rr1 || 0) - a1); }
      if (a0 === 0 || a1 === 0 || L === 0) { p.sqrtP = sq; p.L = L; this.mark(p); return null; } // empty-range / zero-amount swaps carry no price
      const pq = this.priceFromSqrt({ ...p, baseIs0: p.baseIs0 } as Pool, sq);
      // sanity: post-swap marginal price must be within 50x of execution price (guards range-edge prints)
      const exec = (Math.abs(p.baseIs0 ? a1 : a0) / 10 ** (p.baseIs0 ? d1 : d0)) / (Math.abs(p.baseIs0 ? a0 : a1) / 10 ** (p.baseIs0 ? d0 : d1));
      p.sqrtP = sq; p.L = L;
      p.pq = pq > 0 && exec > 0 && (pq / exec > 50 || exec / pq > 50) ? exec : pq;
    } else { // v2 / velo: in/out
      const i0 = Number(u(word(l.data, 0))), i1 = Number(u(word(l.data, 1))), o0 = Number(u(word(l.data, 2))), o1 = Number(u(word(l.data, 3)));
      a0 = o0 - i0; a1 = o1 - i1; // pq already updated by preceding Sync
      if (a0 === 0 || a1 === 0) return null;
    }
    const qRaw = p.baseIs0 ? a1 : a0, bRaw = p.baseIs0 ? a0 : a1;
    const qa = Math.abs(qRaw) / 10 ** (p.baseIs0 ? d1 : d0), ba = Math.abs(bRaw) / 10 ** (p.baseIs0 ? d0 : d1);
    if (!(p.pq > 0) || !isFinite(p.pq) || ba === 0) return null;
    const side: 'buy' | 'sell' = qRaw < 0 ? 'buy' : 'sell';
    const qu = this.quoteUsd.get(p.quote!) || 0;
    p.pu = p.pq * qu; const usd = qa * qu;
    const ts = parseInt(l.blockTimestamp || '0', 16) || nowS(); const bn = parseInt(l.blockNumber, 16);
    p.lastT = ts; p.lastB = bn;
    this.mark(p); this.updAnchor(p, ts);
    const tr: Trade = { t: ts, b: bn, li: parseInt(l.logIndex, 16), h: l.transactionHash, side, qa, ba, usd, p: p.pu, pq: p.pq, mk: null, seen };
    // rolling minute buckets
    const m = Math.floor(ts / 60); const mins = p.mins!; let last = mins[mins.length - 1];
    if (!last || last.m !== m) { last = { m, vol: 0, b: 0, s: 0, bv: 0, sv: 0 }; mins.push(last); if (mins.length > 1500) mins.splice(0, mins.length - 1440); }
    last.vol += usd; if (side === 'buy') { last.b++; last.bv += usd; p.buys!++; } else { last.s++; last.sv += usd; p.sells!++; }
    p.trades!.push(tr); if (p.trades!.length > 240) p.trades!.splice(0, 40);
    if (p.histLock) {
      (p.liveBuf ||= []).push(tr);
      return { p, tr, bars: {} as Record<string, { usd: any; nat: any }> };
    }
    const bars = p.candles!.apply(ts, p.pu, p.pq, usd, qa);
    return { p, tr, bars };
  }

  // ---------------- makers (tx.from) ----------------
  // Makers without a per-trade RPC call: the swap's tx also moves the base token, and those Transfer logs are
  // already fetched (holder poll). Buy = follow the tokens out of the pool to their last hop; sell = trace the
  // tokens into the pool back to the first sender. Unmatched trades fall back to eth_getTransactionByHash.
  private mkWait = new Map<string, { pool: Pool; tr: Trade; at: number }[]>();
  makerStats = { transfers: 0, rpc: 0 };
  groupTransfers(logs: Log[]) { const m = new Map<string, Log[]>(); for (const l of logs) { let a = m.get(l.transactionHash); if (!a) m.set(l.transactionHash, a = []); a.push(l); } return m; }
  makerFromTransfers(p: Pool, tr: Trade, txl: Log[] | undefined): boolean {
    if (!txl || !p.base) return false;
    const holder = (p.kind === 'v4' ? p.src : p.id).toLowerCase();
    const xs = txl.filter(l => l.address.toLowerCase() === p.base && l.topics.length >= 3).map(l => ({ li: parseInt(l.logIndex, 16), from: addr(l.topics[1]), to: addr(l.topics[2]) })).sort((a, b) => a.li - b.li);
    let who: string | null = null;
    if (tr.side === 'buy') {
      let cur = xs.find(x => x.from === holder); if (!cur) return false; who = cur.to; let guard = 0;
      for (let nx = xs.find(x => x.li > cur!.li && x.from === who); nx && guard++ < 6; nx = xs.find(x => x.li > cur!.li && x.from === who)) { cur = nx; who = nx.to; }
    } else {
      let cur = [...xs].reverse().find(x => x.to === holder); if (!cur) return false; who = cur.from; let guard = 0;
      for (let pv = [...xs].reverse().find(x => x.li < cur!.li && x.to === who); pv && guard++ < 6; pv = [...xs].reverse().find(x => x.li < cur!.li && x.to === who)) { cur = pv; who = pv.from; }
    }
    if (!who || who === holder || DEAD.has(who)) return false;
    tr.mk = who;
    return true;
  }
  private commitMaker(p: Pool, tr: Trade, silent = false) {
    if (!tr.mk) return;
    p.makers!.add(tr.mk);
    this.applyPos(p, tr);
    if (!silent) { this.makerStats.transfers++; this.emit('trade', p, tr); }
  }
  private waitMaker(p: Pool, tr: Trade) {
    let a = this.mkWait.get(tr.h); if (!a) this.mkWait.set(tr.h, a = []); a.push({ pool: p, tr, at: Date.now() });
    if (!this.mkTimer) this.mkTimer = setInterval(() => this.mkSweep(), 500);
  }
  private mkTimer: NodeJS.Timeout | null = null;
  /** called with every polled Transfer batch */
  private matchMakers(transfers: Log[]) {
    if (!this.mkWait.size) return;
    const tx = this.groupTransfers(transfers);
    for (const [h, items] of tx) { const w = this.mkWait.get(h); if (!w) continue; this.mkWait.delete(h); for (const it of w) { if (this.makerFromTransfers(it.pool, it.tr, items)) this.commitMaker(it.pool, it.tr); else this.mkFallback.push(it); } }
  }
  private mkFallback: { pool: Pool; tr: Trade }[] = [];
  private mkSweep() {
    const now = Date.now(); const lim = this.cws?.up ? 3000 : 1000;
    for (const [h, w] of this.mkWait) if (now - w[0].at > lim) { this.mkWait.delete(h); this.mkFallback.push(...w); }
    if (this.mkFallback.length) { const b = this.mkFallback.splice(0, 50); this.makerStats.rpc += b.length; withPrio('live', () => this.resolveMakers(b, true)).catch(() => {}); }
  }
  async resolveMakers(items: { pool: Pool; tr: Trade }[], live: boolean) {
    const hashes = [...new Set(items.map(i => i.tr.h))];
    const res = await rpcBatch(hashes.map(h => ['eth_getTransactionByHash', [h]] as [string, unknown[]]));
    const from = new Map<string, string>(); hashes.forEach((h, i) => { if (res[i]?.from) from.set(h, res[i].from.toLowerCase()); });
    for (const { pool, tr } of items) {
      const f = from.get(tr.h); if (!f) continue; tr.mk = f; pool.makers!.add(f);
      this.applyPos(pool, tr);
      if (live) this.emit('trade', pool, tr);
    }
  }
  // ---------------- per-wallet positions & wallet feed ----------------
  walletIdx = new Map<string, { pool: string; tr: Trade }[]>();
  private applyPos(pool: Pool, tr: Trade) {
    if (!tr.mk) return;
    if (pool.histLock) return; // onSwap already buffered the same Trade object (mk filled in later)
    if (!pool.pos) pool.pos = new Map();
    const pinned = pool.pinned || BOARD_POOLS.has(pool.id) || pool.traderState === 'ready' || pool.traderState === 'partial';
    const cap = pinned ? 8000 : 2000;
    let ps = pool.pos.get(tr.mk); if (!ps) {
      if (pool.pos.size >= cap) { // bound per-pool wallets so 512MiB instances do not grow without cap
        if (pinned) {
          let worst: string | undefined; let vol = Infinity;
          for (const [w, v] of pool.pos) { const x = v.bu + v.su; if (x < vol) { vol = x; worst = w; } }
          if (worst) { pool.pos.delete(worst); pool.makers?.delete(worst); }
        } else {
          let oldest: string | undefined; let t = Infinity;
          for (const [w, v] of pool.pos) if (v.last < t) { t = v.last; oldest = w; }
          if (oldest) { pool.pos.delete(oldest); pool.makers?.delete(oldest); }
        }
      }
      pool.pos.set(tr.mk, ps = { b: 0, s: 0, bu: 0, su: 0, nb: 0, ns: 0, first: tr.t, last: tr.t });
    }
    if (tr.side === 'buy') { ps.b += tr.ba; ps.bu += tr.usd; ps.nb++; } else { ps.s += tr.ba; ps.su += tr.usd; ps.ns++; }
    ps.last = Math.max(ps.last, tr.t); ps.first = Math.min(ps.first, tr.t);
    let w = this.walletIdx.get(tr.mk);
    if (w) this.walletIdx.delete(tr.mk); else w = [];
    w.push({ pool: pool.id, tr }); if (w.length > 120) w.splice(0, w.length - 100);
    w.sort((a, b) => a.tr.b - b.tr.b || a.tr.li - b.tr.li);
    this.walletIdx.set(tr.mk, w); // re-insert = most recent in LRU order
    if (this.walletIdx.size > 60000) { const k = this.walletIdx.keys().next().value as string; this.walletIdx.delete(k); }
  }

  /** Parse a swap log into a Trade with no candle/tape side effects (for a full-history PnL rebuild). */
  parseSwapTrade(p: Pool, l: Log): Trade | null {
    const t = l.topics[0]; const d0 = this.tokenDec(p.t0), d1 = this.tokenDec(p.t1);
    if (d0 == null || d1 == null) return null;
    let a0: number, a1: number;
    if (t === T.V4_SWAP || t === T.V3_SWAP) {
      if (t === T.V4_SWAP) { a0 = Number(sN(word(l.data, 0), 128)); a1 = Number(sN(word(l.data, 1), 128)); }
      else { a0 = -Number(s256(word(l.data, 0))); a1 = -Number(s256(word(l.data, 1))); }
      if (a0 === 0 || a1 === 0) return null;
    } else {
      const i0 = Number(u(word(l.data, 0))), i1 = Number(u(word(l.data, 1))), o0 = Number(u(word(l.data, 2))), o1 = Number(u(word(l.data, 3)));
      a0 = o0 - i0; a1 = o1 - i1; if (a0 === 0 || a1 === 0) return null;
    }
    const qRaw = p.baseIs0 ? a1 : a0, bRaw = p.baseIs0 ? a0 : a1;
    const qa = Math.abs(qRaw) / 10 ** (p.baseIs0 ? d1 : d0), ba = Math.abs(bRaw) / 10 ** (p.baseIs0 ? d0 : d1);
    if (!(ba > 0) || !isFinite(qa)) return null;
    const side: 'buy' | 'sell' = qRaw < 0 ? 'buy' : 'sell';
    const qu = this.quoteUsd.get(p.quote!) || 0;
    const exec = qa / ba; const usd = qa * qu;
    const ts = parseInt(l.blockTimestamp || '0', 16); const bn = parseInt(l.blockNumber, 16);
    if (!ts) return null; // never bucket a historical swap at 'now'
    return { t: ts, b: bn, li: parseInt(l.logIndex, 16), h: l.transactionHash, side, qa, ba, usd, p: exec * qu, pq: exec, mk: null, seen: 0 };
  }

  /** Rebuild cost-basis for one pool from every swap log since it was created. Does not touch candles or the trade tape. */
  applyPosInto(into: Map<string, Pos>, tr: Trade, cap = 8000) {
    if (!tr.mk) return;
    let ps = into.get(tr.mk);
    if (!ps) {
      if (into.size >= cap) {
        let worst: string | undefined; let vol = Infinity;
        for (const [w, v] of into) { const x = v.bu + v.su; if (x < vol) { vol = x; worst = w; } }
        if (worst) into.delete(worst);
      }
      into.set(tr.mk, ps = { b: 0, s: 0, bu: 0, su: 0, nb: 0, ns: 0, first: tr.t, last: tr.t });
    }
    if (tr.side === 'buy') { ps.b += tr.ba; ps.bu += tr.usd; ps.nb++; } else { ps.s += tr.ba; ps.su += tr.usd; ps.ns++; }
    ps.last = Math.max(ps.last, tr.t); ps.first = Math.min(ps.first, tr.t);
  }
  installPos(p: Pool, into: Map<string, Pos>, swaps: number, walkedTo?: number) {
    p.pos = into;
    p.makers = new Set(into.keys());
    p.traderState = 'ready'; p.traderSwaps = swaps; p.traderHot = Date.now();
    p.histRewalk = false;
    if (walkedTo) p.traderBlock = walkedTo;
    else if (!p.traderBlock && this.head) p.traderBlock = this.head;
  }
  /** After a histLock rebuild, fold live trades that arrived mid-walk (skip already-walked blocks). */
  replayLiveBuf(p: Pool) {
    const buf = p.liveBuf; p.liveBuf = []; p.histLock = false;
    if (!buf?.length) return;
    for (const tr of buf) {
      if (!(p.candleBlock && tr.b <= p.candleBlock) && p.candles) p.candles.apply(tr.t, tr.p, tr.pq, tr.usd, tr.qa);
      if (p.traderBlock && tr.b <= p.traderBlock) continue;
      if (tr.mk) this.applyPos(p, tr);
    }
  }
  /** Replace candles with a full-history set, keeping any live bars newer than the rebuild head. */
  installCandles(p: Pool, hist: CandleSet, swaps: number, walkedTo?: number) {
    hist.keepAll = true;
    if (p.candles) hist.mergeLiveTail(p.candles);
    p.candles = hist;
    p.candleState = 'ready'; p.candleSwaps = swaps; p.candleHot = Date.now();
    if (walkedTo) p.candleBlock = walkedTo;
    else if (!p.candleBlock && this.head) p.candleBlock = this.head;
  }

  /** Position/PnL view of a wallet in a pool. Remaining (`balance`) is real balanceOf only — never bought-sold. */
  posView(p: Pool, wallet: string, balanceOverride?: number) {
    const ps = p.pos?.get(wallet); const tok = this.tokens.get(p.base!);
    const hasOf = balanceOverride != null || !!p.balOf?.has(wallet);
    const bal = balanceOverride ?? (hasOf ? p.balOf!.get(wallet)! : null);
    const avg = ps && ps.b > 0 ? ps.bu / ps.b : null; // USD per token
    const avgSell = ps && ps.s > 0 ? ps.su / ps.s : null;
    // Realized is only knowable when we saw at least one buy (cost basis). Never treat a sells-only window as profit.
    const realized = ps && avg !== null ? ps.su - avg * Math.min(ps.s, ps.b) : null;
    const value = bal != null ? bal * p.pu : null;
    const costLeft = avg !== null && bal != null ? avg * bal : null;
    const unrealized = avg !== null && costLeft != null && value != null ? value - costLeft : null;
    const pnl = realized == null && unrealized == null ? null : (realized || 0) + (unrealized || 0);
    const remainingPct = bal != null && tok && tok.supply ? (bal / tok.supply) * 100 : null;
    const hs = holdState(bal, ps?.b || 0);
    const tag = wallet === p.creator ? 'dev' : (V4_MANAGERS[wallet] || wallet === p.id) ? 'pool' : DEAD.has(wallet) ? 'burn' : null;
    return {
      wallet, balance: bal, remaining: bal, remainingPct: remainingPct, holdState: hs,
      pct: remainingPct, valueUsd: value,
      bought: ps?.b || 0, sold: ps?.s || 0, buyUsd: ps?.bu || 0, sellUsd: ps?.su || 0, buys: ps?.nb || 0, sells: ps?.ns || 0,
      avgEntry: avg, avgSell, avgEntryMc: avg !== null && tok ? avg * tok.supply : null,
      realizedPnl: realized, unrealizedPnl: unrealized, pnl, pnlPct: pnlPct(pnl, ps?.bu || 0),
      firstTrade: ps?.first || null, lastTrade: ps?.last || null,
      tag, tags: [] as string[],
    };
  }
  holdersFull(p: Pool, limit = 100, offset = 0) {
    const h = this.holders.get(p.base!); const tok = this.tokens.get(p.base!);
    if (!h || h.state !== 'ready' || !tok) return { state: h?.state || 'not-tracked', total: null, holders: [] as any[] };
    const arr = [...h.bal.entries()].sort((a, b) => (a[1] < b[1] ? 1 : -1));
    return { state: 'ready', total: arr.length, holders: arr.slice(offset, offset + limit).map(([a, b]) => this.posView(p, a, Number(b) / 10 ** tok.dec)) };
  }
  topTraders(p: Pool, sort: 'pnl' | 'volume' | 'buys' | 'sells' = 'pnl', limit = 100) {
    const excl = new Set<string>([p.src, p.id, ...Object.keys(V4_MANAGERS), MONTRA_LAUNCHER, ELEOS_LAUNCHER, ...DEAD]);
    if (p.hooks) excl.add(p.hooks);
    const out = [...(p.pos?.keys() || [])].filter(w => !excl.has(w)).map(w => this.posView(p, w))
      .filter(x => x.buys > 0); // skip transfer-in / sells-only rows with no cost basis
    // Sniper: first unique buyers in the first 60s of the pool (only when we have history from creation).
    const genesis = p.cT || 0;
    const early = genesis ? out.filter(x => x.firstTrade && x.firstTrade <= genesis + 60).sort((a, b) => (a.firstTrade || 0) - (b.firstTrade || 0)).slice(0, 20) : [];
    const snipers = new Set(early.map(x => x.wallet));
    // Top10: current real balanceOf ranking, never inferred remaining.
    const withBal = out.filter(x => x.balance != null).sort((a, b) => (b.balance || 0) - (a.balance || 0)).slice(0, 10);
    const top10 = new Set(withBal.map(x => x.wallet));
    for (const x of out) {
      const tags: string[] = [];
      if (x.tag === 'dev' || x.wallet === p.creator) tags.push('Dev');
      if (top10.has(x.wallet)) tags.push('Top10');
      if (snipers.has(x.wallet)) tags.push('Sniper');
      x.tags = tags;
    }
    const key = (x: any) => sort === 'volume' ? x.buyUsd + x.sellUsd : sort === 'buys' ? x.buyUsd : sort === 'sells' ? x.sellUsd : (x.pnl || -Infinity);
    return out.sort((a, b) => key(b) - key(a)).slice(0, limit);
  }

  async makerWorker() {
    for (;;) {
      if (!this.makerQueue.length) { await sleep(500); continue; }
      const batch = this.makerQueue.splice(this.makerQueue.length - 300, 300); // newest first
      try { await this.resolveMakers(batch, false); } catch { this.makerQueue.push(...batch); await sleep(2000); }
      await sleep(50);
    }
  }

  // ---------------- creator / dev ----------------
  async resolveCreator(p: Pool) {
    if (p.creator || p.creatorTried) return; p.creatorTried = true;
    // creator = sender of the pool-creation tx (Montra creator comes from the Launch event)
    const logs = await getLogsRange({ address: p.kind === 'v4' ? p.src : p.src, topics: p.kind === 'v4' ? [T.V4_INIT, p.id] : [null] }, p.cB, p.cB).catch(() => []);
    const l = logs.find(x => p.kind === 'v4' || x.data.includes(p.id.slice(2))); if (!l) return;
    const tx = await rpc<any>('eth_getTransactionByHash', [l.transactionHash]).catch(() => null);
    if (tx?.from) p.creator = tx.from.toLowerCase();
  }

  // ---------------- holders ----------------
  queueHolders(token: string, front = false, hint = 0) {
    if (!token || QUOTES.includes(token) || this.holders.has(token)) return;
    this.holders.set(token, { bal: new Map(), state: 'queued', buf: [], count: 0, top10: null, topAt: 0, hint });
    front ? this.holderQueue.unshift(token) : this.holderQueue.push(token);
  }
  private onTransfer(l: Log) {
    const tok = l.address.toLowerCase(); const h = this.holders.get(tok); if (!h || h.state === 'failed') return;
    if (h.state !== 'ready') { h.buf.push(l); return; }
    this.applyTransfer(h, l);
  }
  private applyTransfer(h: Holders, l: Log) {
    if (l.topics.length < 3) return;
    const from = addr(l.topics[1]), to = addr(l.topics[2]); const v = u(l.data.slice(2, 66));
    if (v === 0n) return;
    if (from !== NATIVE) { const b = (h.bal.get(from) || 0n) - v; if (b > 0n) h.bal.set(from, b); else { if (h.bal.delete(from)) h.count--; } }
    if (to !== NATIVE) { const prev = h.bal.get(to) || 0n; if (prev === 0n) h.count++; h.bal.set(to, prev + v); }
  }
  async holderWorker() {
    const run = async () => {
      for (;;) {
        const tok = this.holderQueue.shift(); if (!tok) { await sleep(300); continue; }
        const h = this.holders.get(tok); if (!h || h.state !== 'queued') continue;
        h.state = 'loading';
        try {
          const to = this.processed;
          // stream ranges in order and apply as we go (never hold a token's whole Transfer history in memory)
          const scan = async (from: number) => {
            this.holderAddrs -= h.bal.size; h.bal.clear(); h.count = 0; let n = 0, mint = false; const step = HOLDER_STEP;
            for (let s = from; s <= to; s += step) {
              const logs = await getLogsRange({ address: tok, topics: [T.TRANSFER] }, s, Math.min(to, s + step - 1));
              logs.sort(cmpLog); n += logs.length;
              const before = h.bal.size;
              for (const l of logs) { if (!mint && addr(l.topics[1] || '0x0') === NATIVE) mint = true; this.applyTransfer(h, l); }
              this.holderAddrs += h.bal.size - before;
              if (n > HOLDER_MAX_LOGS) throw new Error('too many transfers (' + n + ')');
              if (this.holderAddrs > HOLDER_MAX_ADDRS) throw new Error('holder address budget exhausted (' + this.holderAddrs + ')');
            }
            return mint;
          };
          const from = h.hint ? Math.max(0, h.hint - 200_000) : 0;
          if (!(await scan(from)) && from > 0) await scan(0); // mint precedes our window: redo from genesis
          for (const l of h.buf) if (parseInt(l.blockNumber, 16) > to) this.applyTransfer(h, l);
          h.buf = []; h.state = 'ready';
          this.holderStats.ready++;
        } catch (e: any) { h.state = 'failed'; h.buf = []; this.holderAddrs -= h.bal.size; h.bal.clear(); this.holderStats.failed++; console.log('[holders] failed', tok, e.message); }
      }
    };
    await Promise.all(Array.from({ length: HOLDER_WORKERS }, run));
  }
  holderInfo(p: Pool): { holders: number | null; top10: number | null; dev: number | null } {
    const h = this.holders.get(p.base!); const tok = this.tokens.get(p.base!);
    if (!h || h.state !== 'ready' || !tok) return { holders: null, top10: null, dev: null };
    const supRaw = tok.supply * 10 ** tok.dec;
    if (Date.now() - h.topAt > 3000) {
      const excl = new Set<string>([p.src, p.id, ...Object.keys(V4_MANAGERS), MONTRA_LAUNCHER, ...DEAD]); if (p.hooks) excl.add(p.hooks);
      const top: bigint[] = [];
      for (const [a, b] of h.bal) { if (excl.has(a)) continue; if (top.length < 10) { top.push(b); top.sort((x, y) => (x < y ? 1 : -1)); } else if (b > top[9]) { top[9] = b; top.sort((x, y) => (x < y ? 1 : -1)); } }
      const sum = top.reduce((s, x) => s + x, 0n);
      h.top10 = supRaw > 0 ? (Number(sum) / supRaw) * 100 : null; h.topAt = Date.now();
    }
    let dev: number | null = null;
    if (p.creator && supRaw > 0) dev = (Number(h.bal.get(p.creator) || 0n) / supRaw) * 100;
    return { holders: h.count, top10: h.top10, dev };
  }
  topHolders(p: Pool, n = 20) {
    const h = this.holders.get(p.base!); const tok = this.tokens.get(p.base!); if (!h || h.state !== 'ready' || !tok) return null;
    const supRaw = tok.supply * 10 ** tok.dec;
    return [...h.bal.entries()].sort((a, b) => (a[1] < b[1] ? 1 : -1)).slice(0, n).map(([a, b]) => ({
      address: a, amount: Number(b) / 10 ** tok.dec, pct: supRaw ? (Number(b) / supRaw) * 100 : null,
      tag: a === p.creator ? 'dev' : (V4_MANAGERS[a] || a === p.id) ? 'pool' : DEAD.has(a) ? 'burn' : null,
    }));
  }

  // ---------------- stats & rows ----------------
  windowStats(p: Pool, minutes: number) {
    const cut = Math.floor(nowS() / 60) - minutes + 1; let vol = 0, b = 0, s = 0, bv = 0, sv = 0;
    const mins = p.mins || [];
    for (let i = mins.length - 1; i >= 0 && mins[i].m >= cut; i--) { vol += mins[i].vol; b += mins[i].b; s += mins[i].s; bv += mins[i].bv; sv += mins[i].sv; }
    return { vol, b, s, bv, sv };
  }
  change(p: Pool, sec: number): number | null {
    const bars = p.candles?.usd['1m']; if (!bars || !bars.length || !p.pu) return null;
    const cut = nowS() - sec; let ref: number | null = null;
    for (let i = bars.length - 1; i >= 0; i--) { if (bars[i][0] <= cut) { ref = bars[i][4]; break; } }
    if (ref === null) { if (p.cT >= cut) ref = bars[0][1]; else return 0; } // younger than window: change since first trade
    return ref > 0 ? ((p.pu - ref) / ref) * 100 : null;
  }


  /** Drop heavy state on cold pools and unused holder maps; keep RSS well under a 512MiB cap. */
  pruneMem(rssLimitMb = 420) {
    const now = nowS();
    const rssMb = process.memoryUsage().rss / 1e6;
    const hot = new Set<string>();
    for (const p of this.pools.values()) {
      if (p.ready && !p.excluded && p.lastT && now - p.lastT < 6 * 3600) hot.add(p.id);
      if (p.pinned || BOARD_POOLS.has(p.id)) hot.add(p.id);
      if (p.traderHot && now - p.traderHot / 1000 < 30 * 60) hot.add(p.id);
      if (p.candleState === 'loading' || p.candleState === 'partial' || p.traderState === 'partial' || (p.candleHot && now - p.candleHot / 1000 < 45 * 60)) hot.add(p.id);
      if (p.base && this.holders.has(p.base) && p.lastT && now - p.lastT < 24 * 3600) hot.add('h:' + p.base);
    }
    let evicted = 0, holdersDropped = 0, posTrimmed = 0;
    for (const p of this.pools.values()) {
      if (!p.ready) continue;
      const pinned = p.pinned || BOARD_POOLS.has(p.id) || p.traderState === 'ready' || p.traderState === 'partial' || p.candleState === 'ready' || p.candleState === 'partial';
      const posCap = pinned ? 8000 : 2000;
      if (p.pos && p.pos.size > posCap) {
        const arr = [...p.pos.entries()].sort((a, b) => (a[1].bu + a[1].su) - (b[1].bu + b[1].su));
        for (const [w] of arr.slice(0, p.pos.size - posCap)) { p.pos.delete(w); p.makers?.delete(w); posTrimmed++; }
      }
      const cold = !hot.has(p.id) && !pinned && (!p.lastT || now - p.lastT > 24 * 3600);
      if (cold && (p.candles || (p.trades && p.trades.length) || (p.pos && p.pos.size))) {
        if (p.candles) { p.candles = new CandleSet(); p.candleState = undefined; p.candleSwaps = 0; p.candleBlock = 0; }
        if (p.trades && p.trades.length > 40) p.trades.splice(0, p.trades.length - 40);
        if (p.mins && p.mins.length > 180) p.mins.splice(0, p.mins.length - 180);
        if (p.pos && p.pos.size > 200) {
          const arr = [...p.pos.entries()].sort((a, b) => a[1].last - b[1].last);
          for (const [w] of arr.slice(0, p.pos.size - 200)) { p.pos.delete(w); p.makers?.delete(w); }
        }
        evicted++;
      }
    }
    if (rssMb > rssLimitMb || this.holders.size > 80) {
      for (const [tok, h] of [...this.holders.entries()]) {
        if (hot.has('h:' + tok)) continue;
        this.holderAddrs -= h.bal.size;
        this.holders.delete(tok);
        holdersDropped++;
      }
    }
    if (evicted || holdersDropped || posTrimmed || rssMb > 350) {
      const after = process.memoryUsage();
      console.log(`[mem] prune evicted=${evicted} holders=${holdersDropped} pos=${posTrimmed} rss=${Math.round(rssMb)}->${Math.round(after.rss / 1e6)}MB heap=${Math.round(after.heapUsed / 1e6)}MB pools=${this.pools.size} holderAddrs=${this.holderAddrs}`);
    }
    return { evicted, holdersDropped, posTrimmed, rssMb };
  }


  // ---------------- launchpad graduation (Montra) ----------------
  pendingGrad = new Map<string, number>();
  adoptMiss = new Set<string>();
  /** Montra LaunchHook Graduated(poolId): the only thing that puts a pool in Migrated. */
  onGrad(l: Log) {
    if (l.address.toLowerCase() !== MONTRA_HOOK || l.topics.length < 2) return;
    const id = l.topics[1].toLowerCase(); const ts = parseInt(l.blockTimestamp || '0', 16) || nowS();
    const p = this.pools.get(id);
    if (p) { if (!p.grad || ts < p.grad) p.grad = ts; p.mprog = 10000; if (!p.lp) p.lp = 'Montra'; return; }
    if (this.pendingGrad.size > 2000) this.pendingGrad.delete(this.pendingGrad.keys().next().value as string);
    this.pendingGrad.set(id, ts);
  }
  isMontra(p: Pool) { return p.hooks === MONTRA_HOOK; }
  /** Montra progress to the graduation line in bps (same definition as Montra's progressBps: sqrt-price distance). */
  progressBps(p: Pool): number | null {
    if (!this.isMontra(p)) return null;
    if (p.grad) return 10000;
    if (p.sqrt0 && p.sqrtP && p.base) {
      const r = p.baseIs0 ? p.sqrtP / p.sqrt0 : p.sqrt0 / p.sqrtP; const top = 1.0001 ** (MONTRA_GRAD_TICKS / 2) - 1;
      if (isFinite(r) && r > 0) return Math.max(0, Math.min(9999, Math.round(((r - 1) / top) * 1e4)));
    }
    return p.mprog ?? null;
  }
  /** Graduation-line price in quote units per token (Montra), or null when the opening price is unknown. */
  gradPq(p: Pool): number | null {
    if (!this.isMontra(p) || !p.base) return null;
    if (p.sqrt0) { const open = this.priceFromSqrt(p, p.sqrt0); if (open > 0) return open * 1.0001 ** MONTRA_GRAD_TICKS; }
    return p.gradPq ?? null;
  }
  gradMcUsd(p: Pool): number | null {
    const g = this.gradPq(p); const bt = p.base ? this.tokens.get(p.base) : undefined; const qu = this.quoteUsd.get(p.quote!) || 0;
    return g && bt && qu ? g * bt.supply * qu : null;
  }
  pqAtTick(p: Pool, tick: number) { return this.priceFromSqrt(p, Math.sqrt(1.0001 ** tick) * Q96); }
  /** Register + prepare pools graduated on Montra that this process has not seen (e.g. older than the backfill window). */
  async adopt(cards: { poolId: string; price?: string | null; graduatedAt?: number | null }[]) {
    const ids = [...new Set(cards.map(c => c.poolId.toLowerCase()))].filter(id => !this.pools.has(id) && !this.adoptMiss.has(id));
    if (ids.length) {
      // one filtered getLogs over the last ~8 days (Initialize for just these poolIds); never a 0→head range scan
      const head = this.head || parseInt(await rpc<string>('eth_blockNumber'), 16);
      try {
        const logs = await rpc<Log[]>('eth_getLogs', [{ fromBlock: '0x' + Math.max(0, head - 7_000_000).toString(16), toBlock: 'latest', address: Object.keys(V4_MANAGERS), topics: [T.V4_INIT, ids.slice(0, 80)] }], 20000);
        for (const l of logs) this.regV4(l);
      } catch { /* retry next cycle */ return; }
      for (const id of ids.slice(0, 80)) if (!this.pools.has(id)) { if (this.adoptMiss.size > 5000) this.adoptMiss.clear(); this.adoptMiss.add(id); }
    }
    const need: string[] = [];
    for (const c of cards) { const p = this.pools.get(c.poolId.toLowerCase()); if (p && !p.ready) need.push(p.t0, p.t1); }
    if (need.length) await this.ensureTokens(need).catch(() => {});
    for (const c of cards) {
      const p = this.pools.get(c.poolId.toLowerCase()); if (!p) continue;
      if (c.graduatedAt && (!p.grad || c.graduatedAt / 1000 < p.grad)) { p.grad = Math.floor(c.graduatedAt / 1000); p.mprog = 10000; }
      if (!p.ready) this.prepare(p);
      if (p.ready && !p.pq && c.price) { const pq = Number(c.price); if (pq > 0) { p.pq = pq; p.pu = pq * (this.quoteUsd.get(p.quote!) || 0); this.mark(p); } }
    }
  }
  /** Top-10 holders (pool/hook/burn excluded) that this server saw trade: average buy / sell price in USD. */
  topAvg(p: Pool) {
    const h = this.holders.get(p.base!); const tok = this.tokens.get(p.base!); if (!h || h.state !== 'ready' || !tok || !p.pos) return null;
    const excl = new Set<string>([p.src, p.id, ...Object.keys(V4_MANAGERS), MONTRA_LAUNCHER, ...DEAD]); if (p.hooks) excl.add(p.hooks);
    const top = [...h.bal.entries()].filter(([a]) => !excl.has(a)).sort((a, b) => (a[1] < b[1] ? 1 : -1)).slice(0, 10);
    let b = 0, bu = 0, s = 0, su = 0, n = 0;
    for (const [a] of top) { const ps = p.pos.get(a); if (!ps) continue; n++; b += ps.b; bu += ps.bu; s += ps.s; su += ps.su; }
    return { n, avgBuy: b > 0 ? bu / b : null, avgSell: s > 0 ? su / s : null, avgBuyMc: b > 0 ? (bu / b) * tok.supply : null, avgSellMc: s > 0 ? (su / s) * tok.supply : null };
  }

  row(p: Pool) {
    const bt = this.tokens.get(p.base!)!, qt = this.tokens.get(p.quote!)!;
    const w5 = this.windowStats(p, 5), w1 = this.windowStats(p, 60), w24 = this.windowStats(p, 1440);
    const hi = this.holderInfo(p);
    return {
      id: p.id, dex: p.dex, lp: p.lp, kind: p.kind,
      token: bt.a, sym: bt.symbol, name: bt.name, dec: bt.dec, supply: bt.supply,
      imageUrl: bt.image, imageProxy: bt.image ? `${PUBLIC_BASE}/img/${bt.a}` : null, imageSrc: bt.imgSrc || null, socials: bt.socials || null,
      quote: qt.a, qsym: qt.symbol, fee: p.fee,
      createdAt: p.cT, createdBlock: p.cB,
      price: p.pu, priceQ: p.pq, mc: p.mc, liq: p.liq,
      v5m: r2(w5.vol), v1h: r2(w1.vol), v24h: r2(w24.vol),
      b5m: w5.b, s5m: w5.s, b1h: w1.b, s1h: w1.s, b24h: w24.b, s24h: w24.s,
      bv24h: r2(w24.bv), sv24h: r2(w24.sv),
      ch5m: rnd(this.change(p, 300)), ch1h: rnd(this.change(p, 3600)), ch24h: rnd(this.change(p, 86400)),
      fees24h: r2(w24.vol * (p.fee || 0) / 1e6),
      traders: p.makers?.size || 0, holders: hi.holders, top10: rnd(hi.top10), dev: rnd(hi.dev), devAddr: p.creator,
      lastTrade: p.lastT, migratedAt: p.grad || null, launchpad: p.lp, graduatedAt: p.grad || null,
      progress: (() => { const b = this.progressBps(p); return b === null ? null : b / 100; })(),
      feesQ: p.feeQ ?? null, feesUsd: p.feeQ != null ? r2(p.feeQ * (this.quoteUsd.get(p.quote!) || 0)) : null, gradMc: rnd(this.gradMcUsd(p)),
    };
  }

  /** Pulse column membership (rules documented in README). */
  columns() {
    const now = nowS(); const nw: Pool[] = [], st: Pool[] = [], mg: Pool[] = [];
    for (const p of this.pools.values()) {
      if (!p.ready || p.excluded || !p.pq) continue;
      if (!p.lp) continue; // Pulse lists launchpad coins only (Montra / Eleos / Ascend); plain pools stay searchable
      const age = now - p.cT;
      if (p.grad) { if (this.isMontra(p) && now - p.grad < PULSE.MIGRATED_MAX_AGE_S) mg.push(p); continue; }
      const prog = this.progressBps(p);
      if (prog !== null && prog >= 5000 && age <= PULSE.STRETCH_MAX_AGE_S) { st.push(p); continue; } // Montra "graduating": ≥50% to the line
      if (age <= PULSE.NEW_MAX_AGE_S) nw.push(p);
    }
    const N = PULSE.COLUMN_SIZE;
    nw.sort((a, b) => b.cB - a.cB || (b.id < a.id ? -1 : 1));
    st.sort((a, b) => (this.progressBps(b) || 0) - (this.progressBps(a) || 0) || b.mc - a.mc);
    mg.sort((a, b) => (b.grad || 0) - (a.grad || 0) || b.mc - a.mc);
    return { new: nw.slice(0, N), stretch: st.slice(0, N), migrated: mg.slice(0, N) };
  }

  findPool(idOrToken: string): Pool | undefined {
    const k = idOrToken.toLowerCase(); const p = this.pools.get(k); if (p) return p;
    let best: Pool | undefined;
    for (const q of this.pools.values()) if (q.ready && !q.excluded && q.base === k && (!best || q.liq > best.liq)) best = q;
    return best;
  }

  // ---------------- chain loop ----------------
  async backfill() {
    const head = parseInt(await rpc<string>('eth_blockNumber'), 16); this.head = head;
    await this.scanRegistry(head);
    await this.seedAnchors();
    const from = Math.max(0, head - BACKFILL_BLOCKS);
    await this.rangeIngest(from, head, [[T.V4_SWAP, T.V4_MODLIQ, T.V3_SWAP, T.V2_SWAP, T.VELO_SWAP, T.SYNC, T.SYNC_SOLIDLY, T.V4_INIT, T.ELEOS_LAUNCH, T.MONTRA_LAUNCH, T.MONTRA_GRAD]]);
    this.processed = head;
    await this.catchToHead(); // a slow cold backfill falls behind; catch up non-live before going live
    console.log(`[backfill] done; pools active=${[...this.pools.values()].filter(p => p.lastT).length}`);
    // holders for everything that can appear in pulse
    const cols = this.columns(); for (const c of [cols.new, cols.stretch, cols.migrated]) for (const p of c) this.queueHolders(p.base!, false, p.cB);
    for (const p of [...cols.new, ...cols.stretch, ...cols.migrated]) this.resolveCreator(p).catch(() => {});
    this.ready = true;
  }

  /** Fetch [from,to] in parallel chunks and process strictly in order (non-live). */
  async rangeIngest(from: number, to: number, topics: any[]) {
    const t0 = Date.now(); const step = Number(process.env.RANGE_STEP || 3000); const ranges: [number, number][] = [];
    for (let s = from; s <= to; s += step) ranges.push([s, Math.min(to, s + step - 1)]);
    const results: (Log[] | undefined)[] = []; let next = 0, done = 0, total = 0; let failed: any = null;
    const fetcher = async () => { while (next < ranges.length && !failed) { while (next - done > AHEAD) await sleep(20); const i = next++; for (let a = 0; ; a++) { try { results[i] = await getLogsRange({ topics }, ranges[i][0], ranges[i][1]); break; } catch (e) { if (a >= 8) { failed = e; break; } await sleep(500 * (a + 1)); } } } };
    const fetchers = Promise.all(Array.from({ length: AHEAD < 4 ? 2 : 8 }, fetcher));
    for (let i = 0; i < ranges.length; i++) {
      while (!results[i]) { if (failed) throw failed; await sleep(20); }
      const logs = results[i]!.filter(l => this.isRegistry(l) || this.poolOf(l) || ((l.topics[0] === T.V4_SWAP || l.topics[0] === T.V4_MODLIQ) && V4_MANAGERS[l.address.toLowerCase()])).sort(cmpLog); results[i] = [];
      total += logs.length; await this.processLogs(logs, false); done++;
      if (!this.ready && ranges[i][1] > this.processed) this.processed = ranges[i][1]; // checkpoint: a crash resumes via catchUp
      if (done % 10 === 0) console.log(`[backfill] ${done}/${ranges.length} chunks, ${total} logs`);
    }
    await fetchers;
    console.log(`[backfill] ${total} logs over ${to - from} blocks in ${Date.now() - t0}ms`);
  }
  private isRegistry(l: Log) { const t = l.topics[0]; return t === T.V4_INIT || t === T.V3_POOL || t === T.AERO_CL_POOL || t === T.V2_PAIR || t === T.SOLIDLY_PAIR || t === T.VELO_POOL || t === T.MONTRA_LAUNCH || t === T.ELEOS_LAUNCH || t === T.MONTRA_GRAD; }

  /** Bounded, non-live catch-up to the current head (no per-log live side effects, chunked memory). */
  async catchToHead(maxLag = 300) {
    for (let i = 0; i < 6; i++) {
      const head = parseInt(await rpc<string>('eth_blockNumber'), 16); if (head > this.head) this.head = head;
      if (head - this.processed <= maxLag) return;
      const t = Date.now(); const from = this.processed + 1;
      await this.rangeIngest(from, head, [LIVE_TOPICS.filter(t => t !== T.TRANSFER)]);
      this.processed = head; console.log(`[catchup] ${head - from + 1} blocks to head in ${Date.now() - t}ms`);
    }
  }

  /** After restoring a snapshot: ingest the gap (registry + swaps) then go live. */
  async catchUp() {
    const head = parseInt(await rpc<string>('eth_blockNumber'), 16); this.head = head;
    if (head - this.processed > BACKFILL_BLOCKS) { console.log('[catchup] snapshot too old, full backfill'); this.processed = 0; return this.backfill(); }
    await this.rangeIngest(this.processed + 1, head, [LIVE_TOPICS.filter(t => t !== T.TRANSFER)]);
    this.processed = head; await this.catchToHead(); this.ready = true;
    const cols = this.columns(); for (const p of [...cols.new, ...cols.stretch, ...cols.migrated]) { this.queueHolders(p.base!, false, p.cB); this.resolveCreator(p).catch(() => {}); }
  }

  // ---------------- live: Conduit WSS push (primary) + HTTP polling (fallback) ----------------
  private q: Promise<void> = Promise.resolve();
  private enqueue(fn: () => Promise<void>) { this.q = this.q.then(() => withPrio('critical', fn)).catch(e => console.log('[live] ingest error', e?.message || e)); return this.q; }
  private seenLogs = new Map<number, Set<number>>(); private dedupeFloor = 0; private maxSeenB = 0;
  /** true the first time a (block, logIndex) is seen; logs at/below the floor count as already processed */
  private fresh(l: Log) {
    const b = parseInt(l.blockNumber, 16), i = parseInt(l.logIndex, 16);
    if (b <= this.dedupeFloor) return false;
    let st = this.seenLogs.get(b); if (!st) { this.seenLogs.set(b, st = new Set()); }
    if (st.has(i)) return false; st.add(i);
    if (b > this.maxSeenB) { this.maxSeenB = b; if (this.seenLogs.size > 3500) { const cut = b - 3000; for (const k of this.seenLogs.keys()) if (k < cut) this.seenLogs.delete(k); this.dedupeFloor = Math.max(this.dedupeFloor, cut - 1); } }
    return true;
  }
  private async ingestFresh(logs: Log[], seenAt: number, advance: boolean) {
    const f = logs.filter(l => !l.removed && this.fresh(l)); if (!f.length) return;
    f.sort(cmpLog);
    if (advance) { const mb = parseInt(f[f.length - 1].blockNumber, 16); if (mb > this.processed) this.processed = mb; if (mb > this.head) this.head = mb; }
    await this.ingest(f, seenAt);
  }
  private wsBuf: Log[] = []; private wsBufAt = 0; private wsTimer: NodeJS.Timeout | null = null; private wsHold = false; private holdBuf: { logs: Log[]; at: number }[] = [];
  private flushWs() {
    this.wsTimer = null; const b = this.wsBuf, at = this.wsBufAt; this.wsBuf = []; this.wsBufAt = 0; if (!b.length) return;
    if (this.wsHold) { this.holdBuf.push({ logs: b, at }); return; }
    this.lat.wsLogs += b.length; this.enqueue(() => this.ingestFresh(b, at, true));
  }
  private startWs() {
    const ws = new ChainWS(RPC_WSS, LIVE_TOPICS.filter(t => t !== T.TRANSFER), WS_SUB_HEADS); this.cws = ws;
    ws.on('log', (l: Log, at: number) => {
      // a log from a newer block flushes the previous block's batch immediately (keeps per-tx logs together)
      if (this.wsBuf.length && this.wsBuf[this.wsBuf.length - 1].blockNumber !== l.blockNumber) { if (this.wsTimer) clearTimeout(this.wsTimer); this.flushWs(); }
      this.wsBuf.push(l); if (!this.wsBufAt) this.wsBufAt = at;
      if (!this.wsTimer) this.wsTimer = setTimeout(() => this.flushWs(), WS_COALESCE_MS);
    });
    let lastBlockEmit = 0;
    ws.on('head', (n: number) => {
      if (n > this.head) this.head = n; this.lat.lastBlockSeenMs = Date.now();
      const now = Date.now(); if (now - lastBlockEmit >= 250) { lastBlockEmit = now; this.lat.lastLagBlocks = this.head - this.processed; this.emit('block', this.processed, this.head); }
    });
    ws.on('up', () => { withPrio('critical', () => this.gapFill()).catch(e => console.log('[ws] gap fill error', e?.message)); });
    ws.start();
  }
  /** after (re)subscribing: fetch blocks we may have missed over HTTP, while holding new WS logs so order is kept */
  private async gapFill() {
    this.wsHold = true;
    try {
      const bn = parseInt(await rpc<string>('eth_blockNumber', [], 5000, { maxWaitMs: 0 }), 16); if (bn > this.head) this.head = bn;
      if (bn - this.processed > 300) { // long outage: bounded non-live catch-up, then live for the tail
        await this.enqueue(async () => { await this.rangeIngest(this.processed + 1, bn - 20, [LIVE_TOPICS.filter(t => t !== T.TRANSFER)]); this.processed = Math.max(this.processed, bn - 20); });
      }
      const from = this.processed + 1;
      if (bn >= from) {
        const logs = await getLogsRange({ topics: [LIVE_TOPICS.filter(t => t !== T.TRANSFER)] }, from, bn);
        this.lat.gapFills++; this.lat.gapLogs += logs.length;
        if (bn - from > 5) console.log(`[ws] gap fill ${bn - from + 1} blocks, ${logs.length} logs`);
        const at = Date.now(); await this.enqueue(() => this.ingestFresh(logs, at, true));
        if (bn > this.processed) this.processed = bn;
      }
    } finally {
      this.wsHold = false; const held = this.holdBuf; this.holdBuf = [];
      for (const h of held) { this.lat.wsLogs += h.logs.length; this.enqueue(() => this.ingestFresh(h.logs, h.at, true)); }
    }
  }
  /** holder Transfers are not on the WS subscription (volume/CU); poll them over the free public lane */
  private tProcessed = 0;
  private async pollTransfers() {
    const to = this.head; if (to <= this.tProcessed) return;
    const from = Math.max(this.tProcessed + 1, to - 2000);
    const logs = await getLogsRange({ topics: [T.TRANSFER] }, from, to);
    this.tProcessed = to; this.lat.transferPolls++;
    this.matchMakers(logs);
    if (logs.length) { const at = Date.now(); await this.enqueue(() => this.ingestFresh(logs, at, false)); }
  }
  /** periodic safety net: re-read the last ~60s over HTTP and ingest anything the socket dropped */
  private async reconcile() {
    const to = this.processed - 5, from = Math.max(this.dedupeFloor + 1, to - 600); if (to <= from) return;
    const logs = await getLogsRange({ topics: [LIVE_TOPICS.filter(t => t !== T.TRANSFER)] }, from, to);
    const miss = logs.filter(l => { const st = this.seenLogs.get(parseInt(l.blockNumber, 16)); return !l.removed && !(st && st.has(parseInt(l.logIndex, 16))); });
    this.lat.recons++;
    if (miss.length) { this.lat.reconMissed += miss.length; console.log(`[ws] reconcile: ${miss.length} logs missed by socket in blocks ${from}-${to}, ingesting`); const at = Date.now(); await this.enqueue(() => this.ingestFresh(miss, at, false)); }
  }

  async live() {
    if (rpcPhase.startup) { rpcPhase.startup = false; console.log(`[rpc] startup done; one-off keyed spend ${rpcPhase.startupSpent} CU`); markLive(); }
    this.dedupeFloor = this.processed; this.tProcessed = this.processed;
    if (RPC_WSS) this.startWs(); else console.log('[live] no RPC_WS_URL: HTTP polling only');
    let emptyStreak = 0, lastRecon = Date.now(), lastT = 0;
    for (;;) {
      const t0 = Date.now();
      try {
        if (this.cws?.up && !this.wsHold) {
          this.lat.mode = 'wss';
          if (t0 - lastT >= TRANSFER_POLL_MS) { lastT = t0; await withPrio('live', () => this.pollTransfers()); }
          if (t0 - lastRecon >= RECON_MS) { lastRecon = t0; await withPrio('bg', () => this.reconcile()); }
          await sleep(50); continue;
        }
        if (this.cws?.up) { await sleep(20); continue; } // gap fill in progress
        this.lat.mode = 'http-poll';
        await withPrio('critical', async () => {
        const lag = this.head - this.processed;
        let logs: Log[]; let bn: number;
        if (lag > 1500 || emptyStreak > 20) {
          bn = parseInt(await rpc<string>('eth_blockNumber'), 16);
          const to = Math.min(bn, this.processed + 2000);
          logs = await getLogsRange({ topics: [LIVE_TOPICS] }, this.processed + 1, to);
          this.head = Math.max(this.head, bn); const at = Date.now(); await this.enqueue(() => this.ingestFresh(logs, at, false)); this.processed = Math.max(this.processed, to); emptyStreak = 0;
        } else {
          const [b, lg] = await rpcBatch([['eth_blockNumber', []], ['eth_getLogs', [{ fromBlock: hex(this.processed + 1), toBlock: 'latest', topics: [LIVE_TOPICS] }]]], 5000);
          bn = b ? parseInt(b, 16) : this.head; this.head = Math.max(this.head, bn);
          logs = (lg || []) as Log[];
          if (logs.length) {
            const at = Date.now(); await this.enqueue(() => this.ingestFresh(logs, at, false));
            this.processed = Math.max(this.processed, parseInt(logs[logs.length - 1].blockNumber, 16)); emptyStreak = 0;
          } else if (bn > this.processed + 3) emptyStreak++;
        }
        });
        this.tProcessed = this.processed;
        this.lat.polls++; this.lat.pollMs = Date.now() - t0; this.lat.lastLagBlocks = this.head - this.processed;
        this.emit('block', this.processed, this.head);
      } catch (e: any) {
        console.log('[live] poll error', e.message); await sleep(500);
      }
      const dt = Date.now() - t0; if (dt < POLL_MS) await sleep(POLL_MS - dt);
    }
  }

  private async ingest(logs: Log[], seenAt?: number) {
    const now = Date.now();
    const rel = logs.filter(l => !l.removed && (l.topics[0] === T.TRANSFER ? this.holders.has(l.address.toLowerCase()) : true));
    if (rel.length) { this.lat.lastBlockSeenMs = now; this.lat.logs += rel.length; }
    if (rel.length) await this.processLogs(rel, true, seenAt);
  }

  async refreshSupplies() { // burns/mints change supply; refresh active bases every 5 min
    for (;;) {
      await sleep(60_000);
      const act = [...this.pools.values()].filter(p => p.ready && !p.excluded && p.lastT > nowS() - 3600).map(p => p.base!);
      const toks = [...new Set(act)].filter(a => (Date.now() - (this.tokens.get(a)?.supAt || 0)) > 300_000);
      for (let i = 0; i < toks.length; i += 100) {
        const chunk = toks.slice(i, i + 100);
        const res = await rpcBatch(chunk.map(a => ['eth_call', [{ to: a, data: SEL.totalSupply }, 'latest']] as [string, unknown[]])).catch(() => []);
        chunk.forEach((a, k) => { const t = this.tokens.get(a); if (t && res[k] && res[k] !== '0x') { t.supply = Number(u(res[k].slice(2))) / 10 ** t.dec; t.supAt = Date.now(); } });
      }
    }
  }
}

export function cmpLog(a: Log, b: Log) { return parseInt(a.blockNumber, 16) - parseInt(b.blockNumber, 16) || parseInt(a.logIndex, 16) - parseInt(b.logIndex, 16); }
const AHEAD = Number(process.env.RANGE_AHEAD || 10);
const HOLDER_MAX_LOGS = Number(process.env.HOLDER_MAX_LOGS || 80_000);
const HOLDER_WORKERS = Number(process.env.HOLDER_WORKERS || 3);
const HOLDER_STEP = Number(process.env.HOLDER_STEP || 50_000);
const HOLDER_MAX_ADDRS = Number(process.env.HOLDER_MAX_ADDRS || 50_000);
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
const r2 = (x: number) => Math.round(x * 100) / 100;
const rnd = (x: number | null) => (x === null || !isFinite(x) ? null : Math.round(x * 100) / 100);
export { balanceOfData };
