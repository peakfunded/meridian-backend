import { AsyncLocalStorage } from 'async_hooks';
import { RPC_HTTP, RPC_HTTP_KEYED, redact } from './config';

/** request priority, carried through awaits: critical = live ingest path (new-pool metadata, gap fills),
 *  live = trade makers, bg = enrichment/backfills. bg may only use the public bucket above a reserve,
 *  so it can never starve the live path, and never overflows to the keyed (CU-metered) lane. */
export type Prio = 'critical' | 'live' | 'bg';
export const prio = new AsyncLocalStorage<Prio>();
export const withPrio = <T>(p: Prio, fn: () => T): T => prio.run(p, fn);
const RESERVE: Record<Prio, number> = { critical: 0, live: 3, bg: 6 };

export interface Log {
  address: string; topics: string[]; data: string; blockNumber: string; transactionHash: string;
  logIndex: string; blockTimestamp?: string; removed?: boolean; transactionIndex?: string;
}

class RpcError extends Error { constructor(public code: number, msg: string) { super(msg); } }

// ---------- lanes ----------
// public: Conduit public endpoint(s) — free (no CUs) but 25 req/s. Every HTTP call goes here first,
//         paced by a token bucket (items in a batch count individually).
// keyed:  RPC_HTTP_URL (Conduit API key) — 250 req/s but every call burns CUs from the 100M/month
//         free plan. Used only as overflow when the public bucket is empty / rate-limited, and only
//         while the keyed CU budget bucket (KEYED_CU_PER_S) has room. Never logged.
const CU: Record<string, number> = { eth_chainId: 0, net_version: 0, eth_blockNumber: 10, eth_subscribe: 10, eth_unsubscribe: 10,
  eth_getTransactionByHash: 15, eth_getTransactionReceipt: 15, eth_getBlockByNumber: 15, eth_getBalance: 20, eth_getCode: 20,
  eth_call: 75, eth_getLogs: 75, eth_estimateGas: 100, eth_getBlockReceipts: 200 };
export const cuOf = (m: string) => CU[m] ?? 10;
const PUBLIC_RPS = Number(process.env.PUBLIC_RPS || 23);
const KEYED_CU_PER_S = Number(process.env.KEYED_CU_PER_S || 25); // 25 CU/s ~= 65M CU / 30 days
const KEYED_BURST = KEYED_CU_PER_S * 600;
type Ep = { url: string; keyed: boolean; fails: number; until: number; lat: number };
const pubEps: Ep[] = RPC_HTTP.map(url => ({ url, keyed: false, fails: 0, until: 0, lat: 0 }));
const keyEp: Ep | null = RPC_HTTP_KEYED ? { url: RPC_HTTP_KEYED, keyed: true, fails: 0, until: 0, lat: 0 } : null;
const KEYED_RPS = Number(process.env.KEYED_RPS || 120); // Conduit free key: 250 req/s; stay well under it
const bucket = { pub: PUBLIC_RPS, pubAt: Date.now(), cu: KEYED_BURST, cuAt: Date.now(), kr: KEYED_RPS, krAt: Date.now() };
/** cold start (backfill of ~3h + metadata for thousands of tokens) may spend a one-off keyed allowance
 *  in parallel with the public lane so the indexer is ready in ~2 min instead of ~15. */
export const rpcPhase = { startup: true, startupCu: Number(process.env.STARTUP_KEYED_CU || 3_000_000), startupSpent: 0 };
function refill() {
  const now = Date.now();
  bucket.pub = Math.min(PUBLIC_RPS, bucket.pub + (now - bucket.pubAt) / 1000 * PUBLIC_RPS); bucket.pubAt = now;
  bucket.kr = Math.min(KEYED_RPS, bucket.kr + (now - bucket.krAt) / 1000 * KEYED_RPS); bucket.krAt = now;
  bucket.cu = Math.min(KEYED_BURST, bucket.cu + (now - bucket.cuAt) / 1000 * KEYED_CU_PER_S); bucket.cuAt = now;
}
export const rpcStats = {
  calls: 0, errors: 0, lastLatencyMs: 0, publicCalls: 0, publicItems: 0, keyedCalls: 0, keyedItems: 0, keyedCu: 0, wsCu: 0,
  byMethodKeyed: {} as Record<string, number>, since: Date.now(), publicRateLimited: 0,
};
let liveBase: { t: number; keyed: number; ws: number } | null = null;
export function markLive() { liveBase = { t: Date.now(), keyed: rpcStats.keyedCu, ws: rpcStats.wsCu }; }
export function addWsCu(n: number) { rpcStats.wsCu += n; }
export function cuReport() {
  const b = liveBase || { t: rpcStats.since, keyed: 0, ws: 0 };
  const hrs = (Date.now() - b.t) / 3.6e6; const total = rpcStats.keyedCu - b.keyed + rpcStats.wsCu - b.ws;
  const perMonth = hrs > 0 ? total / hrs * 24 * 30 : 0;
  return { steadyStateSinceIso: liveBase ? new Date(liveBase.t).toISOString() : null, steadyHours: +hrs.toFixed(3), steadyCu: total, cuPerSec: hrs > 0 ? +(total / hrs / 3600).toFixed(2) : 0, keyedHttpCu: rpcStats.keyedCu, wsCu: rpcStats.wsCu,
    projectedCuPerMonth: Math.round(perMonth), freeTierPct: +(perMonth / 1e8 * 100).toFixed(2), keyedBudgetCuPerS: KEYED_CU_PER_S,
    startupKeyedCu: rpcPhase.startupSpent, steadyKeyedCu: rpcStats.keyedCu - rpcPhase.startupSpent, keyedCalls: rpcStats.keyedCalls, keyedItems: rpcStats.keyedItems, byMethodKeyed: rpcStats.byMethodKeyed,
    publicCalls: rpcStats.publicCalls, publicItems: rpcStats.publicItems, publicRateLimited: rpcStats.publicRateLimited,
    note: 'CU weights from docs.conduit.xyz/rpc-nodes/information/compute-units; WS notifications counted at 0 CU (only eth_subscribe is metered per docs)' };
}
const sleepMs = (ms: number) => new Promise(r => setTimeout(r, ms));

/** choose a lane for n items costing cu; waits for the public bucket unless keyed budget allows overflow. */
async function lane(n: number, cu: number, preferKeyed: boolean, maxWaitMs: number): Promise<Ep> {
  const t0 = Date.now(); const pr: Prio = prio.getStore() || 'bg';
  for (;;) {
    refill(); const now = Date.now();
    const pub = pubEps.filter(e => e.until <= now);
    const st = rpcPhase.startup && rpcPhase.startupCu - rpcPhase.startupSpent >= cu;
    const keyOk = keyEp && keyEp.until <= now && bucket.kr >= n && (st || (pr !== 'bg' && bucket.cu >= cu));
    const take = () => { bucket.kr -= n; if (st) rpcPhase.startupSpent += cu; else bucket.cu -= cu; return keyEp!; };
    if (preferKeyed && keyOk) return take();
    if (pub.length && bucket.pub - Math.min(n, PUBLIC_RPS) >= RESERVE[pr]) { bucket.pub -= n; return pub[(rr++) % pub.length]; }
    const waited = Date.now() - t0;
    if (keyOk && (st || pr === 'critical' || waited >= maxWaitMs || !pub.length)) return take();
    if (!pub.length && !keyEp) return pubEps[(rr++) % pubEps.length];
    await sleepMs(Math.max(5, Math.ceil((n + RESERVE[pr] - bucket.pub) / PUBLIC_RPS * 1000)));
  }
}
let rr = 0;
const methodsOf = (body: any): string[] => (Array.isArray(body) ? body : [body]).map((x: any) => x.method);

export interface RpcOpts { keyed?: boolean; maxWaitMs?: number }
async function post(body: unknown, timeoutMs: number, o: RpcOpts = {}): Promise<any> {
  let lastErr: any; const ms = methodsOf(body); const n = ms.length; const cu = ms.reduce((a, m) => a + cuOf(m), 0);
  for (let attempt = 0; attempt < 4; attempt++) {
    const ep = await lane(n, cu, !!o.keyed, attempt ? 0 : (o.maxWaitMs ?? 250));
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), timeoutMs);
    const t0 = Date.now();
    try {
      rpcStats.calls++;
      if (ep.keyed) { rpcStats.keyedCalls++; rpcStats.keyedItems += n; rpcStats.keyedCu += cu; for (const m of ms) rpcStats.byMethodKeyed[m] = (rpcStats.byMethodKeyed[m] || 0) + 1; }
      else { rpcStats.publicCalls++; rpcStats.publicItems += n; }
      const r = await fetch(ep.url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: ctl.signal });
      if (r.status === 429 || r.status >= 500) { if (ep.keyed && r.status === 429) { ep.until = Date.now() + 1000; bucket.kr = 0; } if (!ep.keyed && r.status === 429) { rpcStats.publicRateLimited++; bucket.pub = Math.min(bucket.pub, 0); } throw new Error('http ' + r.status + (ep.keyed ? ' (keyed)' : ' (public)')); }
      if (r.status === 401 || r.status === 403) { ep.until = Date.now() + 60000; throw new Error('http ' + r.status + (ep.keyed ? ' (keyed: key rejected or CU limit reached)' : '')); }
      const j = await r.json();
      if (!Array.isArray(j) && j?.error?.code === -32017) { if (!ep.keyed) rpcStats.publicRateLimited++; throw new Error('rate limited'); }
      ep.lat = Date.now() - t0; rpcStats.lastLatencyMs = ep.lat; ep.fails = 0;
      return j;
    } catch (e: any) {
      rpcStats.errors++; lastErr = new Error(redact(String(e?.message || e))); ep.fails++;
      if (ep.fails >= 3) ep.until = Date.now() + Math.min(30000, 1000 * ep.fails);
      await sleepMs(100 * 2 ** attempt + Math.random() * 100);
    } finally { clearTimeout(timer); }
  }
  throw lastErr;
}

export async function rpc<T = any>(method: string, params: unknown[] = [], timeoutMs = 8000, o: RpcOpts = {}): Promise<T> {
  const j = await post({ jsonrpc: '2.0', id: 1, method, params }, timeoutMs, o);
  if (j.error) throw new RpcError(j.error.code, j.error.message);
  return j.result as T;
}

/** JSON-RPC batch. The public Conduit RPC rate-limits items inside a batch (~7), so we send
 *  small batches in parallel and retry items that came back rate-limited. Returns results in
 *  order (null for items that errored for good). */
export async function rpcBatch(calls: [string, unknown[]][], timeoutMs = 10000, size = 5, conc = 6, o: RpcOpts = {}): Promise<any[]> {
  if (!calls.length) return [];
  const out: any[] = new Array(calls.length).fill(null);
  let todo = calls.map((_, i) => i);
  for (let round = 0; round < 6 && todo.length; round++) {
    const chunks: number[][] = []; for (let i = 0; i < todo.length; i += size) chunks.push(todo.slice(i, i + size));
    const retry: number[] = []; let ci = 0;
    await Promise.all(Array.from({ length: Math.min(conc, chunks.length) }, async () => {
      while (ci < chunks.length) {
        const ch = chunks[ci++];
        try {
          const j = await post(ch.map((idx, k) => ({ jsonrpc: '2.0', id: k, method: calls[idx][0], params: calls[idx][1] })), timeoutMs, o);
          const arr: any[] = Array.isArray(j) ? j : [j]; const byId = new Map(arr.map(x => [x.id, x]));
          ch.forEach((idx, k) => { const x = byId.get(k); if (x && !x.error) out[idx] = x.result; else if (!x || x.error?.code === -32017 || /rate/i.test(x.error?.message || '')) retry.push(idx); });
        } catch { retry.push(...ch); }
      }
    }));
    todo = retry; if (todo.length) await new Promise(r => setTimeout(r, 60 * (round + 1) + Math.random() * 60));
  }
  return out;
}

export const hex = (n: number) => '0x' + n.toString(16);

/** getLogs over a range; splits the range automatically on "too many results". */
export async function getLogsRange(filter: { address?: string | string[]; topics?: any[] }, from: number, to: number): Promise<Log[]> {
  try {
    return await rpc<Log[]>('eth_getLogs', [{ ...filter, fromBlock: hex(from), toBlock: hex(to) }], 20000);
  } catch (e: any) {
    if ((e.code === -32005 || /limit|too many|range/i.test(e.message)) && to > from) {
      const mid = Math.floor((from + to) / 2);
      const a = await getLogsRange(filter, from, mid);
      const b = await getLogsRange(filter, mid + 1, to);
      return a.concat(b);
    }
    throw e;
  }
}

// ---------- ABI helpers ----------
export const word = (data: string, i: number) => data.slice(2 + i * 64, 2 + (i + 1) * 64);
export const u = (w: string) => { const h = (w || '0').replace(/^0x/, ''); return BigInt('0x' + (h || '0')); };
export const sN = (w: string, bits: number) => { let v = u(w) & ((1n << BigInt(bits)) - 1n); if (v >= 1n << BigInt(bits - 1)) v -= 1n << BigInt(bits); return v; };
export const s256 = (w: string) => { let v = u(w); if (v >= 1n << 255n) v -= 1n << 256n; return v; };
export const addr = (w: string) => '0x' + w.slice(-40).toLowerCase();
export function decodeString(res: string | null): string | null {
  if (!res || res === '0x') return null;
  try {
    const d = res.slice(2);
    if (d.length === 64) { // bytes32
      return Buffer.from(d, 'hex').toString('utf8').replace(/\0+$/, '') || null;
    }
    const off = Number(u(d.slice(0, 64))) * 2;
    const len = Number(u(d.slice(off, off + 64)));
    return Buffer.from(d.slice(off + 64, off + 64 + len * 2), 'hex').toString('utf8').replace(/\0/g, '').trim() || null;
  } catch { return null; }
}
export const SEL = { name: '0x06fdde03', symbol: '0x95d89b41', decimals: '0x313ce567', totalSupply: '0x18160ddd', token0: '0x0dfe1681', token1: '0xd21220a7', factory: '0xc45a0155', fee: '0xddca3f43', tickSpacing: '0xd0c93a7c', balanceOf: '0x70a08231', getReserves: '0x0902f1ac', slot0: '0x3850c7bd', liquidity: '0x1a686502', stable: '0x22be3de1', logo: '0xfb7f21eb', tokenURI: '0x3c130d90', creator: '0x02d05d3f', image: '0xf3ccaac0' };
export const balanceOfData = (a: string) => SEL.balanceOf + a.slice(2).padStart(64, '0');
