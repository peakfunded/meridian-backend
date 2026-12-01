import { RPC_HTTP } from './config';

export interface Log {
  address: string; topics: string[]; data: string; blockNumber: string; transactionHash: string;
  logIndex: string; blockTimestamp?: string; removed?: boolean; transactionIndex?: string;
}

class RpcError extends Error { constructor(public code: number, msg: string) { super(msg); } }

let rr = 0;
const health = RPC_HTTP.map(url => ({ url, fails: 0, until: 0, lat: 0 }));
export const rpcStats = { calls: 0, errors: 0, lastLatencyMs: 0, endpoints: health };

function pick() {
  const now = Date.now();
  const ok = health.filter(h => h.until <= now);
  const list = ok.length ? ok : health;
  return list[(rr++) % list.length];
}

async function post(body: unknown, timeoutMs: number): Promise<any> {
  let lastErr: any;
  for (let attempt = 0; attempt < 4; attempt++) {
    const ep = pick();
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), timeoutMs);
    const t0 = Date.now();
    try {
      rpcStats.calls++;
      const r = await fetch(ep.url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: ctl.signal });
      if (r.status === 429 || r.status >= 500) throw new Error('http ' + r.status);
      const j = await r.json();
      if (!Array.isArray(j) && j?.error?.code === -32017) throw new Error('rate limited');
      ep.lat = Date.now() - t0; rpcStats.lastLatencyMs = ep.lat; ep.fails = 0;
      return j;
    } catch (e: any) {
      rpcStats.errors++; lastErr = e; ep.fails++;
      if (ep.fails >= 3) ep.until = Date.now() + Math.min(30000, 1000 * ep.fails);
      await new Promise(res => setTimeout(res, 100 * 2 ** attempt + Math.random() * 100));
    } finally { clearTimeout(timer); }
  }
  throw lastErr;
}

export async function rpc<T = any>(method: string, params: unknown[] = [], timeoutMs = 8000): Promise<T> {
  const j = await post({ jsonrpc: '2.0', id: 1, method, params }, timeoutMs);
  if (j.error) throw new RpcError(j.error.code, j.error.message);
  return j.result as T;
}

/** JSON-RPC batch. The public Conduit RPC rate-limits items inside a batch (~7), so we send
 *  small batches in parallel and retry items that came back rate-limited. Returns results in
 *  order (null for items that errored for good). */
export async function rpcBatch(calls: [string, unknown[]][], timeoutMs = 10000, size = 5, conc = 6): Promise<any[]> {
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
          const j = await post(ch.map((idx, k) => ({ jsonrpc: '2.0', id: k, method: calls[idx][0], params: calls[idx][1] })), timeoutMs);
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
