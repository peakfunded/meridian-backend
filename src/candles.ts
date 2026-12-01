import { TF } from './config';

// [time(sec), open, high, low, close, volumeUsd, volumeQuote]
export type Bar = [number, number, number, number, number, number, number];

export class CandleSet {
  // per tf: bars in quote-native price and in USD price (same timestamps)
  usd: Record<string, Bar[]> = {};
  nat: Record<string, Bar[]> = {};
  lastUsd = 0; lastNat = 0;

  constructor() { for (const k of Object.keys(TF)) { this.usd[k] = []; this.nat[k] = []; } }

  /** Seed the last price (e.g. from Initialize) so the first candle opens at the right level. */
  seed(pUsd: number, pNat: number) { if (!this.lastNat) { this.lastUsd = pUsd; this.lastNat = pNat; } }

  /** Apply a trade. Returns the changed bars per tf (for streaming). */
  apply(tsSec: number, pUsd: number, pNat: number, volUsd: number, volNat: number): Record<string, { usd: Bar; nat: Bar }> {
    const out: Record<string, { usd: Bar; nat: Bar }> = {};
    for (const [k, { sec, keep }] of Object.entries(TF)) {
      const t = tsSec - (tsSec % sec);
      out[k] = {
        usd: upd(this.usd[k], t, pUsd, volUsd, volNat, this.lastUsd, keep, sec),
        nat: upd(this.nat[k], t, pNat, volUsd, volNat, this.lastNat, keep, sec),
      };
    }
    this.lastUsd = pUsd; this.lastNat = pNat;
    return out;
  }

  /** Re-price USD bars' tail is not needed: USD bars are built from USD trade prices at trade time. */
  get(tf: string, unit: 'usd' | 'native', limit: number, before?: number): Bar[] {
    const arr = (unit === 'usd' ? this.usd : this.nat)[tf] || [];
    let end = arr.length;
    if (before) { while (end > 0 && arr[end - 1][0] >= before) end--; }
    return arr.slice(Math.max(0, end - limit), end);
  }

  toJSON() { return { u: this.usd, n: this.nat, lu: this.lastUsd, ln: this.lastNat }; }
  static from(j: any): CandleSet {
    const c = new CandleSet();
    for (const k of Object.keys(TF)) { c.usd[k] = j?.u?.[k] || []; c.nat[k] = j?.n?.[k] || []; }
    c.lastUsd = j?.lu || 0; c.lastNat = j?.ln || 0; return c;
  }
}

function upd(arr: Bar[], t: number, p: number, vu: number, vn: number, prev: number, keep: number, sec: number): Bar {
  const last = arr[arr.length - 1];
  if (last && last[0] === t) {
    if (p > last[2]) last[2] = p;
    if (p < last[3]) last[3] = p;
    last[4] = p; last[5] += vu; last[6] += vn;
    return last;
  }
  if (last && last[0] > t) { // out-of-order (should not happen; logs are processed in order) — merge into last
    last[4] = p; last[5] += vu; last[6] += vn; return last;
  }
  const o = prev > 0 ? prev : p; // open = previous close for continuity (Axiom/GMGN behaviour)
  const bar: Bar = [t, o, Math.max(o, p), Math.min(o, p), p, vu, vn];
  arr.push(bar);
  // retain a fixed time horizon (keep * tf seconds), not a bar count — bounds memory for sparse pools
  const horizon = t - keep * sec;
  if (arr.length > 64 && arr[0][0] < horizon) { let k = 0; while (k < arr.length && arr[k][0] < horizon) k++; arr.splice(0, k); }
  else if (arr.length > keep * 1.1) arr.splice(0, arr.length - keep);
  return bar;
}
