import { TF } from './config';

// [time(sec), open, high, low, close, volumeUsd, volumeQuote]
export type Bar = [number, number, number, number, number, number, number];

export class CandleSet {
  // per tf: bars in quote-native price and in USD price (same timestamps)
  usd: Record<string, Bar[]> = {};
  nat: Record<string, Bar[]> = {};
  lastUsd = 0; lastNat = 0;
  /** When true, live apply() does not evict old bars — used for on-demand full-history pools. */
  keepAll = false;

  constructor() { for (const k of Object.keys(TF)) { this.usd[k] = []; this.nat[k] = []; } }

  /** Seed the last price (e.g. from Initialize) so the first candle opens at the right level. */
  seed(pUsd: number, pNat: number) { if (!this.lastNat) { this.lastUsd = pUsd; this.lastNat = pNat; } }

  /** Apply a trade. Returns the changed bars per tf (for streaming). */
  apply(tsSec: number, pUsd: number, pNat: number, volUsd: number, volNat: number): Record<string, { usd: Bar; nat: Bar }> {
    const out: Record<string, { usd: Bar; nat: Bar }> = {};
    for (const [k, { sec, keep: k0 }] of Object.entries(TF)) {
      const t = tsSec - (tsSec % sec);
      // Full-history sets keep every 1m+ bar, but 1s/15s are bounded (24h / 7d) so a 22-day pool cannot hold
      // millions of sub-minute bars in RAM on the 512MiB box.
      const keep = this.keepAll ? (sec === 1 ? 86_400 : sec === 15 ? 40_320 : k0) : k0;
      const trim = !this.keepAll || sec <= 15;
      out[k] = {
        usd: upd(this.usd[k], t, pUsd, volUsd, volNat, this.lastUsd, keep, sec, trim),
        nat: upd(this.nat[k], t, pNat, volUsd, volNat, this.lastNat, keep, sec, trim),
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

  oldest(tf: string, unit: 'usd' | 'native' = 'usd'): number | null {
    const arr = (unit === 'usd' ? this.usd : this.nat)[tf] || [];
    return arr.length ? arr[0][0] : null;
  }
  newest(tf: string, unit: 'usd' | 'native' = 'usd'): number | null {
    const arr = (unit === 'usd' ? this.usd : this.nat)[tf] || [];
    return arr.length ? arr[arr.length - 1][0] : null;
  }

  /** Merge bars from another set (a walked time range) into this one by timestamp. Equal-time bars are combined
   *  (open from the earlier, close from the later, high/low extremes, volumes summed). Never appends out of order. */
  absorb(o: CandleSet) {
    for (const k of Object.keys(TF)) {
      for (const side of ['usd', 'nat'] as const) {
        const a = this[side][k] || (this[side][k] = []);
        const b = o[side][k] || [];
        if (!b.length) continue;
        const out: Bar[] = []; let i = 0, j = 0;
        const push = (x: Bar) => {
          const l = out[out.length - 1];
          if (l && l[0] === x[0]) {
            const e: Bar = [l[0], l[1], Math.max(l[2], x[2]), Math.min(l[3], x[3]), x[4], l[5] + x[5], l[6] + x[6]];
            out[out.length - 1] = e;
          } else out.push(x);
        };
        while (i < a.length || j < b.length) {
          if (j >= b.length || (i < a.length && a[i][0] <= b[j][0])) push(a[i++]); else push(b[j++]);
        }
        this[side][k] = out;
      }
    }
    if (!this.lastUsd && o.lastUsd) this.lastUsd = o.lastUsd;
    if (!this.lastNat && o.lastNat) this.lastNat = o.lastNat;
  }

  /** Series are continuous: a bar opens at the previous bar's close. Repair bars whose open drifted (stale lastUsd at a
   *  restart seam) by more than 25%, widening high/low to include the corrected open. Returns repaired bar count. */
  heal(): number {
    let n = 0;
    for (const k of Object.keys(TF)) {
      for (const side of ['usd', 'nat'] as const) {
        const a = this[side][k] || [];
        for (let i = 1; i < a.length; i++) {
          const pc = a[i - 1][4], b = a[i];
          if (!(pc > 0) || !(b[1] > 0)) continue;
          const r = b[1] / pc;
          if (r > 0.8 && r < 1.25) continue;
          const o = b[1];
          // The drifted open was the stale price, so it may be the bar's bogus extreme: rebuild that side from the real open/close.
          if (o === b[3]) b[3] = Math.min(pc, b[4]);
          if (o === b[2]) b[2] = Math.max(pc, b[4]);
          b[1] = pc; if (pc > b[2]) b[2] = pc; if (pc < b[3]) b[3] = pc; n++;
        }
      }
    }
    return n;
  }

  /** After a full-history rebuild, fold in any live bars newer than the hist head (same-second prefers live). */
  mergeLiveTail(live: CandleSet) {
    for (const k of Object.keys(TF)) {
      for (const side of ['usd', 'nat'] as const) {
        const h = this[side][k] || (this[side][k] = []);
        const l = live[side][k] || [];
        if (!l.length) continue;
        if (!h.length) { this[side][k] = l.slice(); continue; }
        const ht = h[h.length - 1][0];
        for (const b of l) {
          if (b[0] < ht) continue;
          if (b[0] === ht) h[h.length - 1] = b;
          else h.push(b);
        }
      }
    }
    if (live.lastUsd) this.lastUsd = live.lastUsd;
    if (live.lastNat) this.lastNat = live.lastNat;
    this.heal();
  }

  /** Continuous series: empty buckets are forward-filled with flat bars (o=h=l=c=previous close, volume 0).
   *  `end` = last bucket to emit (e.g. the current second for live 1s charts). */
  getFilled(tf: string, unit: 'usd' | 'native', limit: number, before?: number, end?: number): (Bar & { f?: 1 })[] {
    const sec = TF[tf].sec; const arr = (unit === 'usd' ? this.usd : this.nat)[tf] || [];
    let e = arr.length; if (before) { while (e > 0 && arr[e - 1][0] >= before) e--; }
    const last = before ? before - sec - ((before - sec) % sec) : (end ?? 0);
    const out: Bar[] = []; if (!e) return out;
    // walk back until we have `limit` buckets of wall time (or run out of bars)
    const lastT = Math.max(arr[e - 1][0], last - (last % sec));
    const from = lastT - (limit - 1) * sec;
    let i = e - 1; while (i > 0 && arr[i][0] > from) i--;
    let prev: Bar | null = null; let t: number;
    if (arr[i][0] < from) { prev = arr[i]; i++; t = from; } else t = arr[i][0];
    for (; t <= lastT; t += sec) {
      if (i < e && arr[i][0] === t) { prev = arr[i]; out.push(arr[i]); i++; }
      else if (prev) { const c = prev[4]; out.push([t, c, c, c, c, 0, 0]); }
      while (i < e && arr[i][0] < t + sec && arr[i][0] !== t + sec && arr[i][0] <= t) i++; // skip any misaligned
    }
    return out.slice(-limit);
  }

  toJSON() { return { u: this.usd, n: this.nat, lu: this.lastUsd, ln: this.lastNat, ka: this.keepAll ? 1 : 0 }; }
  static from(j: any): CandleSet {
    const c = new CandleSet();
    for (const k of Object.keys(TF)) { c.usd[k] = j?.u?.[k] || []; c.nat[k] = j?.n?.[k] || []; }
    c.lastUsd = j?.lu || 0; c.lastNat = j?.ln || 0; c.keepAll = !!j?.ka; return c;
  }
}

function upd(arr: Bar[], t: number, p: number, vu: number, vn: number, prev: number, keep: number, sec: number, trim = true): Bar {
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
  if (!trim) return bar;
  // retain a fixed time horizon (keep * tf seconds), not a bar count — bounds memory for sparse pools
  const horizon = t - keep * sec;
  if (arr.length > 64 && arr[0][0] < horizon) { let k = 0; while (k < arr.length && arr[k][0] < horizon) k++; arr.splice(0, k); }
  else if (arr.length > keep * 1.1) arr.splice(0, arr.length - keep);
  return bar;
}
