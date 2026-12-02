/** Remaining / hold-state helpers. Remaining is always a real balanceOf (or holders scan), never bought-sold. */

export type HoldState = 'sold_all' | 'holding' | 'partial';

/** Classify a wallet's remaining position from a real on-chain balance and total tokens bought. */
export function holdState(remaining: number | null | undefined, bought: number): HoldState | null {
  if (remaining == null || !Number.isFinite(remaining) || remaining < 0) return null;
  if (remaining <= 0) return 'sold_all';
  if (!(bought > 0)) return 'holding';
  if (remaining / bought < 0.001) return 'sold_all';
  if (remaining >= bought * 0.99) return 'holding';
  return 'partial';
}

/** PnL % vs USD bought; null when the cost basis is unknown. */
export function pnlPct(pnl: number | null, buyUsd: number): number | null {
  if (pnl == null || !Number.isFinite(pnl) || !(buyUsd > 0)) return null;
  return (pnl / buyUsd) * 100;
}

if (require.main === module) {
  const eq = (a: unknown, b: unknown, msg: string) => { if (a !== b) { console.error('FAIL', msg, a, b); process.exitCode = 1; } };
  eq(holdState(null, 100), null, 'no invented remaining');
  eq(holdState(0, 100), 'sold_all', 'zero balance is sold all');
  eq(holdState(100, 100), 'holding', 'still holds a full buy');
  eq(holdState(99.5, 100), 'holding', 'dust sold still holding');
  eq(holdState(50, 100), 'partial', 'partially sold');
  eq(holdState(0.05, 100), 'sold_all', 'dust remainder is sold all');
  eq(pnlPct(50, 100), 50, 'pnl pct');
  eq(pnlPct(null, 100), null, 'no invented pnl pct');
  if (!process.exitCode) console.log('holdstate ok');
}
