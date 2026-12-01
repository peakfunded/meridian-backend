# Meridian backend — realtime Elysium indexer + market data server

Axiom/GMGN-style data plane for Meridian. One Node/TypeScript process reads Elysium (Kinetiq L2, chain id 99901)
directly from the chain, builds market state in memory and streams diffs to browsers over WebSocket.

## Chain facts (verified with eth_getLogs, 2026-11-30)
- RPC (HTTP): `https://rpc.elysium.kinetiq.xyz` (Conduit). No key, CORS open. **WSS returns 401 without a Conduit key**, so
  ingest is HTTP polling: one JSON-RPC batch per ~120ms = `[eth_blockNumber, eth_getLogs(from=last+1,to=latest, topics=[…])]`.
  Batches are rate-limited per item (~7 items), so batches are kept small and rate-limited items retried.
  Set `RPC_HTTP` (comma list) to add a keyed endpoint.
- Block time ≈ 100ms (6,000 blocks ≈ 597s). Logs carry `blockTimestamp` (1s resolution).
- Explorer: https://elysium.kinetiq.xyz/explorer

## Venues covered
| Venue | Contract | Creation event | Swap event |
|---|---|---|---|
| Uniswap v4 PoolManager (Montra, Ascend, plain v4) | `0xe2e105d3f7209a9da11f83ccf3e7398a753823f1` | `Initialize` `0xdd466e67…` | v4 `Swap` `0x40e9cecb…` |
| Eleos PoolManager | `0x5c54a7293d96b11a29a0256ee8dfdbc3059637da` | same | same |
| other v4 PMs | `0x9fc48776…`, `0x06c63714…`, `0x5fb015a4…` | same | same |
| Uniswap V3 factory | `0x1707327f626496a7b5b3872e7e4d2879df7d7a9f` | `PoolCreated` `0x783cca1c…` | v3 `Swap` `0xc42079f9…` |
| Ramses V3 factory | `0x29cd8852ff040cfe74fb20277a121ed1293afb41` | `PoolCreated` `0x783cca1c…` | v3 `Swap` |
| Aero Slipstream factory | `0xefd7a089d3057f05189b05f74ffcf30610c42891` | `PoolCreated(t0,t1,int24,pool)` `0xab0d57f0…` | v3 `Swap` |
| v3 forks | `0x8c602431…`, `0x367f8588…` | `0x783cca1c…` | v3 `Swap` |
| Uniswap V2 factory | `0xbbbcc62853a5fa27b93d6bab3e6f7ce841e25df2` | `PairCreated` `0x0d3648bd…` | v2 `Swap` `0xd78ad95f…` + `Sync` |
| Ramses Legacy factory | `0x088703700f4fa35bf9eabc8cdbcead3678432779` | `PairCreated` | v2 `Swap` + `Sync` |
| v2 forks | `0x7272d37e…`, `0x6ddd9ea8…` | `PairCreated` | v2 `Swap` |
| Solidly-style | `0x8b3f6eb2…` | `PairCreated(…,bool,…)` `0xc4805696…` | `Swap` / `0xb3e27736…` + `Sync(uint256,uint256)` |

Launchpad labels come from the v4 hook: Montra `0x6b1216a4…`, Eleos `0x86809655…`, Ascend `0xe0def422…`.
Montra launcher `0x38d3ef3a…` emits `Launch(token, creator, poolId)`; Montra tokens expose `creator()`, `logo()` (ipfs image) and `tokenURI()`.
Not covered: Ramses DLMM (Liquidity-Book style bins; separate event set).

## Math
- v4: `BalanceDelta` in `Swap` is from the swapper's view (negative = user paid). Verified: amount0<0 ⇔ price down in 3,288/3,288 swaps.
  v3 amounts are pool-perspective and are flipped. Buy = user paid the quote asset.
- Price = post-swap marginal price from `sqrtPriceX96` (`(sqrtP/2^96)^2 · 10^(dec0−dec1)`), guarded against range-edge prints
  (zero-amount / zero-liquidity swaps are ignored; >50× away from execution price falls back to execution price). v2: from `Sync` reserves.
- Quote assets: HYPE (native), WHYPE, USDC, USDT, KNTQ, MONTRA. HYPE/USD = liquidity-weighted median of fresh HYPE/stable pools;
  KNTQ/MONTRA USD via their deepest HYPE/stable pools.
- MC = USD price × totalSupply (refreshed every 5 min). Liquidity = 2 × quote-side reserve (v2) or active virtual reserve from `L` (v3/v4).
- Holders: Transfer-log replay per token (backfilled from before pool creation, then live). Top10 % excludes pools/PoolManagers/hooks/burn.
  Dev % = creator balance / supply (creator from `creator()` or the pool-creation tx sender).
- Traders: unique `tx.from` of swaps (router-agnostic).
- Candles: 1s/15s/1m/5m/15m/1h in USD and in quote units; open = previous close. Horizons: 1s 15min, 15s 6h, 1m 24h, 5m 7d, 15m 14d, 1h 30d.

## Pulse columns (Elysium has no bonding curves; launchpads list straight into v4 pools)
- **New Pairs**: pools created in the last hour, newest block first (pushed the moment `Initialize` is seen).
- **Final Stretch**: < 24h old, traded in last 30 min, liquidity ≥ $1k, and MC ≥ $15k or 5m volume ≥ $1k; MC desc. `progress` = MC / $69k.
- **Migrated**: liquidity ≥ $10k, or MC ≥ $69k with liquidity ≥ $5k; newest crossing first, kept 7 days.
A pool lives in exactly one column. All thresholds are env vars (`PULSE_*`).

## Chain feed (Conduit)

- **Primary: WSS push.** `RPC_WS_URL` (Conduit keyed) → `eth_subscribe logs` (pool creation, launches, swaps, Sync, ModifyLiquidity; one OR-topic filter) + `eth_subscribe newHeads` (head/lag, liveness). Logs are coalesced per block (≤6 ms) and ingested through one ordered queue, de-duplicated by (block, logIndex).
- **Gap safety.** On every (re)subscribe the gap `processed+1 … head` is re-read over HTTP while new socket logs are held, so order is preserved. Every 60 s the last ~600 blocks are reconciled over HTTP (`feed.reconMissed` in `/health` counts anything the socket dropped).
- **Fallback.** If the socket is silent for 3 s (event-loop stalls excluded) or closes, it is reconnected with backoff 250 ms → 15 s and the indexer switches to `eth_getLogs` polling (`POLL_MS`) until the socket is back.
- **Holder Transfers + makers.** ERC-20 Transfers are not on the socket (they're ~60% of chain log volume); they are polled every 400 ms on the free public lane and also used to derive each trade's maker wallet (follow the base-token hops out of / into the pool) — ~96% of makers resolve without a per-trade RPC call; the rest fall back to `eth_getTransactionByHash`.
- **HTTP lanes.** All HTTP goes to the free public endpoint first (token bucket `PUBLIC_RPS`=23, with priorities: live ingest > makers > background, background can't starve the live path). The keyed `RPC_HTTP_URL` is overflow only, capped by `KEYED_CU_PER_S` (default 25 CU/s ≈ 65M CU/30 d) plus a one-off `STARTUP_KEYED_CU` (3M) for a cold backfill. `/usage` reports metered CU and the monthly projection.
- **Secrets.** `RPC_HTTP_URL` / `RPC_WS_URL` / `CONDUIT_KEY` come from env only (Render: `sync: false`; locally `secrets/conduit.env`, gitignored). They are never logged — console output is scrubbed of them.

## API
REST (CORS `*`, gzip): `/health`, `/pulse`, `/token/:poolOrToken`, `/candles/:id?tf=1s|15s|1m|5m|15m|1h&unit=usd|native&mc=1&limit=&before=`,
`/trades/:id?limit=`, `/holders/:id`, `/search?q=`, `/latency`, `/img/:token` (cached image proxy).

WebSocket `/ws` — send `{"op":"sub","ch":[...]}` / `{"op":"unsub",...}` / `{"op":"ping"}`. Channels:
- `pulse` → `pulse:snap` then `pulse:add {col, idx, row}`, `pulse:rm {col,id}`, `pulse:upd {rows:[{id, ...changed fields}]}` (200ms diffs; new pairs pushed instantly with `imageUrl`)
- `blocks` → `block {block, head, hype}`
- `token:<pool|token>` → `token:snap`, `tick {price, mc, liq, ...}`, `trade {trade}`
- `candles:<pool|token>:<tf>:<usd|native>` → `candles:snap`, `candle {bar:{time,open,high,low,close,volume}}` (Lightweight Charts format)
Every message carries `st` (server send ms) and, for chain events, `seen` (ms the server first saw the log) for latency measurement.

## Run
`npm ci && npm run build && npm start`. Env: `PORT`, `RPC_HTTP`, `RPC_WSS`, `REDIS_URL` (snapshot persistence), `PUBLIC_URL`, `BACKFILL_BLOCKS`, `POLL_MS`, `PULSE_*`.
