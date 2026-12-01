# Meridian indexer — Render deploy progress (times America/New_York)

## State (11:39 ET Dec 1)
- Service EXISTS: meridian-indexer `srv-dc7e1mk9v7es73b7cru0`, Starter, Virginia, repo peakfunded/meridian-backend@main (auto-deploy). DO NOT create another.
- URL: https://meridian-indexer.onrender.com  (WS: wss://meridian-indexer.onrender.com/ws)
- Key Value: existing free `meridian-cache` red-dc74glkipgvc73f9t2og, REDIS_URL=redis://red-dc74glkipgvc73f9t2og:6379 (internal)
- Env set: NODE_VERSION=22 POLL_MS=100 KEYED_CU_PER_S=25 STARTUP_KEYED_CU=3500000 CANDLE_1S_KEEP_S=5400 REDIS_URL RPC_HTTP_URL RPC_WS_URL (secret, from files) PUBLIC_URL
  memory tuning: HEAP_MB=320 MALLOC_ARENA_MAX=2 RANGE_STEP=1500 RANGE_AHEAD=3 BACKFILL_BLOCKS=36000 (lowered from 54000 after two OOMs at 512MB)
- Ready since 11:30:56 ET, mode=wss, snapshots (v2 chunked) saving to Redis ~9.8MB.
- Local box indexer (localhost:8090) STOPPED 11:31 ET to avoid double CU burn (restart: nohup setsid /workspace/meridian-backend-run/run2.sh &).

## History
- 10:00 created service; 10:15 OOM (512Mi) after 14-min cold backfill + live gap fill; 10:19 crash on keyed 429.
- Fixes pushed: 7fd0ea3 (bounded catch-up, early snapshot, shared startup CU), fcbab1e (keyed rate bucket, retry ranges), 64f75cf (chunked v2 snapshots, mid-backfill checkpoints, HEAP_MB).
- 11:10 OOM again (old code path); after 64f75cf + env tuning RSS ~200-420MB.

## Live numbers (11:36 ET)
- swaps chain->client p50 15ms p90 24ms; new pools p50 ~2.1s (public RPC lane 429s on Render shared IP)
- RSS 412MB / heap 184MB; ws drops 0; reconMissed 0
- 1s candles REST continuous+forward-filled OK; WS candles:<id>:1s:usd snapshot + per-second filled bars OK

## Next
- set PUBLIC_RPS lower (Render egress IP shares Conduit public limit) and re-measure new-pool latency, CU, memory.
- 11:41 ET set PUBLIC_RPS=15 (redeploy, warm restore expected)
- 11:47 ET crash loop on restore ('supply' undefined: chunked snapshot raced token/pool parts). Fix pushed (tokens saved after pools, un-ready inconsistent pools, guard mark).
- 11:44 ET live again after warm restore (ready in ~90s), mode wss
- 11:52 ET heap OOM (exit 134) from holder backfill buffering up to 400k Transfer logs x3 workers. Fixed (streamed ranges, HOLDER_MAX_LOGS=80000, HOLDER_WORKERS=2, HEAP_MB=380), pushed + env set.
