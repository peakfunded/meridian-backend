// Elysium (Kinetiq L2, chain id 99901) — verified on-chain 2026-11-30 via eth_getLogs.
const env = process.env;
const num = (k: string, d: number) => (env[k] !== undefined && env[k] !== '' ? Number(env[k]) : d);

export const CHAIN_ID = 99901;
// Public (unkeyed, free, 25 req/s) HTTP endpoint(s) — default lane for all HTTP calls.
export const RPC_HTTP = (env.RPC_HTTP || 'https://rpc.elysium.kinetiq.xyz').split(',').map(s => s.trim()).filter(Boolean);
// Keyed Conduit endpoints (secret; Render env vars RPC_HTTP_URL / RPC_WS_URL, sync:false). Never logged.
export const RPC_HTTP_KEYED = (env.RPC_HTTP_URL || '').trim();
export const RPC_WSS = (env.RPC_WS_URL || env.RPC_WSS || '').trim();
export const WS_SUB_HEADS = env.WS_SUB_HEADS !== '0';
export const WS_COALESCE_MS = num('WS_COALESCE_MS', 6);
export const RECON_MS = num('RECON_MS', 60_000);
export const TRANSFER_POLL_MS = num('TRANSFER_POLL_MS', 400);

// ---- secret redaction: scrub the key / keyed URLs from anything we print ----
const SECRETS = [env.CONDUIT_KEY, env.RPC_HTTP_URL, env.RPC_WS_URL].map(s => (s || '').trim()).filter(s => s.length >= 8)
  .sort((a, b) => b.length - a.length);
export function redact(s: string): string { let o = String(s); for (const k of SECRETS) o = o.split(k).join('<redacted>'); return o; }
for (const m of ['log', 'error', 'warn', 'info'] as const) {
  const orig = console[m].bind(console);
  (console as any)[m] = (...a: any[]) => orig(...a.map(x => typeof x === 'string' ? redact(x) : x instanceof Error ? redact(x.stack || x.message) : (x && typeof x === 'object' ? (() => { try { return JSON.parse(redact(JSON.stringify(x))); } catch { return x; } })() : x)));
}
export const EXPLORER = 'https://elysium.kinetiq.xyz/explorer';
export const PORT = num('PORT', 8080);
export const POLL_MS = num('POLL_MS', 120); // chain blocks are ~100ms
export const BACKFILL_BLOCKS = num('BACKFILL_BLOCKS', 108_000); // ~3h of 100ms blocks
export const REDIS_URL = env.REDIS_URL || '';

export const NATIVE = '0x0000000000000000000000000000000000000000';
export const WHYPE = '0xba876237b0f021a6c6d852d6c26e107997cc5e81';
export const USDC = '0xb47c4c8f73f009cc0c0d3f92b388d13e293f0b65';
export const USDT = '0x0551a77b021f315ab3556b4f32dccaf0c69de6c5';
export const KNTQ = '0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0';
export const MONTRA = '0x063f7cc5339f92a5fd7baf3d22233044fda1f327';

// Quote assets, priority order (lower index = more "quote-like").
export const QUOTES = [NATIVE, WHYPE, USDC, USDT, KNTQ, MONTRA];
export const STABLES = new Set([USDC, USDT]);
export const HYPE_LIKE = new Set([NATIVE, WHYPE]);

export const T = {
  // Uniswap v4 PoolManager
  V4_INIT: '0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438',
  V4_SWAP: '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f',
  V4_MODLIQ: '0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec',
  // Uniswap v3 style (Uniswap V3, Ramses V3, Aero Slipstream share the Swap topic)
  V3_POOL: '0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118',
  AERO_CL_POOL: '0xab0d57f0df537bb25e80245ef7748fa62353808c54d6e528a9dd20887aed9ac2',
  V3_SWAP: '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67',
  // Uniswap v2 style (Uniswap V2, Ramses Legacy, forks)
  V2_PAIR: '0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9',
  SOLIDLY_PAIR: '0xc4805696c66d7cf352fc1d6bb633ad5ee82f6cb577c453024b6e0eb8306c6fc9',
  VELO_POOL: '0x2128d88d14c80cb081c1252a5acff7a264671bf199ce226b53788fb26065005e',
  V2_SWAP: '0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822',
  VELO_SWAP: '0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b',
  SYNC: '0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1', // Sync(uint112,uint112)
  SYNC_SOLIDLY: '0xcf2aa50876cdfbb541206f89af0ee78d44a2abf8d328e37fa4917f982149848a', // Sync(uint256,uint256)
  // ERC-20
  TRANSFER: '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef',
  // Montra launchpad: Launch(token indexed, creator indexed, poolId indexed, ...)
  MONTRA_LAUNCH: '0x4961817ce3ab7655aeb0a1693c07f08a5b793c56901461b33bb3753758244c6f',
  ELEOS_LAUNCH: '0x225333abc1c897dfc3f94fd8f9d89f1f9b5a3674582e226bfaa2e07947dbfa96',
  // Montra LaunchHook: Graduated(poolId indexed) — emitted once when the pool's price crosses its graduation line
  MONTRA_GRAD: '0x705489f12470cd2197ab9b570174f034c5c1b2c938d12d63d43d767909fd162c',
};

// v4 PoolManagers (identical bytecode) — address -> label
export const V4_MANAGERS: Record<string, string> = {
  '0xe2e105d3f7209a9da11f83ccf3e7398a753823f1': 'Uniswap V4',
  '0x5c54a7293d96b11a29a0256ee8dfdbc3059637da': 'Eleos V4',
  '0x9fc48776883a89b9611979069ce25be1e82a536d': 'V4 (PM 0x9fc4)',
  '0x06c63714fbf1f5753017123e2fcfdede4540b2c4': 'V4 (PM 0x06c6)',
  '0x5fb015a49f5b35073f9ce01c2adb287a75f89600': 'V4 (PM 0x5fb0)',
};
// v4 hook -> launchpad label
export const V4_HOOKS: Record<string, string> = {
  '0x6b1216a40b65c83e9c9e18a562c446697b8cf8ec': 'Montra',
  '0x8680965555dcea2a4c0ed3a29e59a8aa424e6acc': 'Eleos',
  '0xe0def4221b9840a610d4e7d55812a79a6431a8ec': 'Ascend',
};
export const MONTRA_LAUNCHER = '0x38d3ef3a06d18fa3286fb5deafe611be725fcd15';
export const MONTRA_HOOK = '0x6b1216a40b65c83e9c9e18a562c446697b8cf8ec';
// Montra graduation line: 28,200 ticks above the opening price (≈16.8×), per montraxyz.com/docs/trading and pool.graduationTicks
export const MONTRA_GRAD_TICKS = 28200;
export const MONTRA_API = (env.MONTRA_API || 'https://api.montramarkets.xyz').replace(/\/$/, '');
// Eleos launcher: Launch(token indexed, creator indexed, poolId indexed, ..., name, symbol, metadataJSON)
export const ELEOS_LAUNCHER = '0x9c73d179b2911e89a4edc47cfd78765990bc6761';

// Factories — address -> [dex label, kind]
export type Kind = 'v2' | 'solidly' | 'v3' | 'v4';
export const FACTORIES: Record<string, [string, Kind]> = {
  '0xbbbcc62853a5fa27b93d6bab3e6f7ce841e25df2': ['Uniswap V2', 'v2'],
  '0x088703700f4fa35bf9eabc8cdbcead3678432779': ['Ramses Legacy', 'v2'],
  '0x7272d37e203f29a55580e9838863c9b5fd2e1422': ['V2 (0x7272)', 'v2'],
  '0x6ddd9ea8d31015f79eac2a1a50dbac648b8c707a': ['V2 (0x6ddd)', 'v2'],
  '0x8b3f6eb2c9bfbee74cfc5372eb88a6353ea0a887': ['Solidly (0x8b3f)', 'solidly'],
  '0x1707327f626496a7b5b3872e7e4d2879df7d7a9f': ['Uniswap V3', 'v3'],
  '0x29cd8852ff040cfe74fb20277a121ed1293afb41': ['Ramses V3', 'v3'],
  '0xefd7a089d3057f05189b05f74ffcf30610c42891': ['Aero Slipstream', 'v3'],
  '0x8c60243181370bda9a7d1a45b1249a8263da0158': ['V3 (0x8c60)', 'v3'],
  '0x367f85886af509e364c8190862bc714555fefc3e': ['V3 (0x367f)', 'v3'],
};

// Live-stream topics (one eth_getLogs per poll, no address filter; filtered in memory)
export const LIVE_TOPICS = [
  T.V4_INIT, T.V4_SWAP, T.V4_MODLIQ, T.V3_POOL, T.AERO_CL_POOL, T.V3_SWAP,
  T.V2_PAIR, T.SOLIDLY_PAIR, T.VELO_POOL, T.V2_SWAP, T.VELO_SWAP, T.SYNC, T.SYNC_SOLIDLY, T.TRANSFER, T.MONTRA_LAUNCH, T.ELEOS_LAUNCH, T.MONTRA_GRAD,
];

// Pulse column rules (Elysium launchpads have no bonding curve — documented in README)
export const PULSE = {
  NEW_MAX_AGE_S: num('PULSE_NEW_MAX_AGE_S', 3600),
  STRETCH_MAX_AGE_S: num('PULSE_STRETCH_MAX_AGE_S', 86400),
  STRETCH_MIN_MC: num('PULSE_STRETCH_MIN_MC', 15000),
  STRETCH_MIN_VOL5M: num('PULSE_STRETCH_MIN_VOL5M', 1000),
  MIGRATE_MC: num('PULSE_MIGRATE_MC', 69000),
  MIGRATE_LIQ: num('PULSE_MIGRATE_LIQ', 10000),
  MIGRATE_MIN_LIQ: num('PULSE_MIGRATE_MIN_LIQ', 5000),
  STRETCH_MAX_IDLE_S: num('PULSE_STRETCH_MAX_IDLE_S', 1800),
  STRETCH_MIN_LIQ: num('PULSE_STRETCH_MIN_LIQ', 1000),
  MAX_MC_LIQ: num('PULSE_MAX_MC_LIQ', 100), // MC above 100x liquidity is a thin/range-edge print: excluded from Stretch/Migrated
  MIGRATED_MAX_AGE_S: num('PULSE_MIGRATED_MAX_AGE_S', 7 * 86400),
  COLUMN_SIZE: num('PULSE_COLUMN_SIZE', 60),
};

export const TF: Record<string, { sec: number; keep: number }> = {
  '1s': { sec: 1, keep: num('CANDLE_1S_KEEP_S', 5400) }, // 90m of sparse 1s bars on live-only pools (override with CANDLE_1S_KEEP_S); bounds RSS on 512MiB
  '15s': { sec: 15, keep: 1440 },
  '1m': { sec: 60, keep: 1440 },
  '5m': { sec: 300, keep: 2016 },
  '15m': { sec: 900, keep: 1344 },
  '1h': { sec: 3600, keep: 720 },
  '4h': { sec: 14400, keep: 2000 },
  '1d': { sec: 86400, keep: 2000 },
};

/** Funded board pools: always precompute and pin trader + candle history (survives Pulse age evictions). */
export const BOARD_POOLS = new Set([
  '0x3e373dfe40db272433dca58527abac38dbd7acb0b6c92090c202a1eac7272a1d', // MONTRA
  '0xf8fd4b7062bba1c01d8d981e982cc80a8598a787280ce0c4ef08fee659a5217a', // LiquidV
  '0xc405f5a1878e005804ee20b3b0007860aefb552f58cb54b056ecbb8c39ca6d89', // UNSEEN
  '0xc638eead649de5e701e1534549206483207aac6fc849e8c2203122ee349070de', // BLOB
  '0xea5ce625c5dc4d657755d526ca8ef16936ca1ba13d60cfe653c38048631f35f7', // LONGCAT
  '0xee608adaff92fff7334dcdabbcfbd0218f617b6a84046f7f48ca6ce2fce385d5', // YTR
  '0x35bd0e6a8b82e0e18b0381757d97ba01cde11a02740f006132dd40395ffc8ce2', // EACCAT
  '0x4937bb23c0503b32cf26d119cdfa5772d40a3900f5a1783437546e2e52025764', // NUM
  '0x61a799e016a5433af3e67cee4ca32dae81338c1ae7287192dc9d69b83b282aac', // CHAMELEON
  '0xdfe53a16858e37e5b202a173e45874326f6d097518eb9122d13e66177f9b9108', // PORTED
  '0x15c3f0d94c662f2776e6cbea0a51b711d0b02b303ce6d86a23095a1a4ded4777', // IMG
  '0xc0f1360ab8a3f8067704f6cecd24c73071353cd4eea6a2b1085f8260c553c9e6', // CORPUS
  '0x9b7147f967376a9a09edb289d2c4a85d841515761e54ff8a5501135088bde612', // HYDE
  '0x24063109d94aeb152bf89c14a6f5a2e98a4a8b7e3270f6fc012692f77065169f', // Troy
  '0x454ced2b97c1c0024b555eb061f478f8a538393cddc2c7989b2b201f4657e25d', // PANTHEON
  '0xaf3de72410e2851b7368c0529ef8b92c501f5ff47afce53d6bd879d5a5f532d7', // TOKOS
  '0xe64d116dc41cb07b7865828c629d0c02d3dde7833f06213badd381c07bf91be2', // TANGENT
  '0x9efec8121638cf38c195ae18854d50893bdfc86d27d991756b0776ea769bc6e1', // LEASH
  '0xc14ad6da01e39123631472a905943cadc2783afda6915724a543706c79d3212d', // M10
  '0x99fa00161622c5005522c7cc94546b3a482b3e20f3098f5bab0eaa05ee5943ad', // TESTICLES
  '0x794aa62a8dc864d6f81e5ee1f100ed6ed7ba53594de3fc2e38b30c1988933be8', // JELLY
  '0x4226074a01c6b6259bebd14bc84beb40a9ebeeee44ab8997dc893e51ac98fc3d', // AGI
  '0xffba2dc0ba86193769282c2314e4e199288664db67e698fe09032406d28b918b', // HYPEPE
]);
