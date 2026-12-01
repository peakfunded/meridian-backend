// End-to-end latency probe: compares (a) an independent tight RPC poller seeing Initialize/Swap logs
// with (b) the backend WebSocket delivering pulse:add / tick for the same pool.
// usage: node tools/latency.js <ws-url> [seconds]
const WebSocket = require('ws');
const WS = process.argv[2] || 'ws://localhost:8090/ws'; const DUR = Number(process.argv[3] || 120) * 1000;
const R = 'https://rpc.elysium.kinetiq.xyz';
const INIT = '0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438';
const rpcSeen = new Map(), wsSeen = new Map(), blockTs = new Map(); const ticks = [];
let offset = 0;
const ws = new WebSocket(WS);
ws.on('open', () => { ws.send(JSON.stringify({ op: 'sub', ch: ['pulse', 'blocks'] })); ws.send(JSON.stringify({ op: 'ping', id: Date.now() })); });
ws.on('message', m => {
  const now = Date.now(); const j = JSON.parse(m);
  if (j.t === 'pong') offset = j.now - (j.id + now) / 2; // server clock - local clock
  if (j.t === 'pulse:add' && j.col === 'new' && !wsSeen.has(j.row.id)) { wsSeen.set(j.row.id, { now, seen: j.seen, st: j.st, sym: j.row.sym, img: !!j.row.imageUrl, block: j.row.createdBlock, cT: j.row.createdAt }); }
});
let last = 0;
(async () => {
  last = parseInt((await (await fetch(R, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_blockNumber' }) })).json()).result, 16);
  const end = Date.now() + DUR;
  while (Date.now() < end) {
    try {
      const j = await (await fetch(R, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_getLogs', params: [{ fromBlock: '0x' + (last + 1).toString(16), toBlock: 'latest', topics: [INIT] }] }) })).json();
      const now = Date.now();
      for (const l of j.result || []) { const id = l.topics[1]; if (!rpcSeen.has(id)) { rpcSeen.set(id, now); blockTs.set(id, parseInt(l.blockTimestamp, 16) * 1000); } last = Math.max(last, parseInt(l.blockNumber, 16)); }
    } catch {}
    await new Promise(r => setTimeout(r, 250));
  }
  await new Promise(r => setTimeout(r, 3000));
  const rows = [];
  for (const [id, w] of wsSeen) {
    const r = rpcSeen.get(id); const bt = blockTs.get(id) ?? (w.cT * 1000);
    rows.push({ id: id.slice(0, 10), sym: w.sym, img: w.img, wsMinusRpcPoller: r ? w.now - r : null, blockTsToBrowser: w.now + offset - bt, serverSeenToBrowser: w.seen ? w.now + offset - w.seen : null, blockTsToServerSeen: w.seen ? w.seen - bt : null });
  }
  console.table(rows);
  const med = a => { a = a.filter(x => x !== null).sort((x, y) => x - y); return a.length ? a[Math.floor(a.length / 2)] : null; };
  console.log(JSON.stringify({ newPools: rows.length, rpcPollerSaw: rpcSeen.size, missedByWs: [...rpcSeen.keys()].filter(k => !wsSeen.has(k)).length,
    median_wsMinusIndependentPoller_ms: med(rows.map(r => r.wsMinusRpcPoller)), median_serverSeenToBrowser_ms: med(rows.map(r => r.serverSeenToBrowser)),
    median_blockTimestampToBrowser_ms: med(rows.map(r => r.blockTsToBrowser)), note: 'block timestamps have 1s resolution, so blockTs->X has +0..1000ms quantization', withImage: rows.filter(r => r.img).length }));
  process.exit(0);
})();
