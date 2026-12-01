// Latency probe v2: reference = an independent Conduit WSS subscription (newHeads + Initialize/Swap logs),
// i.e. the earliest moment the chain log is observable anywhere. Measures, per event, the delay until the
// same event arrives on the backend websocket (pulse:add for new pools, tick for swaps).
// usage: node tools/latency2.js <backend-ws-url> [seconds]   (loads RPC_WS_URL from secrets/conduit.env; never printed)
const fs = require('fs'); const path = require('path'); const WebSocket = require('ws');
const envf = path.join(__dirname, '..', 'secrets', 'conduit.env');
const env = Object.fromEntries(fs.readFileSync(envf, 'utf8').split('\n').filter(l => /^\w+=/.test(l)).map(l => { const i = l.indexOf('='); return [l.slice(0, i), l.slice(i + 1).trim().replace(/^["']|["']$/g, '')]; }));
const BWS = process.argv[2] || 'ws://localhost:8090/ws'; const DUR = Number(process.argv[3] || 120) * 1000;
const HTTP = BWS.replace(/^ws/, 'http').replace(/\/ws$/, '');
const INIT = '0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438', SWAP = '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f';
const refLog = new Map(), refHead = new Map(); const newRows = [], tickRows = [];
const ref = new WebSocket(env.RPC_WS_URL); const subs = {};
ref.on('open', () => { ref.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_subscribe', params: ['newHeads'] })); ref.send(JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'eth_subscribe', params: ['logs', { topics: [[INIT, SWAP]] }] })); });
ref.on('message', m => { const now = Date.now(); const j = JSON.parse(m); if (j.id) { subs[j.result] = j.id; return; }
  const r = j.params && j.params.result; if (!r) return;
  if (subs[j.params.subscription] === 1) refHead.set(parseInt(r.number, 16), now);
  else { const k = (r.topics[0] === INIT ? 'i:' : 's:') + r.topics[1].toLowerCase() + ':' + parseInt(r.blockNumber, 16); if (!refLog.has(k)) refLog.set(k, now); if (r.topics[0] === INIT) refLog.set('i:' + r.topics[1].toLowerCase(), { now, b: parseInt(r.blockNumber, 16) }); } });
ref.on('error', e => console.log('ref ws error', String(e.code || 'err')));
const b = new WebSocket(BWS); let offset = 0;
b.on('open', async () => {
  b.send(JSON.stringify({ op: 'sub', ch: ['pulse'] })); b.send(JSON.stringify({ op: 'ping', id: Date.now() }));
  const p = await (await fetch(HTTP + '/pulse')).json(); const ids = [...p.new, ...p.stretch, ...p.migrated].map(r => r.id);
  b.send(JSON.stringify({ op: 'sub', ch: ids.map(i => 'token:' + i) })); console.log('subscribed to', ids.length, 'token channels + pulse');
});
b.on('message', m => { const now = Date.now(); const j = JSON.parse(m);
  if (j.t === 'pong') offset = j.now - (j.id + now) / 2;
  if (j.t === 'pulse:add' && j.col === 'new') { const r = refLog.get('i:' + j.row.id); newRows.push({ id: j.row.id, sym: j.row.sym, img: !!j.row.imageUrl, now, ref: r ? r.now : null, head: r ? refHead.get(r.b) : null, seen: j.seen }); }
  if (j.t === 'tick') { const k = 's:' + j.id + ':' + j.block; const r = refLog.get(k); if (r && !tickRows.find(x => x.k === k)) tickRows.push({ k, now, ref: r, head: refHead.get(j.block), seen: j.seen, st: j.st }); }
});
setTimeout(() => {
  const med = a => { a = a.filter(x => x != null && isFinite(x)).sort((x, y) => x - y); return a.length ? { n: a.length, p50: a[Math.floor(a.length / 2)], p90: a[Math.floor(a.length * 0.9)], min: a[0] } : null; };
  const nr = newRows.filter(r => r.ref);
  console.log(JSON.stringify({
    seconds: DUR / 1000,
    newPools: { seen: newRows.length, matched: nr.length, withImage: newRows.filter(r => r.img).length,
      refLogToBrowser_ms: med(nr.map(r => r.now - r.ref)), refHeadToBrowser_ms: med(nr.map(r => r.head ? r.now - r.head : null)), serverSeenToBrowser_ms: med(newRows.map(r => r.seen ? r.now + offset - r.seen : null)) },
    swaps: { matched: tickRows.length, refLogToBrowser_ms: med(tickRows.map(r => r.now - r.ref)), refHeadToBrowser_ms: med(tickRows.map(r => r.head ? r.now - r.head : null)), serverSeenToBrowser_ms: med(tickRows.map(r => r.seen ? r.now + offset - r.seen : null)) },
  }, null, 1));
  process.exit(0);
}, DUR);
