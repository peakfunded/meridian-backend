const WebSocket = require('ws');
const base = process.argv[2] || 'http://localhost:8090';
(async () => {
  const pulse = await (await fetch(base + '/pulse')).json();
  const row = [...pulse.stretch, ...pulse.migrated, ...pulse.new].sort((a, b) => b.v5m - a.v5m)[0];
  console.log('watching', row.sym, row.id, 'v5m', row.v5m);
  const ws = new WebSocket(base.replace(/^http/, 'ws') + '/ws'); let off = 0; const c = { tick: 0, trade: 0, candle: 0, makers: 0, lat: [] };
  ws.on('open', () => { ws.send(JSON.stringify({ op: 'ping', id: Date.now() })); ws.send(JSON.stringify({ op: 'sub', ch: ['token:' + row.id, 'candles:' + row.id + ':1s:usd', 'traders:' + row.id] })); });
  ws.on('message', m => { const j = JSON.parse(m); const now = Date.now();
    if (j.t === 'pong') off = j.now - (j.id + now) / 2;
    if (j.t === 'candles:snap') console.log('candles:snap', j.candles.length, 'bars');
    if (j.t === 'traders:snap') console.log('traders:snap', j.traders.length);
    if (j.t === 'tick') { c.tick++; c.lat.push(now + off - j.seen); }
    if (j.t === 'trade') { c.trade++; if (j.trade.maker) c.makers++; }
    if (j.t === 'candle') c.candle++; });
  setTimeout(() => { c.lat.sort((a, b) => a - b); console.log(JSON.stringify({ ticks: c.tick, trades: c.trade, tradesWithMaker: c.makers, candleUpdates: c.candle, medianServerSeenToClientMs: c.lat[c.lat.length >> 1] })); process.exit(0); }, 45000);
})();
