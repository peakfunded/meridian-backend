// Conduit WSS: eth_subscribe newHeads + logs, with watchdog + exponential-backoff reconnect.
// The URL carries the API key: it is never logged (config.redact scrubs console output too).
import { EventEmitter } from 'events';
import WebSocket from 'ws';
import { Log, addWsCu } from './rpc';

export class ChainWS extends EventEmitter {
  ws: WebSocket | null = null; up = false; lastMsg = 0; lastHead = 0; reconnects = 0; private backoff = 250;
  stats = { heads: 0, logs: 0, connects: 0, drops: 0, lastUpAt: 0, lastDownAt: 0, lastDownReason: '' };
  private subKind = new Map<string, 'heads' | 'logs'>(); private pendingIds = new Map<number, 'heads' | 'logs'>();
  constructor(private url: string, private topics: string[], private heads = true, private staleMs = 3000) { super(); }

  start() {
    this.connect();
    let tick = Date.now();
    setInterval(() => { // watchdog: chain makes ~10 blocks/s; silence means a dead socket
      const now = Date.now(), loopLag = now - tick - 1000; tick = now;
      if (loopLag > 500) { this.lastMsg = Math.max(this.lastMsg, now - 1000); return; } // our event loop stalled, not the socket
      if (this.ws && this.ws.readyState === WebSocket.OPEN && this.lastMsg && Date.now() - this.lastMsg > this.staleMs) this.drop('stale ' + (Date.now() - this.lastMsg) + 'ms');
      if (this.ws && this.ws.readyState === WebSocket.OPEN) try { this.ws.ping(); } catch {}
    }, 1000).unref();
  }

  private connect() {
    const ws = new WebSocket(this.url, { perMessageDeflate: false, handshakeTimeout: 8000 }); this.ws = ws;
    this.subKind.clear(); this.pendingIds.clear();
    ws.on('open', () => {
      this.stats.connects++; this.lastMsg = Date.now();
      const send = (id: number, kind: 'heads' | 'logs', params: unknown[]) => { this.pendingIds.set(id, kind); ws.send(JSON.stringify({ jsonrpc: '2.0', id, method: 'eth_subscribe', params })); addWsCu(10); };
      send(2, 'logs', ['logs', { topics: [this.topics] }]);
      if (this.heads) send(1, 'heads', ['newHeads']);
    });
    ws.on('message', (raw: WebSocket.RawData) => {
      this.lastMsg = Date.now();
      let j: any; try { j = JSON.parse(raw.toString()); } catch { return; }
      if (j.id !== undefined && this.pendingIds.has(j.id)) {
        const kind = this.pendingIds.get(j.id)!; this.pendingIds.delete(j.id);
        if (j.error) { this.drop('subscribe ' + kind + ' failed: ' + (j.error.message || j.error.code)); return; }
        this.subKind.set(j.result, kind);
        if (kind === 'logs' && !this.up) { this.up = true; this.backoff = 250; this.stats.lastUpAt = Date.now(); console.log('[ws] conduit subscriptions live (logs' + (this.heads ? ' + newHeads' : '') + ')'); this.emit('up'); }
        return;
      }
      if (j.method !== 'eth_subscription') return;
      const kind = this.subKind.get(j.params?.subscription); const r = j.params?.result;
      if (!r) return;
      if (kind === 'heads') { this.stats.heads++; const n = parseInt(r.number, 16); if (n > this.lastHead) this.lastHead = n; this.emit('head', n, parseInt(r.timestamp, 16)); }
      else if (kind === 'logs') { this.stats.logs++; const n = parseInt(r.blockNumber, 16); if (n > this.lastHead) this.lastHead = n; this.emit('log', r as Log, this.lastMsg); }
    });
    ws.on('unexpected-response', (_req, res) => { this.drop('http ' + res.statusCode); });
    ws.on('error', (e: any) => { this.drop('error ' + String(e?.code || e?.message || 'ws')); });
    ws.on('close', (code: number) => { this.drop('close ' + code); });
  }

  private drop(reason: string) {
    const ws = this.ws; if (!ws) return; this.ws = null;
    try { ws.removeAllListeners(); ws.on('error', () => {}); ws.terminate(); } catch {}
    const wasUp = this.up; this.up = false; this.stats.drops++; this.stats.lastDownAt = Date.now(); this.stats.lastDownReason = reason;
    console.log(`[ws] down (${reason}); reconnect in ${this.backoff}ms — HTTP polling fallback active`);
    if (wasUp) this.emit('down', reason);
    setTimeout(() => { this.reconnects++; this.connect(); }, this.backoff);
    this.backoff = Math.min(15000, this.backoff * 2);
  }
}
