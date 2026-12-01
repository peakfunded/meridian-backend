// Token image resolution + caching + proxy.
// Order: on-chain logo() / image() (Montra, Eleos, Ascend tokens) -> tokenURI() JSON .image
//        -> DexScreener token info -> GeckoTerminal token image_url.
const GATEWAYS = (process.env.IPFS_GATEWAYS || 'https://ipfs.filebase.io/ipfs/,https://gw.ipfs-lens.dev/ipfs/,https://ipfs.io/ipfs/,https://dweb.link/ipfs/').split(',');
export const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/$/, '');

export function ipfsCid(uri: string | null | undefined): string | null {
  if (!uri) return null; const s = uri.trim();
  let m = s.match(/^ipfs:\/\/(?:ipfs\/)?([^?#]+)/i); if (m) return m[1];
  m = s.match(/\/ipfs\/([^?#]+)/i); if (m) return m[1];
  m = s.match(/^https?:\/\/([a-z0-9]{46,})\.ipfs\.[^/]+\/?(.*)$/i); if (m) return m[1] + (m[2] ? '/' + m[2] : '');
  if (/^(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z0-9]{50,})$/.test(s)) return s;
  return null;
}
/** A browser-loadable URL for a raw URI (ipfs://, gateway URL, https, data:). */
export function publicImageUrl(uri: string | null | undefined): string | null {
  if (!uri) return null; const cid = ipfsCid(uri); if (cid) return GATEWAYS[0] + cid;
  if (/^https?:\/\//i.test(uri) || /^data:image\//i.test(uri)) return uri; return null;
}

async function fetchT(url: string, ms: number, init?: RequestInit) {
  const c = new AbortController(); const t = setTimeout(() => c.abort(), ms);
  try { return await fetch(url, { ...init, signal: c.signal, headers: { 'user-agent': 'meridian-indexer/1.0', ...(init?.headers || {}) } }); } finally { clearTimeout(t); }
}

/** Fetch bytes for an IPFS cid via the gateway list (first success wins, staggered). */
export async function fetchIpfs(cid: string, ms = 6000): Promise<{ type: string; body: Buffer } | null> {
  const ctl: Promise<{ type: string; body: Buffer } | null>[] = GATEWAYS.map((g, i) => new Promise(res => setTimeout(async () => {
    try { const r = await fetchT(g + cid, ms); if (!r.ok) return res(null); const b = Buffer.from(await r.arrayBuffer()); res({ type: r.headers.get('content-type') || 'application/octet-stream', body: b }); } catch { res(null); }
  }, i * 400)));
  return new Promise(resolve => { let left = ctl.length; for (const p of ctl) p.then(v => { if (v) resolve(v); else if (--left === 0) resolve(null); }); });
}

export async function imageFromTokenUri(uri: string): Promise<string | null> {
  try {
    if (/^data:application\/json;base64,/.test(uri)) { const j = JSON.parse(Buffer.from(uri.split(',')[1], 'base64').toString()); return j.image || j.image_url || j.logo || null; }
    const cid = ipfsCid(uri); let txt: string | null = null;
    if (cid) { const r = await fetchIpfs(cid, 5000); if (r && r.body.length < 200_000) { if (/^image\//.test(r.type)) return uri; txt = r.body.toString(); } }
    else if (/^https?:/.test(uri)) { const r = await fetchT(uri, 5000); if (r.ok) { if (/^image\//.test(r.headers.get('content-type') || '')) return uri; txt = await r.text(); } }
    if (!txt) return null; const j = JSON.parse(txt); return j.image || j.image_url || j.logo || j.icon || null;
  } catch { return null; }
}

export async function dexscreenerImages(addrs: string[]): Promise<Map<string, { image: string | null; socials: any }>> {
  const out = new Map<string, { image: string | null; socials: any }>();
  for (let i = 0; i < addrs.length; i += 30) {
    try {
      const r = await fetchT('https://api.dexscreener.com/tokens/v1/elysium/' + addrs.slice(i, i + 30).join(','), 6000); if (!r.ok) continue;
      const arr: any[] = await r.json();
      for (const p of arr) { const a = String(p?.baseToken?.address || '').toLowerCase(); if (!a || out.get(a)?.image) continue;
        out.set(a, { image: p?.info?.imageUrl || null, socials: { websites: p?.info?.websites || [], socials: p?.info?.socials || [] } }); }
    } catch {}
  }
  return out;
}
export async function geckoImages(addrs: string[]): Promise<Map<string, string>> {
  const out = new Map<string, string>();
  for (let i = 0; i < addrs.length; i += 30) {
    try {
      const r = await fetchT('https://api.geckoterminal.com/api/v2/networks/elysium/tokens/multi/' + addrs.slice(i, i + 30).join(','), 6000); if (!r.ok) continue;
      const j: any = await r.json();
      for (const t of j.data || []) { const img = t?.attributes?.image_url; if (img && img !== 'missing.png' && !/missing/.test(img)) out.set(String(t.attributes.address).toLowerCase(), img); }
    } catch {}
  }
  return out;
}

/** Small LRU byte cache for the /img proxy. */
export class ImgCache {
  private m = new Map<string, { type: string; body: Buffer; at: number }>(); private bytes = 0;
  constructor(private max = 40 * 1024 * 1024) {}
  get(k: string) { const v = this.m.get(k); if (v) { this.m.delete(k); this.m.set(k, v); } return v; }
  set(k: string, v: { type: string; body: Buffer }) {
    if (v.body.length > 2 * 1024 * 1024) return; this.del(k);
    this.m.set(k, { ...v, at: Date.now() }); this.bytes += v.body.length;
    while (this.bytes > this.max) { const first = this.m.keys().next().value as string; this.del(first); }
  }
  private del(k: string) { const v = this.m.get(k); if (v) { this.bytes -= v.body.length; this.m.delete(k); } }
  get size() { return this.m.size; }
}

export async function montraImage(token: string): Promise<string | null> {
  try { const r = await fetchT('https://api.montramarkets.xyz/api/tokens/' + token, 4000); if (!r.ok) return null; const j: any = await r.json(); return j?.imageUrl || j?.token?.imageUrl || null; } catch { return null; }
}
