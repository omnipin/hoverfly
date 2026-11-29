/// <reference lib="webworker" />
//
// Service worker for a content origin (<cid>.bzz.<host>).
//
// It does NOT run hoverfly itself (the node lives in the shared cross-origin
// daemon). Instead a controlling document hands it a MessagePort to the daemon
// (`daemon-port`), and the SW serves Swarm content by RPC over it.
//
// Routing:
//   - /__gw__/*                      -> passthrough (the gateway's own assets)
//   - top-level document navigation  -> passthrough (network returns the boot
//                                       shell; the shell renders the site in a
//                                       child iframe)
//   - iframe navigation + subresources on this origin -> served as Swarm
//     content via the daemon bridge.

import { ASSET_PREFIX, CONTENT_CACHE, CONTENT_MARKER, EVENT_BUDGET_MS, FEED_ROOT_REUSE_MS } from '../shared/config.ts'
import { DaemonRpc } from '../shared/protocol.ts'
import { parseHost } from '../shared/parse-request.ts'
import { cidToReference } from '../shared/swarm-cid.ts'

declare const self: ServiceWorkerGlobalScope

// The daemon bridge is an in-memory MessagePort, and the browser terminates
// idle service workers at will (Chrome: ~30s idle timer, plus a hard ~5min cap
// per event). A terminated SW restarts with a FRESH global scope on the next
// fetch — the port is gone, and a port cannot be persisted. So the port must be
// RE-ACQUIRABLE at any time: whenever a fetch needs the daemon and there's no
// live port, the SW broadcasts `request-daemon-port` to its window clients and
// the boot shell answers by minting a new port off its own daemon channel (see
// boot.ts). Without this, the first fetch after an SW restart waited 25s on a
// promise nothing would ever resolve and 504'd every request — the observed
// "page dies after ~half a minute, black page" failure.
let daemon: DaemonRpc | null = null
let daemonWaiters: Array<(d: DaemonRpc) => void> = []
let askTimer: ReturnType<typeof setInterval> | null = null

self.addEventListener('install', () => { console.log('[sw] install'); void self.skipWaiting() })
self.addEventListener('activate', (event) => {
  console.log('[sw] activate + claim')
  event.waitUntil((async () => {
    // Drop content caches left by earlier CONTENT_CACHE versions.
    for (const key of await caches.keys()) {
      if (key !== CONTENT_CACHE) await caches.delete(key)
    }
    await self.clients.claim()
  })())
})

self.addEventListener('message', (event: ExtendableMessageEvent) => {
  const msg = event.data
  if (msg?.type === 'daemon-port' && event.ports[0] != null) {
    adoptDaemonPort(event.ports[0])
    return
  }
  // Keepalive from the boot shell. The message event itself is what matters:
  // it's a functional event, so dispatching it extends the SW's lifetime in
  // Chrome (messages arriving on a transferred MessagePort do NOT — only real
  // SW events count). This keeps the worker from being idle-killed mid-load
  // while a slow Swarm fetch is the only thing happening.
  if (msg?.type === 'ping') return
})

function adoptDaemonPort (port: MessagePort): void {
  console.log('[sw] received daemon-port')
  const rpc = new DaemonRpc(port)
  daemon = rpc
  // If the far end goes away (daemon worker replaced by a new deploy, broker
  // context gone), drop the cached bridge so the next fetch re-acquires a live
  // one instead of timing out against a dead port. (`close` on MessagePort is
  // recent — Chrome 126+ — hence optional; the RPC-timeout fallback in
  // serveContent covers older browsers.)
  port.addEventListener?.('close', () => {
    if (daemon === rpc) { console.warn('[sw] daemon port closed'); daemon = null }
  })
  // Surface the daemon's warm/runtime phase + peer counts here, since the
  // daemon's own console (SharedWorker context) is awkward to open.
  daemon.onStatus((s) => {
    console.log('[sw] daemon status: phase=', s.phase, '| ready=', s.ready, '| warming=', s.warming,
      '| dialable=', s.dialable, '| peers=', s.peerCount, s.lastError != null ? '| ERROR=' + s.lastError : '')
  })
  if (askTimer != null) { clearInterval(askTimer); askTimer = null }
  const waiters = daemonWaiters
  daemonWaiters = []
  for (const w of waiters) w(daemon)
}

/** Ask every window client (the boot shell listens) to mint us a daemon port. */
function broadcastPortRequest (): void {
  self.clients.matchAll({ type: 'window' }).then((clients) => {
    if (clients.length === 0) console.warn('[sw] no window clients to request a daemon port from')
    for (const c of clients) c.postMessage({ type: 'request-daemon-port' })
  }).catch(() => { /* transient */ })
}

/** Resolve the daemon bridge, re-requesting the port from clients if this SW
 *  instance doesn't hold one (fresh start after termination). Re-broadcasts
 *  every 2s while waiting — the shell may still be mid-boot the first time. */
function getDaemon (timeoutMs: number): Promise<DaemonRpc> {
  if (daemon != null) return Promise.resolve(daemon)
  broadcastPortRequest()
  if (askTimer == null) askTimer = setInterval(broadcastPortRequest, 2_000)
  return new Promise<DaemonRpc>((resolve, reject) => {
    const waiter = (d: DaemonRpc): void => { clearTimeout(t); resolve(d) }
    const t = setTimeout(() => {
      daemonWaiters = daemonWaiters.filter((w) => w !== waiter)
      if (daemonWaiters.length === 0 && askTimer != null) { clearInterval(askTimer); askTimer = null }
      reject(new Error('no client supplied a daemon port in time'))
    }, timeoutMs)
    daemonWaiters.push(waiter)
  })
}

self.addEventListener('fetch', (event: FetchEvent) => {
  const req = event.request
  const url = new URL(req.url)

  if (url.origin !== self.location.origin) return // not ours
  if (url.pathname.startsWith(ASSET_PREFIX)) return // gateway's own assets

  // Swarm content is read-only: there is nothing to POST/PUT to.
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    const headers = new Headers({ allow: 'GET, HEAD', server: 'hoverfly-gateway' })
    isolation(headers)
    event.respondWith(new Response(null, { status: 405, headers }))
    return
  }

  // A document navigation is EITHER the top boot shell (passthrough → network
  // returns boot.html) OR a document inside the content iframe the shell hosts.
  // Both have mode 'navigate' + destination 'document', so we need another
  // signal to tell them apart:
  //   1. CONTENT_MARKER query — set by the boot shell on the INITIAL iframe load
  //      (boot.ts contentUrl), the one reliable cross-browser discriminator.
  //   2. `Sec-Fetch-Dest: iframe` — set by the browser for a NESTED document
  //      navigation (in-iframe link clicks / full-page nav within the site),
  //      which the marker wouldn't cover. Chrome 80+/Firefox 90+/Safari 16.4+.
  // Either signal => serve Swarm content; neither => it's the top shell, pass
  // through. (Without this the iframe nav would re-fetch boot.html, the inner
  // boot.js would see window.top !== window and bail, and the page would stay
  // blank with no chunk fetches — the observed failure.)
  if (req.mode === 'navigate' && req.destination === 'document') {
    const isContent = url.searchParams.has(CONTENT_MARKER) ||
      req.headers.get('sec-fetch-dest') === 'iframe'
    if (!isContent) return // boot shell
  }

  event.respondWith(serveContent(req))
})

async function serveContent (req: Request): Promise<Response> {
  const started = Date.now()
  const url = new URL(req.url)

  // The browser auto-probes /favicon.ico for the top-level document. The
  // gateway shell ships its own icon (see boot.html), and a content site's
  // favicon would never be shown anyway — it renders inside an iframe, so the
  // tab icon is always the shell's. Answer the probe with an empty 204 instead
  // of doing a daemon round-trip and emitting a (harmless but noisy) manifest
  // 404 for a file the site simply doesn't ship.
  if (url.pathname === '/favicon.ico') {
    const headers = new Headers({ 'cache-control': 'no-cache', server: 'hoverfly-gateway' })
    isolation(headers)
    return new Response(null, { status: 204, headers })
  }

  const host = parseHost(url.host)
  if (host.kind !== 'subdomain' || host.id == null) {
    return errorPage(404, 'Not a Swarm content subdomain', url.host)
  }

  let refHex: string
  try {
    refHex = cidToReference(host.id).refHex
  } catch (e) {
    return errorPage(400, 'Invalid Swarm CID label', (e as Error).message)
  }

  const path = safeDecode(url.pathname)

  let rpc: DaemonRpc
  try {
    // On a warm shell this resolves instantly (port already held) or within
    // milliseconds (shell re-mints on request); the 25s only covers a shell
    // that is itself still booting its daemon bridge.
    rpc = await getDaemon(25_000)
  } catch {
    console.warn('[sw] daemon bridge not connected for', path)
    return errorPage(504, 'Daemon bridge not connected', 'The gateway shell did not provide a daemon channel in time.')
  }

  // Resolve the reference to the immutable root it points at now. A bare
  // content-addressed reference is its own root; a feed (e.g. an ENS
  // contenthash like swarm.eth) is re-resolved to its current head, reused
  // only across one page load's burst of requests. The content cache is keyed
  // by that root, never by the feed: a feed-backed site's unchanged files are
  // cache hits on the next visit, while a feed update (new root) misses
  // cleanly instead of pinning the visitor to an old head.
  let root: string
  let feed: boolean
  try {
    const remaining = Math.max(5_000, EVENT_BUDGET_MS - (Date.now() - started))
    ;({ root, feed } = await withTimeout(resolveRoot(rpc, refHex), remaining))
  } catch (e) {
    console.error('[sw] resolveRoot error', e)
    if (daemon === rpc) daemon = null
    return errorPage(504, 'Could not resolve reference', (e as Error).message)
  }

  const cache = await caches.open(CONTENT_CACHE)
  const cacheKey = new Request(`${url.origin}/__swarm__/${root}${url.pathname}`)
  // A hit is always safe to serve: entries are keyed by the immutable root
  // they were fetched from, so one can't be a stale feed head.
  const cached = await cache.match(cacheKey)
  if (cached != null) return cached

  let res
  try {
    // Bound the RPC so a lost/dropped daemon message can't hang the document
    // request forever (which would leave the boot overlay stuck with no error).
    // The daemon caps its whole fetchPath at FETCH_DEADLINE_MS, a little under
    // this budget, so normally its own error arrives first. Give it the rest
    // of the event budget but no more, or Chrome kills the whole worker before
    // we can return an error page.
    const remaining = Math.max(5_000, EVENT_BUDGET_MS - (Date.now() - started))
    // Look the path up in the resolved root directly (no second feed lookup);
    // `refHex` only attributes progress to this origin's shell.
    res = await withTimeout(rpc.fetchPath(root, path, refHex), remaining)
  } catch (e) {
    console.error('[sw] fetchPath RPC error', e)
    // The silence may mean the port is dead (daemon replaced/edge closed), not
    // just a slow fetch. Drop the cached bridge so the NEXT request re-acquires
    // a fresh port (costs one request-daemon-port round trip, ~ms) instead of
    // hanging against a dead channel forever.
    if (daemon === rpc) daemon = null
    return errorPage(504, 'Swarm fetch timed out', (e as Error).message)
  }

  if (!res.ok || res.body == null) {
    return errorPage(res.httpStatus >= 400 ? res.httpStatus : 502, 'Could not retrieve from Swarm', res.error ?? 'unknown error')
  }

  const headers = new Headers()
  headers.set('content-type', res.contentType ?? 'application/octet-stream')
  // What the BROWSER may cache under this URL. A feed's URL is stable while
  // its content moves with each update, so the browser must revalidate it
  // every load (our own cache above is keyed by root and handles reuse). A
  // bare content-addressed CID is fixed forever (new site = new CID = new
  // origin), so its URLs are immutable.
  if (feed) {
    headers.set('cache-control', 'no-cache, max-age=0, must-revalidate')
  } else {
    headers.set('cache-control', 'public, max-age=31536000, immutable')
  }
  headers.set('x-swarm-reference', refHex)
  headers.set('x-swarm-root', root)
  if (feed) headers.set('x-swarm-mutable', '1')
  headers.set('server', 'hoverfly-gateway')
  // The boot shell is crossOriginIsolated (COEP: require-corp) so the nested
  // daemon broker iframe → SharedWorker can use shared wasm memory. Per the
  // HTML spec's embedder-policy compatibility check, a nested frame document
  // is only allowed to load into a require-corp embedder if its OWN COEP is
  // compatible — a same-origin document served with no COEP (unsafe-none) is
  // refused (shown as a broken "couldn't display" frame). So the served site
  // must carry require-corp too; all its subresources are same-origin (served
  // by this same SW) so they satisfy COEP, and CORP lets them be embedded.
  isolation(headers)
  const response = new Response(res.body, { status: 200, headers })

  // Keyed by immutable root, so this is safe for feed-backed content too.
  void cache.put(cacheKey, response.clone()).catch(() => {})
  return response
}

// ---------------- reference → immutable root ----------------
interface Resolved { root: string, feed: boolean, at: number }
/** Per-reference resolution. Content-addressed references never change and
 *  stay for the worker's lifetime; a feed's entry is reused for
 *  FEED_ROOT_REUSE_MS (one page load's burst), then re-resolved. */
const resolved = new Map<string, Resolved>()
const resolving = new Map<string, Promise<Resolved>>()

async function resolveRoot (rpc: DaemonRpc, refHex: string): Promise<Resolved> {
  const have = resolved.get(refHex)
  if (have != null && (!have.feed || Date.now() - have.at < FEED_ROOT_REUSE_MS)) return have
  let p = resolving.get(refHex)
  if (p == null) {
    p = rpc.resolveRoot(refHex).then((r) => {
      if (!r.ok || r.root == null) throw new Error(r.error ?? 'resolve failed')
      const v: Resolved = { root: r.root, feed: r.feedResolved === true, at: Date.now() }
      resolved.set(refHex, v)
      return v
    }).finally(() => { resolving.delete(refHex) })
    resolving.set(refHex, p)
  }
  return p
}

function safeDecode (pathname: string): string {
  try { return decodeURIComponent(pathname) } catch { return pathname }
}

function withTimeout<T> (p: Promise<T>, ms: number): Promise<T> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('timeout')), ms)
    p.then((v) => { clearTimeout(t); resolve(v) }, (e) => { clearTimeout(t); reject(e) })
  })
}

function errorPage (status: number, title: string, detail: string): Response {
  const body = `<!doctype html><html><head><meta charset="utf-8"><title>${status} ${escapeHtml(title)}</title>
<style>body{font:15px/1.6 system-ui,sans-serif;margin:0;display:grid;place-items:center;min-height:100vh;background:#0e1116;color:#e6edf3}
.card{max-width:32rem;padding:2rem;border:1px solid #30363d;border-radius:12px;background:#161b22}
h1{font-size:1.1rem;margin:0 0 .5rem} code{color:#7ee787;word-break:break-all} .s{color:#8b949e}</style></head>
<body><div class="card"><h1>${status} · ${escapeHtml(title)}</h1><p class="s">${escapeHtml(detail)}</p>
<p class="s">Served by the in-browser hoverfly Swarm gateway.</p></div></body></html>`
  const headers = new Headers({ 'content-type': 'text/html; charset=utf-8', server: 'hoverfly-gateway' })
  isolation(headers) // so the error page itself can embed in the require-corp shell
  return new Response(body, { status, headers })
}

/** Stamp the cross-origin-isolation headers needed for a document/resource to
 *  be embedded in the crossOriginIsolated boot shell. */
function isolation (headers: Headers): void {
  headers.set('cross-origin-embedder-policy', 'require-corp')
  headers.set('cross-origin-resource-policy', 'same-origin')
  // Allow CORS-mode requests to succeed. Even same-origin subresources fetched
  // with `crossorigin` (e.g. Next.js self-hosted fonts emit
  // `<link rel="preload" as="font" crossorigin="anonymous">`) are issued in
  // CORS mode, and under COEP: require-corp a CORS-mode response with no
  // Access-Control-Allow-Origin is a CORS failure — which silently breaks font
  // loading / framework hydration and leaves the page blank/unstyled. Swarm
  // content is public and content-addressed, so `*` is safe. `crossorigin`
  // without a value (or ="anonymous") is an uncredentialed request, so `*` is
  // accepted (it would only be rejected for credentialed requests).
  headers.set('access-control-allow-origin', '*')
}

function escapeHtml (s: string): string {
  return s.replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c] as string))
}
