// Build the gateway: bundle the TS entry points with esbuild, copy static
// files from public/, and vendor the hoverfly wasm package from the repo's
// pkg/ (built via `cargo build --target wasm32-... && wasm-bindgen`).

import * as esbuild from 'esbuild'
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { createHash } from 'node:crypto'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const dist = resolve(here, 'dist')
const assets = resolve(dist, '__gw__')
const pkg = resolve(here, '../../pkg')
const peersSeedUrl = 'https://raw.githubusercontent.com/omnipin/hoverfly-peers/main/peers.ws.json'
const watch = process.argv.includes('--watch')

const entryPoints = {
  landing: resolve(here, 'src/app/landing.ts'),
  boot: resolve(here, 'src/boot/boot.ts'),
  sw: resolve(here, 'src/sw/sw.ts'),
  frame: resolve(here, 'src/frame/frame.ts'),
  daemon: resolve(here, 'src/daemon/daemon.ts')
}

function copyStatic () {
  cpSync(resolve(here, 'public'), dist, { recursive: true })
  if (existsSync(pkg)) {
    cpSync(pkg, resolve(assets, 'hoverfly'), { recursive: true })
  } else {
    console.warn(`\n  ⚠  ${pkg} not found — build the wasm first:\n` +
      // --features wasm-threads is REQUIRED for the gateway: it pulls
      // wasm-bindgen-rayon (threaded BMT hashing over shared memory). It's
      // default-OFF now so the upload dApp can build a no-shared-memory wasm; the
      // gateway must opt back in. Needs the atomics/shared-memory rustflags from
      // the repo's .cargo/config.toml (applied automatically).
      '     RUSTUP_TOOLCHAIN=nightly cargo build --release --locked --target wasm32-unknown-unknown --no-default-features --features wasm-threads --lib\n' +
      '     wasm-bindgen --target web --out-dir pkg target/wasm32-unknown-unknown/release/hoverfly.wasm\n')
  }
}

/** Vendor a snapshot of the cold-start peer seed (browser-dialable /ws[s]
 *  peers, refreshed hourly in the omnipin/hoverfly-peers repo). The daemon
 *  prefers the live CDN copy (config.PEERS_SEED_URL); this one is the fallback
 *  for when that's unreachable. Best effort: without either, it discovers cold. */
async function vendorPeerSeed () {
  try {
    const resp = await fetch(peersSeedUrl, { signal: AbortSignal.timeout(10_000) })
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
    writeFileSync(resolve(assets, 'peers.ws.json'), await resp.text())
  } catch (e) {
    console.warn(`\n  ⚠  couldn't fetch ${peersSeedUrl} (${e.message}) — no bundled peer seed.\n`)
  }
}

/** @type {import('esbuild').BuildOptions} */
const options = {
  entryPoints,
  outdir: assets,
  entryNames: '[name]',
  bundle: true,
  format: 'esm',
  splitting: false,
  sourcemap: true,
  target: ['chrome120'],
  logLevel: 'info',
  define: {
    'process.env.NODE_ENV': '"production"',
    // Build version: a content hash of the vendored wasm plus the gateway
    // sources. The boot shell uses it to reload at most once per deploy when
    // a new service worker takes over, and the broker frame keys the daemon
    // SharedWorker by it so a new deploy starts a daemon with the new code
    // (see DAEMON_WORKER_SCRIPT in src/shared/config.ts).
    __GW_VERSION__: JSON.stringify(buildVersion())
  }
}

/** Short content hash of the vendored wasm and every file under src/, so a
 *  JS-only deploy bumps it too. Falls back to the build time if pkg/ isn't
 *  present. */
function buildVersion () {
  try {
    const h = createHash('sha256').update(readFileSync(resolve(pkg, 'hoverfly_bg.wasm')))
    for (const f of readdirSync(resolve(here, 'src'), { recursive: true, withFileTypes: true })) {
      if (!f.isFile()) continue
      const path = resolve(f.parentPath ?? f.path, f.name)
      h.update(path.slice(here.length)).update(readFileSync(path))
    }
    return h.digest('hex').slice(0, 12)
  } catch {
    return 't' + Date.now().toString(36)
  }
}

rmSync(dist, { recursive: true, force: true })
mkdirSync(assets, { recursive: true })
copyStatic()
await vendorPeerSeed()

if (watch) {
  const ctx = await esbuild.context(options)
  await ctx.watch()
  // Static files are copied once; re-run `pnpm build` after editing public/.
  console.log('esbuild watching for changes…')
} else {
  await esbuild.build(options)
  console.log('built →', dist)
}
