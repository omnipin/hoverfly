# @omnipin/hoverfly

Minimal [Swarm](https://www.ethswarm.org/) (Ethereum Swarm) micro-client for the
browser — `discover`, `fetch`, and `upload` over libp2p WebSocket. This is the
WebAssembly build of [`omnipin/hoverfly`](https://github.com/omnipin/hoverfly); for
the native CLI, see the repository.

## Install

```sh
npm install @omnipin/hoverfly
```

## Usage

ESM, no bundler required (this is a `wasm-bindgen --target web` build — call the
default `init()` once to load the wasm module):

```js
import init, { HoverflyClient } from "@omnipin/hoverfly";

await init(); // instantiate the wasm

// All constructor args optional: (privateKeyHex?, networkId = 1, dohUrl?, timeoutSecs = 30, nonceHex?)
const client = new HoverflyClient();

const peers = await client.discover("/dnsaddr/mainnet.ethswarm.org", 5); // -> peer count
const bytes = await client.fetch(rootHex, /* maxRetries */ 3);           // -> Uint8Array

// upload needs a signer key and a postage batch:
const signer = new HoverflyClient(privateKeyHex);
const root = await signer.upload(data, batchIdHex, depth, /* immutable */ true, 3); // -> root hash hex
```

Peer-store helpers: `loadPeers(json)`, `mergePeers(json)`, `exportPeers()`,
`peerCount()`.

### Single chunks

For applications that bring their own splitter/joiner, encryption, SOCs or
feeds and only need Swarm's chunk transport, two chunk-level calls skip the
file layer. Neither touches a postage stamp on hoverfly's side: `pushChunk`
takes the caller's 113-byte stamp (`batchId ‖ index ‖ timestamp ‖ signature`),
so a batch whose slots are coordinated elsewhere stays under the caller's
control.

```js
// Validated wire bytes: `span ‖ payload` for a content-addressed chunk,
// `id ‖ signature ‖ span ‖ payload` for a single-owner chunk.
const wire = await client.fetchChunk(addressHex, /* maxRetries */ 3);

// Content-addressed and single-owner chunks (feed updates) both accepted.
await client.pushChunk(addressHex, wire, stamp113, /* maxRetries */ 3);
```

`fetchChunk` rejects with an `Error` whose `name` (and `code`) is `"NotFound"`
when the peers that answered reported the chunk absent, and `"FetchFailed"` for
timeouts, dial failures or an empty peer list — so a feed lookup probing the
next index can tell the two apart. "Not found" is what the network said, not a
proof of absence; a chunk pushed moments ago can still be reported missing.

## Cross-origin isolation

Cross-origin isolation is **not** required. The npm build is single-threaded
(no `wasm-bindgen-rayon` thread pool), so it runs on an ordinary page or inside
a cross-site iframe without `Cross-Origin-Opener-Policy` /
`Cross-Origin-Embedder-Policy` headers. Only the threaded build that the
repository's `apps/gateway` compiles itself (`--features wasm-threads`) needs
the page to be
[cross-origin isolated](https://developer.mozilla.org/docs/Web/API/Window/crossOriginIsolated)
for its `initThreadPool`.

## License

MIT — see [omnipin/hoverfly](https://github.com/omnipin/hoverfly).
