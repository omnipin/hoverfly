# @omnipin/hoverfly

[Hoverfly](https://github.com/omnipin/hoverfly) connects browsers directly to
[Swarm](https://www.ethswarm.org/) over libp2p WebSockets. The WebAssembly
package runs without cross-origin isolation.

## Install

```sh
npm install @omnipin/hoverfly
```

## Usage

```js
import init, { HoverflyClient } from '@omnipin/hoverfly'

await init()

const client = new HoverflyClient()
await client.discover('/dnsaddr/mainnet.ethswarm.org', 5)

const maxRetries = 3
const bytes = await client.fetch(rootHex, maxRetries)
```

To upload, use the postage batch owner's key and the batch's depth and
immutability settings.

```js
const signer = new HoverflyClient(privateKeyHex)
signer.loadPeers(client.exportPeers())

const root = await signer.upload(data, batchIdHex, depth, immutable, maxRetries)
```

### Single chunks

`fetchChunk` returns validated wire bytes for content-addressed or single-owner
chunks. `pushChunk` takes a 113-byte stamp you supply
(`batchId ‖ index ‖ timestamp ‖ signature`).

```js
const wire = await client.fetchChunk(addressHex, maxRetries)
await client.pushChunk(addressHex, wire, stamp113, maxRetries)
```

On failure, `fetchChunk` sets both `error.name` and `error.code` to
`'NotFound'` if responding peers reported the chunk missing, or `'FetchFailed'`
for timeouts, dial failures or an empty peer list. A newly pushed chunk can
still return `'NotFound'`.

## License

MIT — see [omnipin/hoverfly](https://github.com/omnipin/hoverfly).
