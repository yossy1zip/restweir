# restweir

A rate-limit-aware local proxy for public crypto exchange REST APIs (Binance, bitbank, bitFlyer, Coincheck, Lighter) and read-only EVM JSON-RPC.

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![CI](https://github.com/yossy1zip/restweir/actions/workflows/ci.yml/badge.svg)](https://github.com/yossy1zip/restweir/actions/workflows/ci.yml)
[![Rust 2021](https://img.shields.io/badge/rust-2021%20edition-orange.svg)](https://www.rust-lang.org/)

```mermaid
flowchart LR
    subgraph Clients["Local bots & scripts"]
        L["live bots"]
        S["signal workers"]
        P["paper traders"]
        R["research & backtests"]
    end

    subgraph Weir["restweir (127.0.0.1:18878)"]
        direction TB
        Q["Priority lanes: live > signal > paper > research"]
        C["Cache, klines store, /tickers split & coalescing"]
        B["Per-venue sliding buckets + 429/418/405 shutoff"]
        Q --> C
        C -- "cache miss" --> B
    end

    subgraph Upstreams["Public upstreams"]
        BNF["Binance Futures (fapi)"]
        BNS["Binance Spot (api)"]
        BBK["bitbank public"]
        BFL["bitFlyer public GET"]
        CCK["Coincheck public GET"]
        LGT["Lighter public GET"]
        RPC["EVM public JSON-RPC"]
    end

    L --> Q
    S --> Q
    P --> Q
    R --> Q
    B --> BNF
    B --> BNS
    B --> BBK
    B --> BFL
    B --> CCK
    B --> LGT
    Q --> RPC
```

## Why

Exchanges enforce per-IP weight and request limits across public market-data endpoints, and hitting `429 Too Many Requests` without backing off quickly escalates to an IP-wide `418` ban.

When live bots, signal jobs, paper runners, and ad-hoc backtests share one host, each process only sees its own traffic. A burst of `klines` or ticker polling from background scripts can drain the shared IP quota, trigger a ban, and take down live readers on the same machine.

`restweir` sits on loopback in front of those processes. It tracks per-venue weight and response headers (`X-MBX-USED-WEIGHT-1M`, `X-RateLimit-Remaining`/`Period`/`Reset`) in one place, reserves headroom for higher-priority lanes, pauses an entire venue on `429`/`418` (and persists active bans across restarts), collapses identical in-flight calls, and serves repeated market snapshots and closed candles from memory.

## Quick start

Requires Rust (2021 edition).

**1. Build**

```bash
cargo build --release
```

**2. Run**

```bash
./target/release/restweir --listen 127.0.0.1:18878
```

**3. Query through a lane**

```bash
curl -i "http://127.0.0.1:18878/signal/monitor/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=100"
```

## How it meters traffic

### Priority lanes

Every request enters one of four lanes: `live > signal > paper > research`.

Each venue defines one or more sliding-window buckets with a relay ceiling below the exchange's per-IP limit. Lower lanes stop at smaller fractions of that ceiling so background traffic slows down before live callers are affected:

| Lane | Share of venue ceiling | Default max wait | Stale fallback grace |
| --- | --- | --- | --- |
| `live` | 100% | 1s | Disabled (0s) |
| `signal` | 85% | 5s | 3s |
| `paper` | 60% | 30s | 60s |
| `research` | 35% (85% up to 5% floor, min 1) | 90s | 900s |

The 5% floor lets light `research` queries keep trickling through up to the `signal` band when middle lanes are busy, without touching the headroom reserved for `live`.

### Built-in venues

| Key | Upstream | Buckets (ceiling / IP cap) | Notes |
| --- | --- | --- | --- |
| `bnf` | `https://fapi.binance.com` | `weight_1m` 1900/2400 (header-tracked), `data_req_5m` 500/1000, `funding_req_5m` 250/500 | Endpoint weight model + closed-candle store (`/fapi/v1/klines`) |
| `bns` | `https://api.binance.com` | `weight_1m` 3000/6000 (header-tracked) | Endpoint weight model + closed-candle store (`/api/v3/klines`) |
| `bbk` | `https://public.bitbank.cc` | `req_1m` 300/600 | Splits `/tickers` to serve `/<pair>/ticker` with fallback |
| `bfl` | `https://api.bitflyer.com` | `req_5m` 350/500 (header-tracked) | Public GET allowlist + `X-RateLimit-Remaining`/`Period`/`Reset` tracking (fallback inside 500/5m cap) |
| `cck` | `https://coincheck.com` | `req_1m` 60/120 *(conservative default)* | Public GET allowlist (no official public REST rate limit is published) |
| `lighter` | `https://mainnet.zklighter.elliot.ai` | `req_1m` 35/60 | Public GET allowlist + exponential cooldown on WAF `405` |

### Weight accounting, caching, and shutoff

- **Weight & header sync**: Endpoint weights follow each exchange's documented schedule. On Binance venues, `restweir` reads `X-MBX-USED-WEIGHT-1M` from upstream responses and uses `max(relay_window, header_used + subsequent_relay_weight)` so out-of-band traffic on the same IP is counted too. On bitFlyer (`bfl`), `restweir` tracks `X-RateLimit-Remaining` (plus `X-RateLimit-Period`/`X-RateLimit-Reset`) to throttle before the 500 req / 5 min IP limit is exhausted, falling back to a conservative `350/500` 5-minute window when headers are absent. Coincheck (`cck`) publishes no official public REST limit, so `restweir` enforces a conservative `60/120` req/min default.
- **Coalescing & caching**: Identical concurrent requests share a single upstream call (`x-relay: coalesced`). Responses are cached in memory (up to 384 MiB) with per-endpoint, per-lane TTLs (`0.3s`–`15s` for live market data, `300s` for `exchangeInfo` and `/v1/markets`, `24h` for settled historical queries). Orderbook snapshots (`/depth`, `/v1/getboard`, `/api/order_books`) are never cached on `live` or `signal`.
- **Closed-candle store**: Settled Binance klines (`15s` past bar close, up to 1,200,000 bars globally and 3,000 bars per series) are held in RAM. Subsequent queries—including different `limit`, `startTime`, or `endTime` values—assemble closed bars locally and fetch only the short trailing tail upstream (`x-relay: store`), cutting weight from `10` (`limit=1500`) down to `1`.
- **bitbank `/tickers` fan-out**: Single-pair requests (`/<pair>/ticker`) fetch `/tickers` once, split every pair into its matching single-pair JSON shape, and populate each pair's cache entry. Non-429 errors on `/tickers` fall back directly to the single-pair endpoint for 60s.
- **Negative symbol cache**: Binance `400` responses with code `-1121` (`Invalid symbol`) are remembered per `(venue, symbol)` for 10 minutes so repeated lookups return `400` without spending weight.
- **Per-venue ban shutoff**: An upstream `429` or `418` pauses all lanes on that venue (without affecting other venues) for `max(Retry-After, 60s)` on `429` or `max(Retry-After, 600s)` on `418`. On `lighter`, upstream WAF `405` responses trigger an exponential cooldown (`120s` -> `240s` -> `480s` -> `900s`, resetting on `2xx`). Active bans are persisted to `<stats_dir>/ban.json` so restarts do not resume traffic early.
- **Read-only EVM JSON-RPC**: `POST /<lane>/<caller>/rpc/<chain>` resolves chain names, aliases (`eth`, `arb`, `op`, `matic`, `bnb`, `avax`), or numeric chain IDs against a built-in public RPC list (plus optional `<stats_dir>/rpc_extra.json`). It allows only read-only methods (single and batch JSON-RPC 2.0), coalesces identical calls, caches short-lived methods (`eth_blockNumber`, `eth_gasPrice`, `eth_chainId`, and `eth_call` on `paper`/`research`), and fails over across providers while cooling down rate-limited or broken endpoints.

## Configuration

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `127.0.0.1:18878` | Loopback socket address to bind. Non-loopback addresses are rejected. |
| `--stats-dir` | `./restweir-stats` | Directory for `stats_1m.jsonl`, `status.json`, `ban.json`, and `rpc_callers.json`. |
| `--influx` | *(empty)* | Optional InfluxDB v1 write URL for per-minute metrics (`restweir`, `restweir_lat`, `restweir_venue`). |
| `--rpc-extra` | *(empty)* | Optional JSON file with additional public HTTPS EVM RPC chains (defaults to `<stats_dir>/rpc_extra.json`). |
| `--drpc-key` | *(empty)* | Optional path to a file containing a dRPC API key for keyed `lb.drpc.org` routing (never logged or exposed). |

### HTTP routes and headers

- `GET /<lane>/<caller>/<venue>/<path>?<query>` — public exchange REST GET proxy (`bnf`, `bns`, `bbk`, `bfl`, `cck`, `lighter`); upstream base URLs can be overridden per venue via `VenueDef::base` in library use
- `POST /<lane>/<caller>/rpc/<chain>` — read-only EVM JSON-RPC 2.0 endpoint
- `GET /health` — returns `ok`
- `GET /stats` — returns JSON counters, per-venue bucket utilization, active bans, cache size, and RPC upstream status

| Header | Direction | Purpose |
| --- | --- | --- |
| `x-max-wait` | Request | Override the lane's default wait budget in seconds (e.g. `2.5` or `0`). |
| `x-relay` | Response | Outcome tag: `hit`, `miss`, `coalesced`, `stale`, `store`, or `fail`. |
| `x-rpc-upstream` | Response | Upstream provider host/path that answered an RPC request. |
| `retry-after` | Response | Suggested retry delay in seconds on `429` or `502`/`504`. |

## Client examples

### curl

```bash
# Binance USD-M Futures klines on the signal lane
curl -i "http://127.0.0.1:18878/signal/monitor/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=300"

# bitbank ticker on the live lane
curl -i "http://127.0.0.1:18878/live/bot/bbk/btc_jpy/ticker"

# bitFlyer and Coincheck public tickers
curl -i "http://127.0.0.1:18878/signal/monitor/bfl/v1/getticker?product_code=BTC_JPY"
curl -i "http://127.0.0.1:18878/signal/monitor/cck/api/ticker?pair=btc_jpy"

# Read-only EVM JSON-RPC call on Arbitrum
curl -i -X POST http://127.0.0.1:18878/paper/watcher/rpc/arb \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}'

# Health check and live stats
curl http://127.0.0.1:18878/health
curl http://127.0.0.1:18878/stats
```

### Python

```python
import requests

WEIR = "http://127.0.0.1:18878"

resp = requests.get(
    f"{WEIR}/paper/backtest/bnf/fapi/v1/klines",
    params={"symbol": "BTCUSDT", "interval": "1m", "limit": 500},
    headers={"x-max-wait": "10"},
    timeout=15,
)
resp.raise_for_status()
print(resp.headers.get("x-relay"), len(resp.json()))
```

Keep authenticated account calls, order placement, and transaction signing pointed directly at each exchange or node.

## FAQ

**Does `restweir` bypass exchange rate limits?**
No. It only distributes a single IP's official rate-limit quota across local processes; it is not a tool for increasing or bypassing that quota.

**Can I send order placement, signed calls, or API-keyed requests through it?**
No. Exchange routes accept `GET` only and reject requests with `X-MBX-APIKEY`, `Authorization`, `X-API-KEY`, `ACCESS-KEY`, `ACCESS-SIGN`, `ACCESS-SIGNATURE`, `ACCESS-NONCE`, `ACCESS-TIMESTAMP`, `signature`, `timestamp`, `recvWindow`, or keyed query parameters (`403 Forbidden`). On `bfl`, `cck`, and `lighter`, only allowlisted public paths pass through (private/order paths such as `/v1/me/*`, `/api/exchange/*`, and `/api/accounts` return `403`); on `/rpc/<chain>`, only allowlisted read-only JSON-RPC methods pass through (`eth_sendRawTransaction` and signing/admin methods return `403`).

**What happens across restarts if a venue is banned?**
When an upstream returns `429`, `418`, or WAF `405`, `restweir` writes the active ban deadline to `<stats_dir>/ban.json` and reloads it on startup so restarting the process does not immediately resume hitting the banned venue.

**Why does `--listen` refuse non-loopback addresses, and does the cache survive restarts?**
`restweir` has no built-in authentication or TLS, so binding is restricted to loopback by design. Both the response cache and the closed-candle store live purely in RAM and start empty after a restart.

## License

Dual-licensed under either of:

- MIT License ([LICENSE-MIT](LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))

at your option.

## Related

- [`hypersluice`](https://github.com/yossy1zip/hypersluice) — sibling local HTTP sluice for Hyperliquid's read-only `/info` API.
