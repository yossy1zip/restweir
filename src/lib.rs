//! Local HTTP relay for public exchange REST APIs (read-only GET) and read-only EVM JSON-RPC.
//!
//! Callers replace the upstream host with the local relay prefix:
//!   `https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=300`
//!   -> `http://127.0.0.1:18878/<lane>/<caller>/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=300`
//!
//! Built-in venue keys (see `venues()`):
//! - `bnf`: Binance USD-M Futures (`https://fapi.binance.com`, including `/futures/data/*`)
//! - `bns`: Binance Spot (`https://api.binance.com`)
//! - `bbk`: bitbank public API (`https://public.bitbank.cc`)
//! - `bfl`: bitFlyer public GET API (`https://api.bitflyer.com`, allowlisted paths only)
//! - `cck`: Coincheck public GET API (`https://coincheck.com`, allowlisted paths only)
//! - `lighter`: Lighter public GET API (`https://mainnet.zklighter.elliot.ai`, allowlisted paths only)
//!
//! Priority lanes are ordered `live > signal > paper > research`. Each venue defines one or
//! more sliding-window rate-limit buckets whose ceiling is scaled per lane (`1.0`, `0.85`,
//! `0.60`, `0.35`) so background traffic yields before live callers are affected.
//!
//! On any upstream `429` or `418` (or WAF `405` on venues with `waf405: true`), all lanes for
//! that venue pause until `Retry-After` (with safe minimums) and the ban state is persisted to
//! `<stats_dir>/ban.json` so restarts honor the cooldown.
//!
//! Authenticated requests (`signature`, `timestamp`, `recvWindow`, `X-MBX-APIKEY`,
//! `Authorization`, `ACCESS-KEY`, `ACCESS-SIGN`, `ACCESS-SIGNATURE`, `ACCESS-NONCE`,
//! `ACCESS-TIMESTAMP`, `X-API-KEY`, or keyed query parameters) and non-GET exchange calls are
//! rejected. Identical concurrent requests are coalesced, responses are cached with per-endpoint
//! TTLs, Binance klines are assembled from an in-memory closed-candle store plus a small tail
//! fetch, and upstream rate-limit headers (`X-MBX-USED-WEIGHT-1M`, `X-RateLimit-Remaining`/
//! `X-RateLimit-Period`/`X-RateLimit-Reset`) are tracked so out-of-band traffic on the same IP
//! is accounted for.
//!
//! Read-only EVM JSON-RPC is served at `POST /<lane>/<caller>/rpc/<chain>` (see `rpc.rs`).
//!
//! Run tests with: `cargo test`
pub mod rpc;
use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::OnceCell;

pub fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub enum Lane {
    Live,
    Signal,
    Paper,
    Research,
}

impl Lane {
    pub fn parse(s: &str) -> Option<Lane> {
        Some(match s {
            "live" => Lane::Live,
            "signal" => Lane::Signal,
            "paper" => Lane::Paper,
            "research" => Lane::Research,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        ["live", "signal", "paper", "research"][self as usize]
    }
    /// Fraction of each venue's bucket ceiling available to this lane
    /// (lower-priority lanes throttle earlier to reserve headroom for higher lanes).
    pub fn frac(self) -> f64 {
        [1.0, 0.85, 0.6, 0.35][self as usize]
    }
    pub fn max_wait(self) -> f64 {
        [1.0, 5.0, 30.0, 90.0][self as usize]
    }
    /// Extra age (seconds) beyond TTL allowed for stale fallback during upstream errors or bans.
    /// Disabled (`0.0`) for `live`.
    pub fn stale_ok(self) -> f64 {
        [0.0, 3.0, 60.0, 900.0][self as usize]
    }
    pub fn idx(self) -> usize {
        self as usize
    }
    pub fn all() -> [Lane; 4] {
        [Lane::Live, Lane::Signal, Lane::Paper, Lane::Research]
    }
}

// ---------------- Venues and weights ----------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateHeader {
    /// Lowercase response header reporting total IP-wide usage in the current calendar minute
    /// (e.g. Binance `x-mbx-used-weight-1m`).
    Used1m(&'static str),
    /// Lowercase response headers reporting remaining IP quota plus optional period (seconds)
    /// and Unix reset timestamp (e.g. bitFlyer `x-ratelimit-remaining`, `x-ratelimit-period`,
    /// `x-ratelimit-reset`).
    Remaining {
        remaining: &'static str,
        period: Option<&'static str>,
        reset: Option<&'static str>,
    },
}

#[derive(Clone, Debug)]
pub struct BucketDef {
    pub name: &'static str,
    pub window_s: f64,
    /// Official per-IP exchange limit (or conservative assumed cap when unpublished).
    pub cap_ip: u64,
    /// Maximum weight/requests the relay may consume before lane multipliers are applied.
    pub ceiling: u64,
    /// Optional upstream rate-limit header tracking mode.
    pub header: Option<RateHeader>,
}

/// Function mapping `(path, query_params)` to `(bucket_index, weight)` charges.
pub type WeighFn = fn(&str, &BTreeMap<String, String>) -> Vec<(usize, u64)>;

#[derive(Clone, Debug)]
pub struct VenueDef {
    pub key: &'static str,
    pub base: String,
    pub buckets: Vec<BucketDef>,
    pub weigh: WeighFn,
    /// Endpoints eligible for the closed-candle store (Binance klines array format).
    pub klines_paths: &'static [&'static str],
    /// Maximum `limit` accepted by klines endpoints on this venue.
    pub klines_max: u64,
    /// Optional exact path allowlist (`Some` returns 403 for unlisted paths or keyed queries).
    pub public_paths: Option<&'static [&'static str]>,
    /// Optional dynamic public path matcher (combined with `public_paths` when `Some`).
    pub public_path_ok: Option<fn(&str) -> bool>,
    /// Treat upstream HTTP 405 (e.g. CloudFront WAF block/challenge) as a venue-wide ban.
    pub waf405: bool,
}

fn qnum(q: &BTreeMap<String, String>, k: &str) -> Option<i64> {
    q.get(k).and_then(|v| v.parse::<i64>().ok())
}

/// Weight model for Binance USD-M Futures (`fapi`).
/// Bucket 0: 1m IP weight, Bucket 1: `/futures/data/*` 5m count, Bucket 2: `fundingRate` 5m count.
pub fn weigh_bnf(path: &str, q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    let has_sym = q.contains_key("symbol");
    if path.starts_with("/futures/data/") {
        return vec![(1, 1)];
    }
    let w = match path {
        "/fapi/v1/klines"
        | "/fapi/v1/continuousKlines"
        | "/fapi/v1/indexPriceKlines"
        | "/fapi/v1/markPriceKlines"
        | "/fapi/v1/premiumIndexKlines" => {
            let l = qnum(q, "limit").unwrap_or(500);
            if l < 100 {
                1
            } else if l < 500 {
                2
            } else if l <= 1000 {
                5
            } else {
                10
            }
        }
        "/fapi/v1/depth" => match qnum(q, "limit").unwrap_or(500) {
            0..=50 => 2,
            51..=100 => 5,
            101..=500 => 10,
            _ => 20,
        },
        "/fapi/v1/aggTrades" | "/fapi/v1/historicalTrades" => 20,
        "/fapi/v1/trades" => 5,
        "/fapi/v1/ticker/24hr" => {
            if has_sym {
                1
            } else {
                40
            }
        }
        "/fapi/v1/ticker/price" | "/fapi/v2/ticker/price" => {
            if has_sym {
                1
            } else {
                2
            }
        }
        "/fapi/v1/ticker/bookTicker" => {
            if has_sym {
                2
            } else {
                5
            }
        }
        "/fapi/v1/premiumIndex" => {
            if has_sym {
                1
            } else {
                10
            }
        }
        "/fapi/v1/fundingRate" | "/fapi/v1/fundingInfo" => return vec![(2, 1)],
        "/fapi/v1/openInterest" | "/fapi/v1/exchangeInfo" | "/fapi/v1/ping" | "/fapi/v1/time" => 1,
        _ => 5,
    };
    vec![(0, w)]
}

/// Weight model for Binance Spot (`api`).
pub fn weigh_bns(path: &str, q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    let has_sym = q.contains_key("symbol");
    let w = match path {
        "/api/v3/klines" | "/api/v3/uiKlines" | "/api/v3/avgPrice" => 2,
        "/api/v3/depth" => match qnum(q, "limit").unwrap_or(100) {
            0..=100 => 5,
            101..=500 => 25,
            501..=1000 => 50,
            _ => 250,
        },
        "/api/v3/aggTrades" => 4,
        "/api/v3/trades" | "/api/v3/historicalTrades" => 25,
        "/api/v3/ticker/24hr" => {
            if has_sym {
                2
            } else {
                80
            }
        }
        "/api/v3/ticker/price" | "/api/v3/ticker/bookTicker" => {
            if has_sym {
                2
            } else {
                4
            }
        }
        "/api/v3/exchangeInfo" => 20,
        "/api/v3/ping" | "/api/v3/time" => 1,
        _ => 10,
    };
    vec![(0, w)]
}

pub fn venues() -> Vec<VenueDef> {
    vec![
        VenueDef {
            key: "bnf",
            base: "https://fapi.binance.com".into(),
            buckets: vec![
                BucketDef {
                    name: "weight_1m",
                    window_s: 60.0,
                    cap_ip: 2400,
                    ceiling: 1900,
                    header: Some(RateHeader::Used1m("x-mbx-used-weight-1m")),
                },
                BucketDef {
                    name: "data_req_5m",
                    window_s: 300.0,
                    cap_ip: 1000,
                    ceiling: 500,
                    header: None,
                },
                BucketDef {
                    name: "funding_req_5m",
                    window_s: 300.0,
                    cap_ip: 500,
                    ceiling: 250,
                    header: None,
                },
            ],
            weigh: weigh_bnf,
            klines_paths: &["/fapi/v1/klines"],
            klines_max: 1500,
            public_paths: None,
            public_path_ok: None,
            waf405: false,
        },
        VenueDef {
            key: "bns",
            base: "https://api.binance.com".into(),
            buckets: vec![BucketDef {
                name: "weight_1m",
                window_s: 60.0,
                cap_ip: 6000,
                ceiling: 3000,
                header: Some(RateHeader::Used1m("x-mbx-used-weight-1m")),
            }],
            weigh: weigh_bns,
            klines_paths: &["/api/v3/klines"],
            klines_max: 1000,
            public_paths: None,
            public_path_ok: None,
            waf405: false,
        },
        // bitbank public API (ticker, depth, transactions, candlestick).
        // Conservative 300 req/min ceiling combined with coalescing and /tickers fan-out.
        VenueDef {
            key: "bbk",
            base: "https://public.bitbank.cc".into(),
            buckets: vec![BucketDef {
                name: "req_1m",
                window_s: 60.0,
                cap_ip: 600,
                ceiling: 300,
                header: None,
            }],
            weigh: weigh_bbk,
            klines_paths: &[],
            klines_max: 0,
            public_paths: None,
            public_path_ok: None,
            waf405: false,
        },
        // bitFlyer public GET API. Official IP cap is 500 req / 5 min; track
        // X-RateLimit-Remaining/Period/Reset headers when present and enforce a conservative
        // 350 req / 5 min relay ceiling as fallback. Private /v1/me/* paths are rejected.
        VenueDef {
            key: "bfl",
            base: "https://api.bitflyer.com".into(),
            buckets: vec![BucketDef {
                name: "req_5m",
                window_s: 300.0,
                cap_ip: 500,
                ceiling: BFL_CEILING_5M,
                header: Some(RateHeader::Remaining {
                    remaining: "x-ratelimit-remaining",
                    period: Some("x-ratelimit-period"),
                    reset: Some("x-ratelimit-reset"),
                }),
            }],
            weigh: weigh_bfl,
            klines_paths: &[],
            klines_max: 0,
            public_paths: Some(BFL_PUBLIC_PATHS),
            public_path_ok: None,
            waf405: false,
        },
        // Coincheck public GET API. No official public REST rate limit is published; enforce a
        // conservative 60 req/min relay ceiling and allowlist public market-data endpoints only.
        VenueDef {
            key: "cck",
            base: "https://coincheck.com".into(),
            buckets: vec![BucketDef {
                name: "req_1m",
                window_s: 60.0,
                cap_ip: 120,
                ceiling: CCK_CEILING_1M,
                header: None,
            }],
            weigh: weigh_cck,
            klines_paths: &[],
            klines_max: 0,
            public_paths: Some(CCK_PUBLIC_PATHS),
            public_path_ok: Some(cck_public_path_ok),
            waf405: false,
        },
        // Lighter public GET endpoints. Conservative 35 req/min ceiling (live 35, signal 29,
        // paper 21, research 12), path allowlist, and exponential cooldown on WAF HTTP 405.
        VenueDef {
            key: "lighter",
            base: "https://mainnet.zklighter.elliot.ai".into(),
            buckets: vec![BucketDef {
                name: "req_1m",
                window_s: 60.0,
                cap_ip: 60,
                ceiling: LIGHTER_CEILING_1M,
                header: None,
            }],
            weigh: weigh_lighter,
            klines_paths: &[],
            klines_max: 0,
            public_paths: Some(LIGHTER_PUBLIC_PATHS),
            public_path_ok: None,
            waf405: true,
        },
    ]
}

/// Conservative 5-minute request ceiling for bitFlyer (inside the official 500 req / 5 min cap).
pub const BFL_CEILING_5M: u64 = 350;

/// Allowlisted public GET endpoints for bitFlyer. Private `/v1/me/*` and unlisted paths return `403`.
pub const BFL_PUBLIC_PATHS: &[&str] = &[
    "/v1/markets",
    "/v1/getmarkets",
    "/v1/markets/usa",
    "/v1/markets/eu",
    "/v1/getmarkets/usa",
    "/v1/getmarkets/eu",
    "/v1/board",
    "/v1/getboard",
    "/v1/ticker",
    "/v1/getticker",
    "/v1/executions",
    "/v1/getexecutions",
    "/v1/getboardstate",
    "/v1/gethealth",
    "/v1/getfundingrate",
    "/v1/getcorporateleverage",
    "/v1/getchats",
    "/v1/getchats/usa",
    "/v1/getchats/eu",
];

/// bitFlyer public endpoints count as 1 request each.
pub fn weigh_bfl(_path: &str, _q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    vec![(0, 1)]
}

/// Conservative per-minute request ceiling for Coincheck (no official public REST rate limit is published).
pub const CCK_CEILING_1M: u64 = 60;

/// Allowlisted static public GET endpoints for Coincheck (combined with `/api/rate/<pair>`).
/// Order and private endpoints (`/api/exchange/*`, `/api/accounts*`, etc.) return `403`.
pub const CCK_PUBLIC_PATHS: &[&str] = &[
    "/api/ticker",
    "/api/order_books",
    "/api/trades",
    "/api/exchange_status",
];

/// Extract `<pair>` from a Coincheck public rate path (`/api/rate/<base>_<quote>` or `/api/rate/all`).
pub fn cck_rate_pair(path: &str) -> Option<&str> {
    let p = path.strip_prefix("/api/rate/")?;
    if p == "all" {
        return Some(p);
    }
    let (base, quote) = p.split_once('_')?;
    let seg_ok = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    };
    (seg_ok(base) && seg_ok(quote)).then_some(p)
}

fn cck_public_path_ok(path: &str) -> bool {
    cck_rate_pair(path).is_some()
}

/// Coincheck public endpoints count as 1 request each.
pub fn weigh_cck(_path: &str, _q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    vec![(0, 1)]
}

/// Per-minute request ceiling for Lighter (kept conservative to avoid WAF 405 blocks).
pub const LIGHTER_CEILING_1M: u64 = 35;

/// Allowlisted public GET endpoints for Lighter. Unlisted paths (e.g. `account`,
/// `accountsByL1Address`, `apikeys`, `nextNonce`, `sendTx`, `transfer`) return `403`.
pub const LIGHTER_PUBLIC_PATHS: &[&str] = &[
    "/",
    "/api/v1/orderBooks",
    "/api/v1/orderBookDetails",
    "/api/v1/orderBookOrders",
    "/api/v1/recentTrades",
    "/api/v1/trades",
    "/api/v1/candlesticks",
    "/api/v1/fundings",
    "/api/v1/funding-rates",
    "/api/v1/exchangeStats",
    "/api/v1/assetDetails",
    "/api/v1/announcement",
    "/api/v1/announcements",
];

/// Lighter public endpoints count as 1 request each.
pub fn weigh_lighter(_path: &str, _q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    vec![(0, 1)]
}

/// Detect query parameters that carry auth tokens or API keys.
fn keyed_query(q: &BTreeMap<String, String>) -> bool {
    q.keys().any(|k| {
        let k = k.to_ascii_lowercase();
        matches!(
            k.as_str(),
            "auth"
                | "authorization"
                | "api_key"
                | "apikey"
                | "api-key"
                | "access_key"
                | "access-key"
                | "private_key"
                | "privatekey"
                | "token"
                | "x-api-key"
        )
    })
}

/// bitbank public endpoints count as 1 request each.
pub fn weigh_bbk(_path: &str, _q: &BTreeMap<String, String>) -> Vec<(usize, u64)> {
    vec![(0, 1)]
}

pub fn interval_ms(iv: &str) -> Option<i64> {
    if iv.len() < 2 {
        return None;
    }
    let (n, u) = iv.split_at(iv.len() - 1);
    let n: i64 = n.parse().ok()?;
    let unit = match u {
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        "w" => 604800,
        _ => return None, // Monthly ("1M") intervals have variable length; skip store.
    };
    Some(n * unit * 1000)
}

/// Returns true for intervals whose bar open times align cleanly to Unix epoch multiples
/// (minutes, hours, and `1d`). Weekly and multi-day bars are served directly from upstream.
pub fn aligned_interval(iv: &str) -> bool {
    iv.ends_with('m') || iv.ends_with('h') || iv == "1d"
}

/// Compute the inclusive `[first, last]` candle openTime range covered by a Binance-style
/// klines query. When `startTime` is set, returns up to `limit` bars forward from the first
/// bar with `openTime >= startTime`; otherwise returns `limit` bars backward from `endTime`
/// (or the current open bar), clamped to the current bar. Returns `None` if `limit` exceeds
/// `max` or the range is empty.
pub fn klines_span(
    q: &BTreeMap<String, String>,
    w: i64,
    now_ms: i64,
    max: i64,
) -> Option<(i64, i64)> {
    let n = qnum(q, "limit").unwrap_or(500);
    if n < 1 || n > max || w <= 0 {
        return None;
    }
    let open_t = now_ms.div_euclid(w) * w;
    let end_last = qnum(q, "endTime")
        .map(|e| e.div_euclid(w) * w)
        .unwrap_or(open_t)
        .min(open_t);
    let (first, last) = match qnum(q, "startTime") {
        Some(s) => {
            let first = (s + w - 1).div_euclid(w) * w;
            (first, end_last.min(first + (n - 1) * w))
        }
        None => (end_last - (n - 1) * w, end_last),
    };
    if last < first {
        return None;
    }
    Some((first, last))
}

pub fn parse_query(raw: &str) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    for kv in raw.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        m.insert(k.to_string(), v.to_string());
    }
    m
}

fn qstring(q: &BTreeMap<String, String>) -> String {
    q.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Settlement buffer (ms) after a bar closes before treating it as immutable
/// (upstream klines can still finalize their closing price for several seconds after bar close).
pub const SETTLE_MS: i64 = 15_000;

/// Compute cache TTL in seconds and an optional hard expiry boundary (next bar close in ms).
pub fn ttl(
    venue: &VenueDef,
    path: &str,
    q: &BTreeMap<String, String>,
    lane: Lane,
    now_ms: i64,
) -> (f64, Option<i64>) {
    let li = lane.idx();
    if venue.key == "lighter" {
        // Short TTLs preserve the conservative 35 req/min ceiling across concurrent callers.
        return (
            match path {
                "/api/v1/orderBookOrders" | "/api/v1/recentTrades" | "/api/v1/trades" => {
                    [1.0, 2.0, 5.0, 15.0][li]
                }
                "/api/v1/fundings" | "/api/v1/funding-rates" => [5.0, 10.0, 10.0, 60.0][li],
                _ => [2.0, 5.0, 10.0, 30.0][li],
            },
            None,
        );
    }
    if venue.key == "bfl" {
        return (
            match path {
                "/v1/markets"
                | "/v1/getmarkets"
                | "/v1/markets/usa"
                | "/v1/markets/eu"
                | "/v1/getmarkets/usa"
                | "/v1/getmarkets/eu"
                | "/v1/getcorporateleverage" => 300.0,
                "/v1/board" | "/v1/getboard" => [0.0, 0.0, 1.0, 5.0][li],
                "/v1/executions" | "/v1/getexecutions" => [0.0, 0.5, 2.0, 10.0][li],
                "/v1/getfundingrate" => 30.0,
                "/v1/gethealth" | "/v1/getboardstate" => [2.0, 5.0, 10.0, 30.0][li],
                _ => [0.5, 1.0, 3.0, 10.0][li],
            },
            None,
        );
    }
    if venue.key == "cck" {
        return (
            match path {
                "/api/order_books" => [0.0, 0.0, 1.0, 5.0][li],
                "/api/trades" => [0.0, 0.5, 2.0, 10.0][li],
                "/api/exchange_status" => [2.0, 5.0, 10.0, 30.0][li],
                _ => [0.5, 1.0, 3.0, 10.0][li],
            },
            None,
        );
    }
    let end = qnum(q, "endTime");
    if venue.klines_paths.contains(&path) || path.ends_with("Klines") {
        let iv = q.get("interval").and_then(|s| interval_ms(s));
        if let (Some(w), Some(e)) = (iv, end) {
            if e.div_euclid(w) * w + w <= now_ms - SETTLE_MS {
                return (86400.0, None);
            }
        }
        // Query bounded solely by startTime + limit: immutable once all requested bars have settled.
        if let (Some(w), Some(s), None) = (iv, qnum(q, "startTime"), end) {
            let l = qnum(q, "limit").unwrap_or(500).max(1);
            if s.div_euclid(w) * w + l * w <= now_ms - SETTLE_MS {
                return (86400.0, None);
            }
        }
        let bound = iv.map(|w| now_ms.div_euclid(w) * w + w);
        return ([0.3, 2.0, 5.0, 15.0][li], bound);
    }
    if path.ends_with("/aggTrades") || path.ends_with("/trades") {
        if end.is_some_and(|e| e <= now_ms - SETTLE_MS) {
            return (86400.0, None);
        }
        // Recently closed endTime window: share the response for 1s across concurrent readers.
        if end.is_some_and(|e| e < now_ms - 300) {
            return (1.0, None);
        }
        return ([0.0, 0.5, 2.0, 10.0][li], None);
    }
    if path.ends_with("/fundingRate") {
        if end.is_some_and(|e| e <= now_ms - 3_600_000) {
            return (86400.0, None);
        }
        return (30.0, None);
    }
    if path.starts_with("/futures/data/") {
        if end.is_some_and(|e| e <= now_ms - 3_600_000) {
            return (86400.0, None);
        }
        return (30.0, None);
    }
    if path.ends_with("/exchangeInfo") || path.ends_with("/fundingInfo") {
        return (300.0, None);
    }
    if path.ends_with("/depth") {
        // Orderbook snapshots used to synchronize WS diffs must stay fresh on live/signal lanes.
        return ([0.0, 0.0, 1.0, 5.0][li], None);
    }
    if path.ends_with("/openInterest") {
        return ([1.0, 2.0, 5.0, 15.0][li], None);
    }
    ([0.5, 1.0, 3.0, 10.0][li], None)
}

pub fn clean_caller(s: &str) -> String {
    let c: String = s
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .take(48)
        .collect();
    if c.is_empty() {
        "unknown".into()
    } else {
        c
    }
}

fn clean_ep(path: &str) -> String {
    path.trim_start_matches('/')
        .replace('/', ".")
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.'))
        .take(60)
        .collect()
}

// ---------------- Rate-limit budget ----------------

/// Minimum guaranteed floor for `research` traffic as a fraction of the venue ceiling (at least 1).
/// While `research`'s own usage in the current window stays within this floor, it is evaluated
/// against the `signal` ceiling (`0.85x`) so background jobs are not completely starved while
/// leaving the `live` band (`1.0x`) untouched.
pub const RESEARCH_FLOOR_FRAC: f64 = 0.05;
pub fn research_floor(ceiling: u64) -> u64 {
    ((ceiling as f64 * RESEARCH_FLOOR_FRAC) as u64).max(1)
}

#[derive(Default, Debug)]
pub struct BucketState {
    pub events: VecDeque<(f64, u64)>,
    /// Last IP-wide usage reported by upstream response header, its timestamp, expiry, and relay-own usage then.
    pub hdr_used: u64,
    pub hdr_at: f64,
    pub hdr_reset: f64,
    pub hdr_own: u64,
    /// Weight consumed by the `research` lane in the current window (for `RESEARCH_FLOOR_FRAC`).
    pub research: VecDeque<(f64, u64)>,
    /// Per-minute peaks for upstream header usage and estimated out-of-band (foreign) usage.
    pub used_max_min: u64,
    pub foreign_max_min: u64,
}

impl BucketState {
    fn own(&mut self, now: f64, window: f64) -> u64 {
        while self.events.front().is_some_and(|e| e.0 + window <= now) {
            self.events.pop_front();
        }
        self.events.iter().map(|e| e.1).sum()
    }
    fn research_own(&mut self, now: f64, window: f64) -> u64 {
        while self.research.front().is_some_and(|e| e.0 + window <= now) {
            self.research.pop_front();
        }
        self.research.iter().map(|e| e.1).sum()
    }
    /// Current usage estimate: max of the relay's sliding window and the active upstream header
    /// reading (until `hdr_reset`) plus any relay weight spent after that header arrived.
    pub fn used(&mut self, now: f64, window: f64) -> u64 {
        let own = self.own(now, window);
        if self.hdr_at > 0.0 && now < self.hdr_reset {
            let after: u64 = self
                .events
                .iter()
                .filter(|e| e.0 > self.hdr_at)
                .map(|e| e.1)
                .sum();
            own.max(self.hdr_used + after)
        } else {
            own
        }
    }
}

#[derive(Default, Debug, Clone)]
pub struct Ban {
    pub until: f64,
    pub code: u16,
    pub at: f64,
    /// Consecutive WAF 405 count; resets to 0 once an upstream 2xx succeeds after cooldown.
    pub strikes: u32,
}

pub struct VenueState {
    pub def: VenueDef,
    pub buckets: Mutex<Vec<BucketState>>,
    pub ban: Mutex<Ban>,
}

// ---------------- Metrics ----------------

#[derive(Default, Clone, Debug)]
pub struct Counters {
    pub req: u64,
    pub hit: u64,
    pub stale: u64,
    pub coalesced: u64,
    pub store: u64,
    pub upstream: u64,
    pub u429: u64,
    pub u418: u64,
    pub u405: u64,
    pub err: u64,
    pub denied: u64,
    pub banned: u64,
    pub weight: u64,
    pub saved: u64,
    /// RPC: successful answers and upstream failover attempts.
    pub ok: u64,
    pub failover: u64,
}

impl Counters {
    fn add(&mut self, c: &Counters) {
        self.req += c.req;
        self.hit += c.hit;
        self.stale += c.stale;
        self.coalesced += c.coalesced;
        self.store += c.store;
        self.upstream += c.upstream;
        self.u429 += c.u429;
        self.u418 += c.u418;
        self.u405 += c.u405;
        self.err += c.err;
        self.denied += c.denied;
        self.banned += c.banned;
        self.weight += c.weight;
        self.saved += c.saved;
        self.ok += c.ok;
        self.failover += c.failover;
    }
    fn to_json(&self) -> Value {
        json!({
            "req": self.req,
            "hit": self.hit,
            "stale": self.stale,
            "coalesced": self.coalesced,
            "store": self.store,
            "upstream": self.upstream,
            "u429": self.u429,
            "u418": self.u418,
            "u405": self.u405,
            "err": self.err,
            "denied": self.denied,
            "banned": self.banned,
            "weight": self.weight,
            "saved": self.saved,
            "ok": self.ok,
            "failover": self.failover
        })
    }
}

#[derive(Default)]
pub struct Stats {
    pub by: HashMap<(Lane, String, String, String), Counters>,
    pub lat_ms: HashMap<Lane, Vec<f32>>,
    pub up_lat_ms: HashMap<Lane, Vec<f32>>,
}

pub fn pct(v: &mut [f32], q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let i = ((v.len() as f64 - 1.0) * q).round() as usize;
    v[i] as f64
}

// ---------------- Relay core ----------------

#[derive(Clone)]
pub struct Entry {
    pub body: Bytes,
    pub at: f64,
    pub bound_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct Fail {
    pub status: u16,
    pub reason: String,
    pub retry_after: f64,
    pub body: Option<Bytes>,
}

type Outcome = Result<Bytes, Fail>;

/// Contiguous closed-candle store for one `(venue, path, symbol, interval)` series over `[lo, hi]`.
#[derive(Default)]
pub struct Series {
    pub c: BTreeMap<i64, String>,
    pub lo: i64,
    pub hi: i64,
}

/// Global closed-candle cap (~420 MiB at ~350 B/bar) so candle store + body cache stay under 900 MiB.
const CANDLE_CAP: usize = 1_200_000;
/// Maximum closed bars retained per series (~2 days of 1m, ~10 days of 5m, ~125 days of 1h).
const SERIES_KEEP: usize = 3_000;

pub struct Relay {
    pub venues: HashMap<&'static str, Arc<VenueState>>,
    pub http: reqwest::Client,
    pub cache: Mutex<HashMap<String, Entry>>,
    pub cache_bytes: Mutex<usize>,
    pub inflight: Mutex<HashMap<String, Arc<OnceCell<Outcome>>>>,
    pub stats: Mutex<Stats>,
    pub totals: Mutex<HashMap<Lane, Counters>>,
    pub cache_cap_bytes: usize,
    pub candles: Mutex<HashMap<String, Series>>,
    pub state_dir: Option<PathBuf>,
    /// Minimum venue ban durations (seconds) when upstream 429 or 418 omits `Retry-After`.
    pub min_ban_429: f64,
    pub min_ban_418: f64,
    /// Exponential backoff bounds (seconds) for upstream WAF 405 responses.
    pub min_ban_405: f64,
    pub max_ban_405: f64,
    /// Short-TTL negative cache for Binance `400` / `-1121` (Invalid symbol) responses so
    /// repeated queries for unknown or delisted symbols return 400 immediately without spending weight.
    pub bad_sym: Mutex<HashMap<String, (f64, Bytes)>>,
    pub bad_sym_ttl: f64,
    /// Read-only EVM JSON-RPC state (`rpc.rs`).
    pub rpc: rpc::RpcState,
    /// Timestamp when bitbank `/tickers` last failed; bypasses `/tickers` for `BBK_ALL_BAD_S` seconds.
    pub bbk_all_bad_at: Mutex<f64>,
}

/// Cooldown (seconds) before retrying bitbank `/tickers` after a non-429 failure.
pub const BBK_ALL_BAD_S: f64 = 60.0;

/// Extract `<pair>` from a bitbank single-pair ticker path (`/<pair>/ticker`).
pub fn bbk_ticker_pair(path: &str) -> Option<&str> {
    let p = path.strip_prefix('/')?.strip_suffix("/ticker")?;
    (!p.is_empty()
        && p.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
    .then_some(p)
}

/// Split a bitbank `/tickers` response (`{"success":1,"data":[{"pair":..},..]}`) into
/// per-pair responses matching `/<pair>/ticker` (`{"success":1,"data":{..}}`).
pub fn bbk_split_tickers(body: &[u8]) -> Option<Vec<(String, Bytes)>> {
    let v: Value = serde_json::from_slice(body).ok()?;
    if v.get("success").and_then(|x| x.as_i64()) != Some(1) {
        return None;
    }
    let arr = v.get("data")?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for it in arr {
        let mut m = it.as_object()?.clone();
        let Some(Value::String(pair)) = m.remove("pair") else {
            return None;
        };
        if bbk_ticker_pair(&format!("/{pair}/ticker")).is_none() {
            continue;
        }
        out.push((
            pair,
            Bytes::from(json!({"success": 1, "data": Value::Object(m)}).to_string()),
        ));
    }
    (!out.is_empty()).then_some(out)
}

pub enum Answer {
    Body(&'static str, Bytes),
    Fail(Fail),
}

impl Relay {
    pub fn new(defs: Vec<VenueDef>, state_dir: Option<PathBuf>) -> Arc<Self> {
        let mut venues = HashMap::new();
        for d in defs {
            let n = d.buckets.len();
            venues.insert(
                d.key,
                Arc::new(VenueState {
                    def: d,
                    buckets: Mutex::new((0..n).map(|_| BucketState::default()).collect()),
                    ban: Mutex::new(Ban::default()),
                }),
            );
        }
        let r = Arc::new(Relay {
            venues,
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(16)
                .tcp_nodelay(true)
                .timeout(Duration::from_secs(10))
                .user_agent("restweir/0.1")
                .build()
                .unwrap(),
            cache: Mutex::new(HashMap::new()),
            cache_bytes: Mutex::new(0),
            inflight: Mutex::new(HashMap::new()),
            stats: Mutex::new(Stats::default()),
            totals: Mutex::new(HashMap::new()),
            cache_cap_bytes: 384 << 20, // Combined with candle store (~420 MiB), stays under 900 MiB.
            candles: Mutex::new(HashMap::new()),
            min_ban_429: 60.0,
            min_ban_418: 600.0,
            min_ban_405: 120.0,
            max_ban_405: 900.0,
            bad_sym: Mutex::new(HashMap::new()),
            bad_sym_ttl: 600.0,
            rpc: rpc::RpcState::new(state_dir.as_ref()),
            state_dir,
            bbk_all_bad_at: Mutex::new(f64::NEG_INFINITY),
        });
        r.load_bans();
        r
    }

    fn ban_path(&self) -> Option<PathBuf> {
        self.state_dir.as_ref().map(|d| d.join("ban.json"))
    }

    fn load_bans(&self) {
        let Some(p) = self.ban_path() else { return };
        let Ok(s) = std::fs::read_to_string(&p) else {
            return;
        };
        let Ok(v) = serde_json::from_str::<Value>(&s) else {
            return;
        };
        for (k, vs) in &self.venues {
            if let Some(b) = v.get(*k) {
                let mut ban = vs.ban.lock().unwrap();
                ban.until = b["until"].as_f64().unwrap_or(0.0);
                ban.code = b["code"].as_u64().unwrap_or(0) as u16;
                ban.at = b["at"].as_f64().unwrap_or(0.0);
                ban.strikes = b["strikes"].as_u64().unwrap_or(0) as u32;
            }
        }
    }

    fn save_bans(&self) {
        let Some(p) = self.ban_path() else { return };
        let mut m = Map::new();
        for (k, vs) in &self.venues {
            let b = vs.ban.lock().unwrap().clone();
            m.insert(
                (*k).into(),
                json!({
                    "until": b.until,
                    "code": b.code,
                    "at": b.at,
                    "strikes": b.strikes,
                    "base": vs.def.base
                }),
            );
        }
        let tmp = p.with_extension("json.tmp");
        if std::fs::write(&tmp, Value::Object(m).to_string()).is_ok() {
            let _ = std::fs::rename(&tmp, &p);
        }
    }

    fn count(&self, lane: Lane, caller: &str, venue: &str, ep: &str, f: impl Fn(&mut Counters)) {
        f(self
            .stats
            .lock()
            .unwrap()
            .by
            .entry((lane, caller.to_string(), venue.to_string(), ep.to_string()))
            .or_default());
        f(self.totals.lock().unwrap().entry(lane).or_default());
    }

    fn store(&self, key: String, body: Bytes, bound_ms: Option<i64>) {
        let n = body.len();
        let mut c = self.cache.lock().unwrap();
        let mut b = self.cache_bytes.lock().unwrap();
        if let Some(old) = c.insert(
            key,
            Entry {
                body,
                at: now_s(),
                bound_ms,
            },
        ) {
            *b -= old.body.len();
        }
        *b += n;
        if *b > self.cache_cap_bytes {
            let mut v: Vec<_> = c
                .iter()
                .map(|(k, e)| (e.at, k.clone(), e.body.len()))
                .collect();
            v.sort_by(|a, b| a.0.total_cmp(&b.0));
            for (_, k, len) in v {
                if *b <= self.cache_cap_bytes * 3 / 4 {
                    break;
                }
                c.remove(&k);
                *b -= len;
            }
        }
    }

    pub fn sweep(&self) {
        let now = now_s();
        let mut c = self.cache.lock().unwrap();
        let mut b = self.cache_bytes.lock().unwrap();
        c.retain(|_, e| {
            let keep = now - e.at < 86400.0 + 900.0;
            if !keep {
                *b -= e.body.len();
            }
            keep
        });
        drop(c);
        let ttl = self.bad_sym_ttl;
        self.bad_sym.lock().unwrap().retain(|_, e| now - e.0 < ttl);
    }

    /// Remaining ban duration in seconds for `venue` (`0.0` if not banned).
    pub fn banned_for(&self, venue: &str) -> f64 {
        self.venues
            .get(venue)
            .map(|v| (v.ban.lock().unwrap().until - now_s()).max(0.0))
            .unwrap_or(0.0)
    }

    fn set_ban(&self, vs: &VenueState, code: u16, retry_after: Option<f64>) -> f64 {
        let now = now_s();
        let d;
        {
            let mut b = vs.ban.lock().unwrap();
            if code == 405 {
                // Only escalate strike count after a previous ban window has expired
                // (ignore concurrent in-flight 405s returning during the same cooldown).
                if now >= b.until {
                    b.strikes = b.strikes.saturating_add(1);
                }
                let step = self.min_ban_405 * 2f64.powi(b.strikes.saturating_sub(1).min(16) as i32);
                d = retry_after.unwrap_or(0.0).max(step.min(self.max_ban_405));
            } else {
                let min = if code == 418 {
                    self.min_ban_418
                } else {
                    self.min_ban_429
                };
                d = retry_after.unwrap_or(0.0).max(min);
            }
            if now + d > b.until {
                b.until = now + d;
            }
            b.code = code;
            b.at = now;
        }
        self.save_bans();
        eprintln!(
            "[restweir] {} received HTTP {}; pausing all lanes for {:.0}s",
            vs.def.key, code, d
        );
        d
    }

    /// Reset consecutive WAF 405 strikes after a successful 2xx response.
    fn clear_strikes(&self, vs: &VenueState) {
        let changed = {
            let mut b = vs.ban.lock().unwrap();
            let c = b.strikes != 0 && now_s() >= b.until;
            if c {
                b.strikes = 0;
            }
            c
        };
        if changed {
            self.save_bans();
        }
    }

    /// Try to reserve weight across all buckets for `lane`.
    /// Returns `Err((wait_s, bucket_name))` on ceiling hit, or negative `wait_s` when banned.
    fn try_acquire(
        &self,
        vs: &VenueState,
        weights: &[(usize, u64)],
        lane: Lane,
    ) -> Result<(), (f64, String)> {
        let now = now_s();
        let ban = vs.ban.lock().unwrap().until;
        if ban > now {
            return Err((-(ban - now), "banned".into()));
        }
        let mut bs = vs.buckets.lock().unwrap();
        for &(i, w) in weights {
            let def = &vs.def.buckets[i];
            let own = bs[i].own(now, def.window_s);
            let used = bs[i].used(now, def.window_s);
            let mut cap = (def.ceiling as f64 * lane.frac()) as u64;
            if lane == Lane::Research {
                let own_res = bs[i].research_own(now, def.window_s);
                if own_res + w <= research_floor(def.ceiling) {
                    cap = (def.ceiling as f64 * Lane::Signal.frac()) as u64;
                }
            }
            if used + w > cap {
                // Wait until the oldest event exits the window (or header reset for header-tracked buckets).
                let st = &bs[i];
                let mut wait = st
                    .events
                    .front()
                    .map(|e| e.0 + def.window_s - now)
                    .unwrap_or(1.0);
                if st.hdr_at > 0.0 && now < st.hdr_reset {
                    let hdr_wait = st.hdr_reset - now;
                    if own + w <= cap {
                        wait = hdr_wait;
                    } else if def.window_s <= 60.0 {
                        wait = wait.min(hdr_wait);
                    }
                }
                return Err((wait.max(0.05), def.name.to_string()));
            }
        }
        for &(i, w) in weights {
            bs[i].events.push_back((now, w));
            if lane == Lane::Research {
                bs[i].research.push_back((now, w));
            }
        }
        Ok(())
    }

    fn note_header(&self, vs: &VenueState, headers: &reqwest::header::HeaderMap) {
        let now = now_s();
        let mut bs = vs.buckets.lock().unwrap();
        for (i, def) in vs.def.buckets.iter().enumerate() {
            let Some(mode) = def.header else { continue };
            let st = &mut bs[i];
            match mode {
                RateHeader::Used1m(h) => {
                    let Some(used) = parse_u64_hdr(headers, h) else {
                        continue;
                    };
                    // Relay weight within the same calendar minute (matching Binance's 1m header window).
                    let minute0 = (now / 60.0).floor() * 60.0;
                    let own_min: u64 = st
                        .events
                        .iter()
                        .filter(|e| e.0 >= minute0)
                        .map(|e| e.1)
                        .sum();
                    st.hdr_used = used;
                    st.hdr_at = now;
                    st.hdr_reset = minute0 + 60.0;
                    st.hdr_own = own_min;
                    st.used_max_min = st.used_max_min.max(used);
                    st.foreign_max_min = st.foreign_max_min.max(used.saturating_sub(own_min));
                }
                RateHeader::Remaining {
                    remaining,
                    period,
                    reset,
                } => {
                    let Some(rem) = parse_u64_hdr(headers, remaining) else {
                        continue;
                    };
                    let used = def.cap_ip.saturating_sub(rem);
                    let period_s = period.and_then(|h| parse_f64_hdr(headers, h));
                    let reset_ts = reset.and_then(|h| parse_f64_hdr(headers, h));
                    let reset_at = if let Some(p) = period_s {
                        now + p.clamp(0.0, def.window_s)
                    } else if let Some(ts) = reset_ts {
                        ts.clamp(now, now + def.window_s)
                    } else {
                        now + def.window_s
                    };
                    let own_win: u64 = st
                        .events
                        .iter()
                        .filter(|e| e.0 + def.window_s > now)
                        .map(|e| e.1)
                        .sum();
                    st.hdr_used = used;
                    st.hdr_at = now;
                    st.hdr_reset = reset_at;
                    st.hdr_own = own_win;
                    st.used_max_min = st.used_max_min.max(used);
                    st.foreign_max_min = st.foreign_max_min.max(used.saturating_sub(own_win));
                }
            }
        }
    }

    pub async fn handle(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        venue: &str,
        path: &str,
        raw_q: &str,
        max_wait: Option<f64>,
    ) -> Answer {
        let t0 = std::time::Instant::now();
        let r = self
            .handle_inner(lane, caller, venue, path, raw_q, max_wait)
            .await;
        self.stats
            .lock()
            .unwrap()
            .lat_ms
            .entry(lane)
            .or_default()
            .push((t0.elapsed().as_secs_f64() * 1000.0) as f32);
        r
    }

    async fn handle_inner(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        venue: &str,
        path: &str,
        raw_q: &str,
        max_wait: Option<f64>,
    ) -> Answer {
        let Some(vs) = self.venues.get(venue).cloned() else {
            return Answer::Fail(Fail {
                status: 404,
                reason: "venue".into(),
                retry_after: 0.0,
                body: None,
            });
        };
        let q = parse_query(raw_q);
        if q.contains_key("signature")
            || q.contains_key("timestamp")
            || q.contains_key("recvWindow")
        {
            return Answer::Fail(Fail {
                status: 403,
                reason: "signed_not_relayed".into(),
                retry_after: 0.0,
                body: None,
            });
        }
        let ep = clean_ep(path);
        self.count(lane, caller, venue, &ep, |c| c.req += 1);
        if keyed_query(&q) {
            self.count(lane, caller, venue, &ep, |c| c.denied += 1);
            return Answer::Fail(Fail {
                status: 403,
                reason: "keyed_not_relayed".into(),
                retry_after: 0.0,
                body: None,
            });
        }
        if vs.def.public_paths.is_some() || vs.def.public_path_ok.is_some() {
            let allowed = vs
                .def
                .public_paths
                .is_some_and(|allow| allow.contains(&path))
                || vs.def.public_path_ok.is_some_and(|f| f(path));
            if !allowed {
                self.count(lane, caller, venue, &ep, |c| c.denied += 1);
                return Answer::Fail(Fail {
                    status: 403,
                    reason: "private_path_not_relayed".into(),
                    retry_after: 0.0,
                    body: None,
                });
            }
        }
        if let Some(sym) = q.get("symbol") {
            let k = format!("{venue}|{sym}");
            let hit = self
                .bad_sym
                .lock()
                .unwrap()
                .get(&k)
                .filter(|e| now_s() - e.0 < self.bad_sym_ttl)
                .map(|e| e.1.clone());
            if let Some(b) = hit {
                self.count(lane, caller, venue, &ep, |c| c.hit += 1);
                return Answer::Fail(Fail {
                    status: 400,
                    reason: "bad_symbol".into(),
                    retry_after: 0.0,
                    body: Some(b),
                });
            }
        }
        if vs.def.klines_paths.contains(&path) {
            if let Some(a) = self
                .klines_from_store(&vs, lane, caller, path, &q, &ep, max_wait)
                .await
            {
                return a;
            }
        }
        if vs.def.key == "bbk" && q.is_empty() {
            if let Some(pair) = bbk_ticker_pair(path) {
                if let Some(a) = self
                    .bbk_ticker_via_all(&vs, lane, caller, path, pair, &q, &ep, max_wait)
                    .await
                {
                    return a;
                }
            }
        }
        self.handle_cached(&vs, lane, caller, path, &q, &ep, max_wait)
            .await
    }

    /// Serve single-pair bitbank ticker requests (`/<pair>/ticker`) by fetching `/tickers`
    /// once and populating every pair's cache key (`bbk|/<pair>/ticker?`) with the same TTL
    /// and response shape. Falls back to the single-pair endpoint (`None`) if `/tickers`
    /// returns a non-429 error, has an unexpected shape, or omits the requested pair.
    #[allow(clippy::too_many_arguments)]
    async fn bbk_ticker_via_all(
        self: &Arc<Self>,
        vs: &Arc<VenueState>,
        lane: Lane,
        caller: &str,
        path: &str,
        pair: &str,
        q: &BTreeMap<String, String>,
        ep: &str,
        max_wait: Option<f64>,
    ) -> Option<Answer> {
        let venue = vs.def.key;
        let t_req = now_s();
        let now_ms = (t_req * 1000.0) as i64;
        let (ttl, _) = ttl(&vs.def, path, q, lane, now_ms);
        let key = format!("{venue}|/{pair}/ticker?");
        if let Some(e) = self.cache.lock().unwrap().get(&key) {
            if ttl > 0.0 && t_req - e.at < ttl {
                self.count(lane, caller, venue, ep, |c| c.hit += 1);
                return Some(Answer::Body("hit", e.body.clone()));
            }
        }
        if t_req - *self.bbk_all_bad_at.lock().unwrap() < BBK_ALL_BAD_S {
            return None;
        }
        let fkey = format!("{venue}|/tickers?");
        // If a fresh `/tickers` snapshot did not include this pair, fall through directly without refetching `/tickers`.
        if self
            .cache
            .lock()
            .unwrap()
            .get(&fkey)
            .is_some_and(|e| ttl > 0.0 && t_req - e.at < ttl)
        {
            return None;
        }
        let cell = {
            let mut m = self.inflight.lock().unwrap();
            m.entry(fkey.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let leader = std::sync::atomic::AtomicBool::new(false);
        let wait = max_wait
            .unwrap_or(lane.max_wait())
            .min(lane.max_wait() * 2.0);
        let all_ep = clean_ep("/tickers");
        let empty = BTreeMap::new();
        let out = cell
            .get_or_init(|| async {
                leader.store(true, std::sync::atomic::Ordering::Relaxed);
                let out = self
                    .fetch(vs, lane, caller, "/tickers", &empty, &all_ep, wait)
                    .await;
                match &out {
                    Ok(b) => match bbk_split_tickers(b) {
                        Some(parts) => {
                            for (p, body) in parts {
                                self.store(format!("{venue}|/{p}/ticker?"), body, None);
                            }
                            self.store(fkey.clone(), b.clone(), None);
                        }
                        None => *self.bbk_all_bad_at.lock().unwrap() = now_s(),
                    },
                    // Treat non-429 upstream errors as `/tickers`-specific failures; 429 bans apply venue-wide.
                    Err(f) if f.status != 429 => *self.bbk_all_bad_at.lock().unwrap() = now_s(),
                    Err(_) => {}
                }
                out
            })
            .await
            .clone();
        let is_leader = leader.into_inner();
        if is_leader {
            self.inflight.lock().unwrap().remove(&fkey);
        }
        if out.is_err() {
            return None;
        }
        // Only serve entries written by this `/tickers` fetch (never stale single-pair entries).
        let body = self
            .cache
            .lock()
            .unwrap()
            .get(&key)
            .filter(|e| e.at >= t_req)
            .map(|e| e.body.clone())?;
        if is_leader {
            Some(Answer::Body("miss", body))
        } else {
            self.count(lane, caller, venue, ep, |c| c.coalesced += 1);
            Some(Answer::Body("coalesced", body))
        }
    }

    fn series_key(venue: &str, path: &str, q: &BTreeMap<String, String>) -> Option<String> {
        // Only cache queries using standard klines parameters.
        if q.keys().any(|k| {
            !matches!(
                k.as_str(),
                "symbol" | "interval" | "limit" | "startTime" | "endTime"
            )
        }) {
            return None;
        }
        Some(format!(
            "{venue}|{path}|{}|{}",
            q.get("symbol")?,
            q.get("interval")?
        ))
    }

    /// Record settled closed bars (`openTime + interval <= fetched_ms - SETTLE_MS`) into the candle store.
    pub fn feed_klines(
        &self,
        venue: &str,
        path: &str,
        q: &BTreeMap<String, String>,
        body: &Bytes,
        fetched_ms: i64,
    ) {
        let Some(key) = Self::series_key(venue, path, q) else {
            return;
        };
        let Some(w) = q.get("interval").and_then(|s| interval_ms(s)) else {
            return;
        };
        let Ok(arr) = serde_json::from_slice::<Vec<Value>>(body) else {
            return;
        };
        let mut rows: Vec<(i64, String)> = vec![];
        for r in &arr {
            let Some(t) = r.get(0).and_then(|x| x.as_i64()) else {
                return;
            };
            if t + w <= fetched_ms - SETTLE_MS {
                rows.push((t, r.to_string()));
            }
        }
        if rows.is_empty() {
            return;
        }
        // Require strictly contiguous bars without gaps.
        for p in rows.windows(2) {
            if p[1].0 - p[0].0 != w {
                return;
            }
        }
        let (lo, hi) = (rows[0].0, rows[rows.len() - 1].0);
        let mut st = self.candles.lock().unwrap();
        if st.values().map(|x| x.c.len()).sum::<usize>() > CANDLE_CAP {
            st.clear();
        }
        let ser = st.entry(key).or_default();
        if ser.c.is_empty() {
            (ser.lo, ser.hi) = (lo, hi);
        } else if lo <= ser.hi + w && hi + w >= ser.lo {
            ser.lo = ser.lo.min(lo);
            ser.hi = ser.hi.max(hi);
        } else if hi > ser.hi {
            ser.c.clear();
            (ser.lo, ser.hi) = (lo, hi);
        } else {
            return;
        }
        for (t, s) in rows {
            ser.c.insert(t, s);
        }
        // Trim per-series history to `SERIES_KEEP` most recent bars to avoid hitting the global cliff.
        while ser.c.len() > SERIES_KEEP {
            ser.c.pop_first();
        }
        if let Some((&t, _)) = ser.c.first_key_value() {
            ser.lo = t;
        }
    }

    /// Serve a klines query from the closed-candle store plus an optional small tail fetch
    /// (`limit=k`, typically weight 1). Handles `startTime` and `endTime` queries so callers
    /// with slightly different `endTime` timestamps still share the same tail request.
    #[allow(clippy::too_many_arguments)]
    async fn klines_from_store(
        self: &Arc<Self>,
        vs: &Arc<VenueState>,
        lane: Lane,
        caller: &str,
        path: &str,
        q: &BTreeMap<String, String>,
        ep: &str,
        max_wait: Option<f64>,
    ) -> Option<Answer> {
        let key = Self::series_key(vs.def.key, path, q)?;
        let iv = q.get("interval")?;
        if !aligned_interval(iv) {
            return None;
        }
        let w = interval_ms(iv)?;
        let now_ms = (now_s() * 1000.0) as i64;
        let open_t = now_ms.div_euclid(w) * w;
        let full_w: u64 = (vs.def.weigh)(path, q)
            .iter()
            .filter(|x| x.0 == 0)
            .map(|x| x.1)
            .sum();
        let mut tail: Option<(Vec<Value>, u64)> = None;
        // Second attempt handles the brief window right after a bar boundary where upstream
        // has not yet published the new open candle and ends one bar earlier.
        for attempt in 0..2 {
            let eff_now = if attempt == 0 { now_ms } else { open_t - 1 };
            let (first, last) = klines_span(q, w, eff_now, vs.def.klines_max as i64)?;
            let (mut parts, hi) = {
                let st = self.candles.lock().unwrap();
                let ser = st.get(&key)?;
                if ser.hi >= first {
                    // Missing older bars: fall back to upstream so the store expands backward.
                    if ser.lo > first {
                        return None;
                    }
                    let top = ser.hi.min(last);
                    let parts: Vec<String> =
                        ser.c.range(first..=top).map(|(_, x)| x.clone()).collect();
                    if parts.len() as i64 != (top - first) / w + 1 {
                        return None;
                    }
                    (parts, ser.hi)
                } else {
                    // Entire requested range is newer than the store: answer from the tail fetch alone.
                    (vec![], ser.hi)
                }
            };
            if hi >= last {
                // Entire requested span is already closed and settled: zero upstream calls.
                let tw = tail.as_ref().map(|t| t.1).unwrap_or(0);
                self.count(lane, caller, vs.def.key, ep, |c| {
                    c.store += 1;
                    c.saved += full_w.saturating_sub(tw);
                });
                return Some(Answer::Body(
                    "store",
                    Bytes::from(format!("[{}]", parts.join(","))),
                ));
            }
            if tail.is_none() {
                let k = (open_t - (hi + w)) / w + 1;
                if !(1..100).contains(&k) {
                    return None;
                }
                let mut tq = BTreeMap::new();
                tq.insert("symbol".to_string(), q["symbol"].clone());
                tq.insert("interval".to_string(), iv.clone());
                tq.insert("limit".to_string(), k.to_string());
                let tail_w: u64 = (vs.def.weigh)(path, &tq)
                    .iter()
                    .filter(|x| x.0 == 0)
                    .map(|x| x.1)
                    .sum();
                let body = match self
                    .handle_cached(vs, lane, caller, path, &tq, ep, max_wait)
                    .await
                {
                    Answer::Body(_, b) => b,
                    f => return Some(f),
                };
                tail = Some((serde_json::from_slice(&body).ok()?, tail_w));
            }
            let (arr, tail_w) = tail.as_ref()?;
            let mut expect = (hi + w).max(first);
            let mut ok = true;
            for c in arr {
                let t = c.get(0)?.as_i64()?;
                if t < expect {
                    continue;
                }
                if t > last {
                    break;
                }
                if t != expect {
                    // Gap or clock skew between stored bars and tail: fall back to full upstream fetch.
                    ok = false;
                    break;
                }
                parts.push(c.to_string());
                expect += w;
            }
            if ok && expect == last + w {
                self.count(lane, caller, vs.def.key, ep, |c| {
                    c.store += 1;
                    c.saved += full_w.saturating_sub(*tail_w);
                });
                return Some(Answer::Body(
                    "store",
                    Bytes::from(format!("[{}]", parts.join(","))),
                ));
            }
            let newest = arr.last().and_then(|c| c.get(0)).and_then(|x| x.as_i64());
            if !(attempt == 0 && ok && last == open_t && newest == Some(open_t - w)) {
                return None;
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_cached(
        self: &Arc<Self>,
        vs: &Arc<VenueState>,
        lane: Lane,
        caller: &str,
        path: &str,
        q: &BTreeMap<String, String>,
        ep: &str,
        max_wait: Option<f64>,
    ) -> Answer {
        let venue = vs.def.key;
        let now = now_s();
        let now_ms = (now * 1000.0) as i64;
        let (ttl, bound) = ttl(&vs.def, path, q, lane, now_ms);
        let key = format!("{venue}|{path}?{}", qstring(q));
        let cached = self.cache.lock().unwrap().get(&key).cloned();
        if let Some(e) = &cached {
            if ttl > 0.0 && now - e.at < ttl && e.bound_ms.is_none_or(|b| now_ms < b) {
                self.count(lane, caller, venue, ep, |c| c.hit += 1);
                return Answer::Body("hit", e.body.clone());
            }
        }
        let stale_ok = lane != Lane::Live
            && cached
                .as_ref()
                .is_some_and(|e| now - e.at < ttl.max(1.0) + lane.stale_ok());
        let fkey = key.clone();
        let cell = {
            let mut m = self.inflight.lock().unwrap();
            m.entry(fkey.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let leader = std::sync::atomic::AtomicBool::new(false);
        let wait = if stale_ok {
            0.0
        } else {
            max_wait
                .unwrap_or(lane.max_wait())
                .min(lane.max_wait() * 2.0)
        };
        let out = cell
            .get_or_init(|| {
                leader.store(true, std::sync::atomic::Ordering::Relaxed);
                self.fetch(vs, lane, caller, path, q, ep, wait)
            })
            .await
            .clone();
        let is_leader = leader.into_inner();
        if is_leader {
            self.inflight.lock().unwrap().remove(&fkey);
            if let Err(Fail {
                status: 400,
                body: Some(b),
                ..
            }) = &out
            {
                if let (Some(sym), true) = (q.get("symbol"), b.windows(5).any(|w| w == b"-1121")) {
                    self.bad_sym
                        .lock()
                        .unwrap()
                        .insert(format!("{venue}|{sym}"), (now_s(), b.clone()));
                }
            }
            if let Ok(b) = &out {
                self.store(key.clone(), b.clone(), bound);
                if vs.def.klines_paths.contains(&path) {
                    self.feed_klines(venue, path, q, b, now_ms);
                }
            }
        } else {
            self.count(lane, caller, venue, ep, |c| c.coalesced += 1);
        }
        match out {
            Ok(b) => Answer::Body(if is_leader { "miss" } else { "coalesced" }, b),
            Err(f) => {
                if f.status >= 429 || f.status == 0 {
                    if let Some(e) = cached.filter(|_| stale_ok) {
                        self.count(lane, caller, venue, ep, |c| c.stale += 1);
                        return Answer::Body("stale", e.body);
                    }
                }
                Answer::Fail(f)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch(
        &self,
        vs: &Arc<VenueState>,
        lane: Lane,
        caller: &str,
        path: &str,
        q: &BTreeMap<String, String>,
        ep: &str,
        max_wait: f64,
    ) -> Outcome {
        let venue = vs.def.key;
        let weights = (vs.def.weigh)(path, q);
        let deadline = now_s() + max_wait;
        loop {
            match self.try_acquire(vs, &weights, lane) {
                Ok(()) => break,
                Err((w, why)) if w < 0.0 => {
                    self.count(lane, caller, venue, ep, |c| c.banned += 1);
                    return Err(Fail {
                        status: 429,
                        reason: format!("relay_{why}"),
                        retry_after: -w,
                        body: None,
                    });
                }
                Err((w, why)) => {
                    let left = deadline - now_s();
                    if left <= 0.0 || w > left + 0.5 && lane == Lane::Live {
                        self.count(lane, caller, venue, ep, |c| c.denied += 1);
                        return Err(Fail {
                            status: 429,
                            reason: format!("relay_ceiling_{why}"),
                            retry_after: w,
                            body: None,
                        });
                    }
                    tokio::time::sleep(Duration::from_secs_f64(w.min(left).max(0.01))).await;
                }
            }
        }
        let w0: u64 = weights.iter().filter(|x| x.0 == 0).map(|x| x.1).sum();
        self.count(lane, caller, venue, ep, |c| {
            c.upstream += 1;
            c.weight += w0;
        });
        let url = if q.is_empty() {
            format!("{}{}", vs.def.base, path)
        } else {
            format!("{}{}?{}", vs.def.base, path, qstring(q))
        };
        let t0 = std::time::Instant::now();
        let r = self.http.get(&url).send().await;
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                self.count(lane, caller, venue, ep, |c| c.err += 1);
                return Err(Fail {
                    status: 504,
                    reason: format!("upstream_io {}", e.without_url()),
                    retry_after: 1.0,
                    body: None,
                });
            }
        };
        let status = r.status().as_u16();
        self.note_header(vs, r.headers());
        let retry_after = r
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .or_else(|| {
                vs.def.buckets.iter().find_map(|b| match b.header {
                    Some(RateHeader::Remaining {
                        period: Some(ph), ..
                    }) => parse_f64_hdr(r.headers(), ph),
                    _ => None,
                })
            });
        let bytes = r.bytes().await;
        self.stats
            .lock()
            .unwrap()
            .up_lat_ms
            .entry(lane)
            .or_default()
            .push((t0.elapsed().as_secs_f64() * 1000.0) as f32);
        if status == 429 || status == 418 {
            self.count(lane, caller, venue, ep, |c| {
                if status == 418 {
                    c.u418 += 1
                } else {
                    c.u429 += 1
                }
            });
            let d = self.set_ban(vs, status, retry_after);
            return Err(Fail {
                status: 429,
                reason: format!("upstream_{status}"),
                retry_after: d,
                body: None,
            });
        }
        if status == 405 && vs.def.waf405 {
            self.count(lane, caller, venue, ep, |c| c.u405 += 1);
            let d = self.set_ban(vs, 405, retry_after);
            return Err(Fail {
                status: 429,
                reason: "upstream_405".into(),
                retry_after: d,
                body: None,
            });
        }
        if (200..300).contains(&status) && vs.def.waf405 {
            self.clear_strikes(vs);
        }
        match bytes {
            Ok(b) if (200..300).contains(&status) => Ok(b),
            Ok(b) => {
                self.count(lane, caller, venue, ep, |c| c.err += 1);
                // Pass 4xx error bodies through directly; map 5xx to 502 Bad Gateway.
                let st = if status >= 500 { 502 } else { status };
                Err(Fail {
                    status: st,
                    reason: format!("upstream_{status}"),
                    retry_after: if status >= 500 { 1.0 } else { 0.0 },
                    body: Some(b),
                })
            }
            Err(e) => {
                self.count(lane, caller, venue, ep, |c| c.err += 1);
                Err(Fail {
                    status: 504,
                    reason: format!("upstream_body {}", e.without_url()),
                    retry_after: 1.0,
                    body: None,
                })
            }
        }
    }

    pub fn venue_status(&self) -> Value {
        let now = now_s();
        let mut m = Map::new();
        for (k, vs) in &self.venues {
            let mut bs = vs.buckets.lock().unwrap();
            let mut bj = Map::new();
            for (i, def) in vs.def.buckets.iter().enumerate() {
                let st = &mut bs[i];
                let used = st.used(now, def.window_s);
                let own = st.own(now, def.window_s);
                bj.insert(
                    def.name.into(),
                    json!({
                        "used": used,
                        "own": own,
                        "ceiling": def.ceiling,
                        "cap_ip": def.cap_ip,
                        "use_ratio": used as f64 / def.ceiling as f64,
                        "hdr_used": st.hdr_used,
                        "hdr_age_s": if st.hdr_at > 0.0 { now - st.hdr_at } else { -1.0 },
                        "lane_ceiling": Lane::all()
                            .iter()
                            .map(|l| (l.name().to_string(), json!((def.ceiling as f64 * l.frac()) as u64)))
                            .collect::<Map<_, _>>()
                    }),
                );
            }
            let b = vs.ban.lock().unwrap().clone();
            m.insert(
                (*k).into(),
                json!({
                    "base": vs.def.base,
                    "buckets": bj,
                    "banned_s": (b.until - now).max(0.0),
                    "ban_code": b.code,
                    "ban_at": b.at
                }),
            );
        }
        Value::Object(m)
    }

    pub fn status(&self) -> Value {
        let tot = self.totals.lock().unwrap();
        let mut lanes = Map::new();
        for (l, c) in tot.iter() {
            let mut j = c.to_json();
            j["hit_rate"] = json!(if c.req > 0 {
                (c.hit + c.coalesced + c.stale + c.store) as f64 / c.req as f64
            } else {
                0.0
            });
            lanes.insert(l.name().into(), j);
        }
        json!({
            "lanes": lanes,
            "venues": self.venue_status(),
            "cache_n": self.cache.lock().unwrap().len(),
            "cache_bytes": *self.cache_bytes.lock().unwrap(),
            "series_n": self.candles.lock().unwrap().len(),
            "rpc": self.rpc.status(),
            "t": now_s()
        })
    }

    /// Drain one minute of metrics into a JSONL record and InfluxDB line protocol lines.
    pub fn drain(&self, ts: i64) -> (Value, Vec<String>) {
        let mut rows = vec![];
        let mut lines = vec![];
        let mut st = self.stats.lock().unwrap();
        let mut per_lc: HashMap<(Lane, String, String), Counters> = HashMap::new();
        let mut rpc_min: HashMap<String, (u64, u64, u64)> = HashMap::new();
        for ((lane, caller, venue, ep), c) in st.by.drain() {
            let mut j = c.to_json();
            j["lane"] = json!(lane.name());
            j["caller"] = json!(caller);
            j["venue"] = json!(venue);
            j["ep"] = json!(ep);
            rows.push(j);
            if venue.starts_with("rpc.") {
                let e = rpc_min.entry(caller.clone()).or_default();
                e.0 += c.ok;
                e.1 += c.err;
                e.2 += c.req;
            }
            per_lc.entry((lane, caller, venue)).or_default().add(&c);
        }
        for ((lane, caller, venue), c) in per_lc {
            lines.push(format!(
                "restweir,lane={},caller={},venue={} req={}i,hit={}i,stale={}i,coalesced={}i,store={}i,upstream={}i,u429={}i,u418={}i,u405={}i,err={}i,denied={}i,banned={}i,weight={}i,saved={}i,ok={}i,failover={}i {}",
                lane.name(),
                caller,
                venue,
                c.req,
                c.hit,
                c.stale,
                c.coalesced,
                c.store,
                c.upstream,
                c.u429,
                c.u418,
                c.u405,
                c.err,
                c.denied,
                c.banned,
                c.weight,
                c.saved,
                c.ok,
                c.failover,
                ts
            ));
        }
        let mut lat = Map::new();
        for lane in Lane::all() {
            let mut a = st.lat_ms.remove(&lane).unwrap_or_default();
            let mut u = st.up_lat_ms.remove(&lane).unwrap_or_default();
            if a.is_empty() && u.is_empty() {
                continue;
            }
            let (p50, p99, n) = (pct(&mut a, 0.5), pct(&mut a, 0.99), a.len());
            let (up50, up99, un) = (pct(&mut u, 0.5), pct(&mut u, 0.99), u.len());
            lat.insert(
                lane.name().into(),
                json!({
                    "n": n,
                    "p50_ms": p50,
                    "p99_ms": p99,
                    "up_n": un,
                    "up_p50_ms": up50,
                    "up_p99_ms": up99
                }),
            );
            lines.push(format!(
                "restweir_lat,lane={} n={}i,p50_ms={:.3},p99_ms={:.3},up_n={}i,up_p50_ms={:.3},up_p99_ms={:.3} {}",
                lane.name(),
                n,
                p50,
                p99,
                un,
                up50,
                up99,
                ts
            ));
        }
        drop(st);
        // Update rolling 24-hour per-caller RPC summary.
        self.rpc.note_minute(ts, &rpc_min);
        if let Some(d) = &self.state_dir {
            let p = d.join("rpc_callers.json");
            let tmp = p.with_extension("json.tmp");
            if std::fs::write(&tmp, self.rpc.day_json(ts).to_string()).is_ok() {
                let _ = std::fs::rename(&tmp, &p);
            }
        }
        // Per-venue bucket peaks and active ban duration for this minute.
        let now = now_s();
        let mut ven = Map::new();
        for (k, vs) in &self.venues {
            let mut bs = vs.buckets.lock().unwrap();
            let ban = (vs.ban.lock().unwrap().until - now).max(0.0);
            for (i, def) in vs.def.buckets.iter().enumerate() {
                let s = &mut bs[i];
                let used = s.used(now, def.window_s);
                ven.insert(
                    format!("{k}.{}", def.name),
                    json!({
                        "used": used,
                        "ceiling": def.ceiling,
                        "cap_ip": def.cap_ip,
                        "hdr_max": s.used_max_min,
                        "foreign_max": s.foreign_max_min,
                        "banned_s": ban
                    }),
                );
                lines.push(format!(
                    "restweir_venue,venue={k},bucket={} used={}i,ceiling={}i,cap_ip={}i,hdr_max={}i,foreign_max={}i,banned_s={:.0} {}",
                    def.name,
                    used,
                    def.ceiling,
                    def.cap_ip,
                    s.used_max_min,
                    s.foreign_max_min,
                    ban,
                    ts
                ));
                s.used_max_min = 0;
                s.foreign_max_min = 0;
            }
        }
        (
            json!({"t": ts, "rows": rows, "lat": lat, "venues": ven}),
            lines,
        )
    }
}

// ---------------- HTTP routes ----------------

async fn serve_rpc(
    State(r): State<Arc<Relay>>,
    Path((lane, caller, chain)): Path<(String, String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(lane) = Lane::parse(&lane) else {
        return (StatusCode::NOT_FOUND, "{\"error\":\"lane\"}").into_response();
    };
    if h.contains_key("authorization") || h.contains_key("drpc-key") {
        return (StatusCode::FORBIDDEN, "{\"error\":\"keyed_not_relayed\"}").into_response();
    }
    let max_wait = h
        .get("x-max-wait")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<f64>().ok());
    let a = r
        .rpc_handle(lane, &clean_caller(&caller), &chain, &body, max_wait)
        .await;
    let mut resp = (
        StatusCode::from_u16(a.status).unwrap_or(StatusCode::BAD_GATEWAY),
        a.body,
    )
        .into_response();
    let hd = resp.headers_mut();
    hd.insert("content-type", HeaderValue::from_static("application/json"));
    hd.insert("x-relay", HeaderValue::from_static(a.how));
    if let Some(v) = a.upstream.and_then(|u| HeaderValue::from_str(&u).ok()) {
        hd.insert("x-rpc-upstream", v);
    }
    resp
}

fn parse_u64_hdr(headers: &reqwest::header::HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn parse_f64_hdr(headers: &reqwest::header::HeaderMap, name: &str) -> Option<f64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite())
}

fn has_auth_header(h: &HeaderMap) -> bool {
    const AUTH_HEADERS: &[&str] = &[
        "x-mbx-apikey",
        "authorization",
        "x-api-key",
        "api-key",
        "access-key",
        "access-sign",
        "access-signature",
        "access-nonce",
        "access-timestamp",
    ];
    AUTH_HEADERS.iter().any(|k| h.contains_key(*k))
}

async fn serve(
    State(r): State<Arc<Relay>>,
    Path((lane, caller, venue, rest)): Path<(String, String, String, String)>,
    RawQuery(q): RawQuery,
    h: HeaderMap,
) -> Response {
    let Some(lane) = Lane::parse(&lane) else {
        return (StatusCode::NOT_FOUND, "{\"error\":\"lane\"}").into_response();
    };
    if has_auth_header(&h) {
        return (StatusCode::FORBIDDEN, "{\"error\":\"keyed_not_relayed\"}").into_response();
    }
    let max_wait = h
        .get("x-max-wait")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<f64>().ok());
    let path = format!("/{}", rest.trim_start_matches('/'));
    let ans = r
        .handle(
            lane,
            &clean_caller(&caller),
            &venue,
            &path,
            q.as_deref().unwrap_or(""),
            max_wait,
        )
        .await;
    let (code, how, body, retry) = match ans {
        Answer::Body(how, b) => (StatusCode::OK, how, b, 0.0),
        Answer::Fail(f) => {
            let body = f.body.clone().unwrap_or_else(|| {
                Bytes::from(json!({"error": f.reason, "retry_after": f.retry_after}).to_string())
            });
            (
                StatusCode::from_u16(f.status).unwrap_or(StatusCode::BAD_GATEWAY),
                "fail",
                body,
                f.retry_after,
            )
        }
    };
    let mut resp = (code, body).into_response();
    let hd = resp.headers_mut();
    hd.insert("content-type", HeaderValue::from_static("application/json"));
    hd.insert("x-relay", HeaderValue::from_static(how));
    if retry > 0.0 {
        if let Ok(v) = HeaderValue::from_str(&format!("{}", retry.ceil() as u64)) {
            hd.insert("retry-after", v);
        }
    }
    resp
}

pub fn router(r: Arc<Relay>) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/stats",
            get(|State(r): State<Arc<Relay>>| async move { axum::Json(r.status()) }),
        )
        .route("/{lane}/{caller}/rpc/{chain}", post(serve_rpc))
        .route("/{lane}/{caller}/{venue}/{*rest}", get(serve))
        .with_state(r)
}

#[cfg(test)]
mod mem_budget_tests {
    /// Closed-candle store (~350 B/bar) plus response cache must stay under 900 MiB.
    #[test]
    fn candle_and_body_cache_fit_under_900mb() {
        let r = super::Relay::new(vec![], None);
        let candles = super::CANDLE_CAP * 350;
        assert!(candles + r.cache_cap_bytes < 900 << 20);
        const { assert!(super::SERIES_KEEP * 100 <= super::CANDLE_CAP) };
    }
}
