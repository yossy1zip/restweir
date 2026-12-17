use axum::{extract::RawQuery, http::StatusCode, response::IntoResponse, routing::get, Router};
use restweir::{klines_span, parse_query, router, venues, Relay, VenueDef};
use std::sync::{
    atomic::{AtomicI64, AtomicU16, AtomicU64, Ordering},
    Arc,
};

#[derive(Clone)]
struct Up {
    calls: Arc<AtomicU64>,
    status: Arc<AtomicU16>,
    used: Arc<AtomicU64>,
    last_q: Arc<std::sync::Mutex<String>>,
    /// Simulates an upstream immediately after a minute boundary before the new open candle exists.
    no_open: Arc<std::sync::atomic::AtomicBool>,
    /// Status override for bitbank `/tickers` (0 means inherit `status`) and `/tickers` call counter.
    tickers_status: Arc<AtomicU16>,
    tickers_calls: Arc<AtomicU64>,
    /// Optional bitFlyer rate-limit headers (`< 0` omits the header).
    bfl_rem: Arc<AtomicI64>,
    bfl_period: Arc<AtomicI64>,
    bfl_reset: Arc<AtomicI64>,
    /// Artificial upstream latency in milliseconds (defaults to 30ms).
    delay_ms: Arc<AtomicU64>,
}

/// Compact fixed fixtures modeled on real public responses from bitFlyer and Coincheck.
const BFL_TICKER_JSON: &str = r#"{"product_code":"BTC_JPY","state":"RUNNING","timestamp":"2026-01-01T00:00:03.327","tick_id":1000,"best_bid":7418700.0,"best_ask":7420000.0,"best_bid_size":0.001,"best_ask_size":0.00099,"total_bid_depth":181.65879422,"total_ask_depth":110.61457609,"market_bid_size":0.0,"market_ask_size":0.0,"ltp":7420000.0,"volume":2632.14017247,"volume_by_product":408.33477765}"#;
const BFL_BOARD_JSON: &str = r#"{"mid_price":7419350.0,"bids":[{"price":7418700.0,"size":0.001},{"price":7417477.0,"size":0.002023}],"asks":[{"price":7420000.0,"size":0.00099},{"price":7421000.0,"size":0.02}]}"#;
const BFL_EXECUTIONS_JSON: &str = r#"[{"id":1000000002,"side":"BUY","price":7420000.0,"size":0.00001,"exec_date":"2026-01-01T00:00:02.1"},{"id":1000000001,"side":"BUY","price":7418700.0,"size":0.001,"exec_date":"2026-01-01T00:00:02.1"}]"#;
const BFL_MARKETS_JSON: &str = r#"[{"product_code":"BTC_JPY","market_type":"Spot"},{"product_code":"ETH_JPY","market_type":"Spot"},{"product_code":"FX_BTC_JPY","market_type":"FX"}]"#;
const BFL_HEALTH_JSON: &str = r#"{"status":"NORMAL"}"#;
const BFL_CHATS_JSON: &str =
    r#"[{"nickname":"user1","message":"ok","date":"2026-01-01T00:00:03.0"}]"#;

const CCK_TICKER_JSON: &str = r#"{"last":7417668.0,"bid":7417787.0,"ask":7417952.0,"high":7473272.0,"low":6896000.0,"volume":1104.56002163,"timestamp":1767225600}"#;
const CCK_ORDER_BOOKS_JSON: &str = r#"{"asks":[["7420925.0","0.0267"],["7421036.0","0.0067"]],"bids":[["7417787.0","0.05"],["7417000.0","0.12"]]}"#;
const CCK_TRADES_JSON: &str = r#"{"success":true,"pagination":{"limit":5,"order":"desc","starting_after":null,"ending_before":null},"data":[{"id":100000001,"amount":"0.00431003","rate":"7424391.0","pair":"btc_jpy","order_type":"sell","created_at":"2026-01-01T00:00:02.000Z"}]}"#;
const CCK_RATE_JSON: &str = r#"{"rate":"7420777.0"}"#;
const CCK_EXCHANGE_STATUS_JSON: &str = r#"{"exchange_status":[{"pair":"btc_jpy","status":"available","timestamp":1767225604,"availability":{"order":true,"market_order":true,"cancel":true}}]}"#;

/// Synthetic bitbank `/tickers` payload (`btc_jpy`, `xrp_jpy`, `eth_jpy`).
fn bbk_tickers_body() -> String {
    let it = |p: &str, last: &str| {
        format!(
            "{{\"pair\":\"{p}\",\"sell\":\"{last}\",\"buy\":\"{last}\",\"open\":\"1\",\"high\":\"2\",\"low\":\"0.5\",\"last\":\"{last}\",\"vol\":\"10.5\",\"timestamp\":1797511021485}}"
        )
    };
    format!(
        "{{\"success\":1,\"data\":[{},{},{}]}}",
        it("btc_jpy", "7416119"),
        it("xrp_jpy", "312.5"),
        it("eth_jpy", "481000")
    )
}

fn now_ms() -> i64 {
    (restweir::now_s() * 1000.0) as i64
}

/// Build deterministic 1m klines rows for open times in `first..=last` (ms).
fn kl_rows(sym_n: usize, first: i64, last: i64) -> String {
    let w = 60_000i64;
    let mut v = vec![];
    let mut t = first;
    while t <= last {
        let c = format!("{}.{:02}", 100 + (t / w) % 50 + sym_n as i64, (t / w) % 100);
        v.push(format!(
            "[{t},\"100.0\",\"101.0\",\"99.0\",\"{c}\",\"12.5\",{},\"1250.0\",7,\"6.0\",\"600.0\",\"0\"]",
            t + w - 1
        ));
        t += w;
    }
    format!("[{}]", v.join(","))
}

/// Build synthetic Binance-style klines ending at the current open bar (`limit` rows).
fn klines(sym_n: usize, limit: i64) -> String {
    let w = 60_000i64;
    let open = now_ms() / w * w;
    kl_rows(sym_n, open - (limit - 1) * w, open)
}

/// Synthetic upstream matching Binance `startTime`/`endTime`/`limit` semantics.
fn klines_q(pq: &std::collections::BTreeMap<String, String>) -> String {
    klines_q_lag(pq, false)
}

fn klines_q_lag(pq: &std::collections::BTreeMap<String, String>, no_open: bool) -> String {
    let w = 60_000i64;
    let n: i64 = pq.get("limit").and_then(|x| x.parse().ok()).unwrap_or(500);
    let open = now_ms() / w * w - if no_open { w } else { 0 };
    let end_last = pq
        .get("endTime")
        .and_then(|x| x.parse::<i64>().ok())
        .map(|e| e / w * w)
        .unwrap_or(open)
        .min(open);
    match pq.get("startTime").and_then(|x| x.parse::<i64>().ok()) {
        Some(s) => {
            let first = (s + w - 1) / w * w;
            kl_rows(0, first, end_last.min(first + (n - 1) * w))
        }
        None => kl_rows(0, end_last - (n - 1) * w, end_last),
    }
}

async fn fake(up: Up) -> String {
    let app = Router::new().fallback(get(move |uri: axum::http::Uri, RawQuery(q): RawQuery| {
        let up = up.clone();
        async move {
            up.calls.fetch_add(1, Ordering::SeqCst);
            if uri.path() == "/tickers" {
                up.tickers_calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                let ts = up.tickers_status.load(Ordering::SeqCst);
                if ts != 0 {
                    return (
                        StatusCode::from_u16(ts).unwrap(),
                        "{\"success\":0,\"data\":{\"code\":10000}}".to_string(),
                    )
                        .into_response();
                }
                return (StatusCode::OK, bbk_tickers_body()).into_response();
            }
            let q = q.unwrap_or_default();
            *up.last_q.lock().unwrap() = q.clone();
            let delay = up.delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
            let s = up.status.load(Ordering::SeqCst);
            let used = up.used.fetch_add(5, Ordering::SeqCst) + 5;
            let pq = parse_query(&q);
            let p = uri.path();
            let body = if s == 400 {
                "{\"code\":-1121,\"msg\":\"Invalid symbol.\"}".to_string()
            } else if pq.contains_key("interval") {
                klines_q_lag(&pq, up.no_open.load(Ordering::SeqCst))
            } else if p == "/v1/getticker" || p == "/v1/ticker" {
                BFL_TICKER_JSON.to_string()
            } else if p == "/v1/getboard" || p == "/v1/board" {
                BFL_BOARD_JSON.to_string()
            } else if p == "/v1/getexecutions" || p == "/v1/executions" {
                BFL_EXECUTIONS_JSON.to_string()
            } else if p == "/v1/markets" || p == "/v1/getmarkets" {
                BFL_MARKETS_JSON.to_string()
            } else if p == "/v1/gethealth" {
                BFL_HEALTH_JSON.to_string()
            } else if p == "/v1/getchats" {
                BFL_CHATS_JSON.to_string()
            } else if p == "/api/ticker" {
                CCK_TICKER_JSON.to_string()
            } else if p == "/api/order_books" {
                CCK_ORDER_BOOKS_JSON.to_string()
            } else if p == "/api/trades" {
                CCK_TRADES_JSON.to_string()
            } else if p.starts_with("/api/rate/") {
                CCK_RATE_JSON.to_string()
            } else if p == "/api/exchange_status" {
                CCK_EXCHANGE_STATUS_JSON.to_string()
            } else {
                "{\"ok\":1}".to_string()
            };
            let mut r = (StatusCode::from_u16(s).unwrap(), body).into_response();
            r.headers_mut()
                .insert("x-mbx-used-weight-1m", used.to_string().parse().unwrap());
            let rem = up.bfl_rem.load(Ordering::SeqCst);
            if rem >= 0 {
                r.headers_mut()
                    .insert("x-ratelimit-remaining", rem.to_string().parse().unwrap());
            }
            let per = up.bfl_period.load(Ordering::SeqCst);
            if per >= 0 {
                r.headers_mut()
                    .insert("x-ratelimit-period", per.to_string().parse().unwrap());
            }
            let rst = up.bfl_reset.load(Ordering::SeqCst);
            if rst >= 0 {
                r.headers_mut()
                    .insert("x-ratelimit-reset", rst.to_string().parse().unwrap());
            }
            if s == 429 || s == 418 {
                r.headers_mut().insert("retry-after", "3".parse().unwrap());
            }
            r
        }
    }));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{a}")
}

fn defs(base: &str) -> Vec<VenueDef> {
    venues()
        .into_iter()
        .map(|mut v| {
            v.base = base.to_string();
            v
        })
        .collect()
}

async fn start(base: &str, dir: Option<std::path::PathBuf>) -> (String, Arc<Relay>) {
    let relay = Relay::new(defs(base), dir);
    let r2 = relay.clone();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, router(r2)).await.unwrap() });
    (format!("http://{a}"), relay)
}

fn mk() -> Up {
    Up {
        calls: Arc::new(AtomicU64::new(0)),
        status: Arc::new(AtomicU16::new(200)),
        used: Arc::new(AtomicU64::new(0)),
        last_q: Arc::new(std::sync::Mutex::new(String::new())),
        no_open: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        tickers_status: Arc::new(AtomicU16::new(0)),
        tickers_calls: Arc::new(AtomicU64::new(0)),
        bfl_rem: Arc::new(AtomicI64::new(-1)),
        bfl_period: Arc::new(AtomicI64::new(-1)),
        bfl_reset: Arc::new(AtomicI64::new(-1)),
        delay_ms: Arc::new(AtomicU64::new(30)),
    }
}

#[tokio::test]
async fn coalesce_cache_and_signed_block() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();
    let mut hs = vec![];
    for i in 0..10 {
        let c = c.clone();
        let u = format!("{relay}/research/t{i}/bnf/fapi/v1/premiumIndex?symbol=BTCUSDT");
        hs.push(tokio::spawn(async move {
            c.get(u).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        1,
        "10 identical concurrent requests should coalesce into 1 upstream call"
    );
    let r = c
        .get(format!(
            "{relay}/paper/x/bnf/fapi/v1/premiumIndex?symbol=BTCUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-relay"], "hit");
    let r = c
        .get(format!(
            "{relay}/live/x/bnf/fapi/v1/account?timestamp=1&signature=ab"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    for hdr in [
        "X-MBX-APIKEY",
        "Authorization",
        "X-API-KEY",
        "ACCESS-KEY",
        "ACCESS-SIGN",
        "ACCESS-SIGNATURE",
        "ACCESS-NONCE",
        "ACCESS-TIMESTAMP",
    ] {
        let r = c
            .get(format!("{relay}/live/x/bnf/fapi/v1/ticker/price?symbol=X"))
            .header(hdr, "k")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "auth header {hdr} must be rejected");
    }
    let r = c
        .get(format!("{relay}/nolane/x/bnf/fapi/v1/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
}

#[tokio::test]
async fn ban_on_429_stops_all_lanes_and_persists() {
    let up = mk();
    let base = fake(up.clone()).await;
    let dir = std::env::temp_dir().join(format!("restweir_test_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _ = std::fs::remove_file(dir.join("ban.json"));
    let (relay, r) = start(&base, Some(dir.clone())).await;
    let c = reqwest::Client::new();
    up.status.store(429, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/research/x/bnf/fapi/v1/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    let n = up.calls.load(Ordering::SeqCst);
    up.status.store(200, Ordering::SeqCst);
    // Live lane and different paths are also paused during the ban (min_ban_429 = 60s).
    let res = c
        .get(format!(
            "{relay}/live/x/bnf/fapi/v1/ticker/price?symbol=BTCUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers().get("retry-after").is_some());
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        n,
        "no upstream traffic during ban"
    );
    assert!(r.banned_for("bnf") > 50.0);
    // Other venues (e.g. spot) remain unaffected.
    let res = c
        .get(format!("{relay}/live/x/bns/api/v3/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    // Ban state persists across relay restarts via ban.json.
    let (relay2, r2) = start(&base, Some(dir.clone())).await;
    assert!(r2.banned_for("bnf") > 50.0);
    let res = c
        .get(format!("{relay2}/signal/x/bnf/fapi/v1/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ceiling_by_lane_and_header() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();
    // Upstream header reports 1400 IP-wide weight used (out-of-band traffic).
    up.used.store(1395, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/research/x/bnf/fapi/v1/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    // Research floor (5% = 95) allows research up to the signal ceiling (1615).
    let res = c
        .get(format!("{relay}/research/x/bnf/fapi/v1/ping"))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        200,
        "research within floor passes up to signal ceiling"
    );
    up.used.store(1700, Ordering::SeqCst);
    let res = c
        .get(format!(
            "{relay}/live/x/bnf/fapi/v1/premiumIndex?symbol=BTCUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "live passes up to full ceiling");
    let res = c
        .get(format!(
            "{relay}/research/x/bnf/fapi/v1/premiumIndex?symbol=ETHUSDT"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429, "research stops above signal ceiling");
    let st = r.venue_status();
    assert!(st["bnf"]["buckets"]["weight_1m"]["used"].as_u64().unwrap() >= 1700);
}

#[test]
fn research_floor_is_five_percent_min_one() {
    assert_eq!(restweir::research_floor(1900), 95);
    assert_eq!(restweir::research_floor(300), 15);
    assert_eq!(restweir::research_floor(10), 1);
}

#[tokio::test]
async fn klines_store_serves_tail_same_bytes() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();
    let u = format!("{relay}/signal/a/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=1500");
    let first = c.get(&u).send().await.unwrap().text().await.unwrap();
    assert_eq!(up.calls.load(Ordering::SeqCst), 1);
    // Wait past the signal TTL (2s); next query should assemble from closed store + short tail.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let res = c
        .get(format!(
            "{relay}/research/b/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=1500"
        ))
        .send()
        .await
        .unwrap();
    let how = res.headers()["x-relay"].to_str().unwrap().to_string();
    let second = res.text().await.unwrap();
    assert_eq!(how, "store");
    assert!(
        up.last_q.lock().unwrap().contains("limit="),
        "only tail should be fetched"
    );
    let lq = parse_query(&up.last_q.lock().unwrap());
    let k: i64 = lq["limit"].parse().unwrap();
    assert!(k < 100, "tail should be small, got k={k}");
    // Assembled response must match a direct limit=1500 upstream call byte-for-byte.
    assert_eq!(
        second,
        klines(0, 1500),
        "stored bars + tail == full upstream"
    );
    assert_eq!(first.len(), second.len());
    // Smaller limits are also satisfied from the store.
    let res = c
        .get(format!(
            "{relay}/paper/c/bnf/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=300"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.text().await.unwrap(), klines(0, 300));
    let st = r.status();
    assert!(st["lanes"]["research"]["saved"].as_u64().unwrap() >= 9);
}

#[tokio::test]
async fn bitbank_ticker_coalesces_same_second() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();
    let mut hs = vec![];
    for i in 0..12 {
        let c = c.clone();
        let u = format!("{relay}/signal/worker_{i}/bbk/xrp_jpy/ticker");
        hs.push(tokio::spawn(async move {
            c.get(u).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        1,
        "12 concurrent ticker calls should hit upstream once"
    );
    assert_eq!(
        up.tickers_calls.load(Ordering::SeqCst),
        1,
        "single-pair tickers are populated from one /tickers fetch"
    );
    // Another pair in the same TTL window is served from cache in the exact single-pair shape (no `pair` field).
    let r = c
        .get(format!("{relay}/signal/x/bbk/eth_jpy/ticker"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-relay"], "hit");
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(
        v,
        serde_json::json!({"success":1,"data":{"sell":"481000","buy":"481000","open":"1","high":"2","low":"0.5","last":"481000","vol":"10.5","timestamp":1797511021485u64}})
    );
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        1,
        "other pairs reuse the cached /tickers split"
    );
    // Pairs missing from `/tickers` fall through to the single-pair endpoint without refetching `/tickers`.
    let r = c
        .get(format!("{relay}/signal/x/bbk/zzz_jpy/ticker"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "{\"ok\":1}");
    assert_eq!(
        up.tickers_calls.load(Ordering::SeqCst),
        1,
        "missing pair should not trigger a fresh /tickers fetch inside TTL"
    );
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        2,
        "missing pair falls back to single-pair endpoint"
    );
}

#[tokio::test]
async fn bitbank_tickers_404_falls_back_to_single() {
    let up = mk();
    up.tickers_status.store(404, Ordering::SeqCst);
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();
    let mut hs = vec![];
    for i in 0..6 {
        let c = c.clone();
        let u = format!("{relay}/live/ticker_client_{i}/bbk/btc_jpy/ticker");
        hs.push(tokio::spawn(async move {
            let r = c.get(u).send().await.unwrap();
            (r.status(), r.text().await.unwrap())
        }));
    }
    for h in hs {
        let (st, b) = h.await.unwrap();
        assert_eq!(st, 200);
        assert_eq!(b, "{\"ok\":1}");
    }
    assert_eq!(up.tickers_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        2,
        "1 failed /tickers call + 1 coalesced single-pair fallback"
    );
    let r = c
        .get(format!("{relay}/live/x/bbk/eth_jpy/ticker"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        up.tickers_calls.load(Ordering::SeqCst),
        1,
        "/tickers is skipped during cooldown after 404"
    );
    assert_eq!(up.calls.load(Ordering::SeqCst), 3);
    // 5xx follows the same fallback behavior.
    let up = mk();
    up.tickers_status.store(503, Ordering::SeqCst);
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let r = c
        .get(format!("{relay}/signal/x/bbk/xrp_jpy/ticker"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "{\"ok\":1}");
}

#[test]
fn bbk_split_tickers_shape() {
    use restweir::{bbk_split_tickers, bbk_ticker_pair};
    assert_eq!(bbk_ticker_pair("/btc_jpy/ticker"), Some("btc_jpy"));
    assert_eq!(bbk_ticker_pair("/btc_jpy/depth"), None);
    assert_eq!(bbk_ticker_pair("/tickers"), None);
    assert_eq!(bbk_ticker_pair("/a/b/ticker"), None);
    let parts = bbk_split_tickers(bbk_tickers_body().as_bytes()).unwrap();
    assert_eq!(parts.len(), 3);
    let v: serde_json::Value = serde_json::from_slice(&parts[0].1).unwrap();
    assert_eq!(parts[0].0, "btc_jpy");
    assert!(v["data"].get("pair").is_none());
    assert_eq!(v["data"]["last"], "7416119");
    assert!(bbk_split_tickers(b"{\"ok\":1}").is_none());
    assert!(bbk_split_tickers(b"{\"success\":0,\"data\":{\"code\":10000}}").is_none());
}

#[test]
fn klines_span_follows_binance() {
    let w = 60_000i64;
    let t = 1_796_342_400_000i64;
    let now = t + 86_400_000;
    let q = |s: &str| parse_query(s);
    assert_eq!(
        klines_span(&q(&format!("limit=3&endTime={}", t + 30_000)), w, now, 1500),
        Some((t - 120_000, t))
    );
    assert_eq!(
        klines_span(
            &q(&format!("limit=3&startTime={}", t + 30_000)),
            w,
            now,
            1500
        ),
        Some((t + 60_000, t + 180_000))
    );
    assert_eq!(
        klines_span(
            &q(&format!(
                "limit=5&startTime={}&endTime={}",
                t + 30_000,
                t + 150_000
            )),
            w,
            now,
            1500
        ),
        Some((t + 60_000, t + 120_000))
    );
    assert_eq!(
        klines_span(
            &q(&format!("limit=2&startTime={}&endTime={}", t, t + 600_000)),
            w,
            now,
            1500
        ),
        Some((t, t + 60_000))
    );
    // Future endTime clamps to current bar; over-limit or empty spans return None.
    assert_eq!(
        klines_span(
            &q(&format!("limit=2&endTime={}", now + 3_600_000)),
            w,
            now,
            1500
        ),
        Some((now - w, now))
    );
    assert_eq!(klines_span(&q("limit=1501"), w, now, 1500), None);
    assert_eq!(
        klines_span(
            &q(&format!("limit=5&startTime={}", now + 120_000)),
            w,
            now,
            1500
        ),
        None
    );
}

#[tokio::test]
async fn klines_store_serves_endtime_pages() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();
    let w = 60_000i64;
    let get = |caller: &str, qs: String| {
        let c = c.clone();
        let u =
            format!("{relay}/signal/{caller}/bnf/fapi/v1/klines?symbol=ETHUSDT&interval=1m&{qs}");
        async move {
            let res = c.get(u).send().await.unwrap();
            let how = res.headers()["x-relay"].to_str().unwrap().to_string();
            (how, res.text().await.unwrap())
        }
    };
    // First caller fetches two pages (1500 + 900) upstream.
    let e1 = now_ms();
    let (_, p1) = get("a", format!("limit=1500&endTime={e1}")).await;
    let head1: i64 = serde_json::from_str::<Vec<serde_json::Value>>(&p1).unwrap()[0][0]
        .as_i64()
        .unwrap();
    let (_, p2) = get("a", format!("limit=900&endTime={}", head1 - 1)).await;
    assert_eq!(up.calls.load(Ordering::SeqCst), 2);
    assert_eq!(p2, kl_rows(0, head1 - 900 * w, head1 - w));
    // Second caller with different endTime and limit fetches only the tail upstream.
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let e2 = now_ms();
    let want = klines_q(&parse_query(&format!("limit=1200&endTime={e2}")));
    let (how, b) = get("b", format!("limit=1200&endTime={e2}")).await;
    assert_eq!(how, "store");
    assert_eq!(
        b, want,
        "stored bars + tail matches direct upstream response"
    );
    assert_eq!(up.calls.load(Ordering::SeqCst), 3);
    let k: i64 = parse_query(&up.last_q.lock().unwrap())["limit"]
        .parse()
        .unwrap();
    assert!(
        k < 100 && !up.last_q.lock().unwrap().contains("endTime"),
        "tail fetch omits endTime and requests only recent k bars"
    );
    // Third caller with another endTime reuses the cached tail (0 upstream calls).
    let e3 = now_ms();
    let (how, b) = get("c", format!("limit=300&endTime={e3}")).await;
    assert_eq!(how, "store");
    assert_eq!(
        b,
        klines_q(&parse_query(&format!("limit=300&endTime={e3}")))
    );
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        3,
        "tail is reused within TTL"
    );
    // Historical closed page needs 0 upstream calls.
    let (how, b) = get("d", format!("limit=500&endTime={}", head1 - 1)).await;
    assert_eq!(how, "store");
    assert_eq!(b, kl_rows(0, head1 - 500 * w, head1 - w));
    // Range bounded by both startTime and endTime.
    let s0 = head1 - 600 * w + 1234;
    let (how, b) = get(
        "e",
        format!("limit=1500&startTime={s0}&endTime={}", head1 + 100 * w),
    )
    .await;
    assert_eq!(how, "store");
    assert_eq!(b, kl_rows(0, head1 - 599 * w, head1 + 100 * w));
    assert_eq!(up.calls.load(Ordering::SeqCst), 3);
    // Query newer than the store (recently closed bar) is served from the cached tail.
    let open = now_ms() / w * w;
    let (how, b) = get(
        "g",
        format!("limit=1500&startTime={}&endTime={}", open - w, open - 1),
    )
    .await;
    assert_eq!(how, "store");
    assert_eq!(b, kl_rows(0, open - w, open - w));
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        3,
        "tail reused for recent bar"
    );
    // Older range before store head misses and grows the store.
    let (how, _) = get("f", format!("limit=100&endTime={}", head1 - 2000 * w)).await;
    assert_eq!(how, "miss");
    let st = r.status();
    assert!(st["lanes"]["signal"]["store"].as_u64().unwrap() >= 4);
}

#[tokio::test]
async fn klines_store_minute_head_without_open_candle() {
    // Right after a bar boundary, upstream may not have published the new open candle yet.
    // The store should match upstream's shifted view without falling back to a full fetch.
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();
    let u = |caller: &str, qs: &str| {
        format!("{relay}/signal/{caller}/bnf/fapi/v1/klines?symbol=SOLUSDT&interval=1m&{qs}")
    };
    let _ = c
        .get(u("a", "limit=1500"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(up.calls.load(Ordering::SeqCst), 1);
    up.no_open.store(true, Ordering::SeqCst);
    for (caller, qs) in [
        ("b", "limit=1400".to_string()),
        ("c", format!("limit=700&endTime={}", now_ms() + 5_000)),
    ] {
        let want = klines_q_lag(&parse_query(&qs), true);
        let res = c.get(u(caller, &qs)).send().await.unwrap();
        assert_eq!(res.headers()["x-relay"], "store", "{caller}");
        assert_eq!(
            res.text().await.unwrap(),
            want,
            "matches upstream minute-boundary response for {caller}"
        );
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        2,
        "1 tail fetch shared across both callers"
    );
}

#[tokio::test]
async fn bad_symbol_400_remembered_without_weight() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();
    up.status.store(400, Ordering::SeqCst);
    let res = c
        .get(format!(
            "{relay}/research/x/bnf/fapi/v1/klines?symbol=NOPEUSDT&interval=1m&limit=5"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    assert!(res.text().await.unwrap().contains("-1121"));
    let n = up.calls.load(Ordering::SeqCst);
    let w0 = r.venue_status()["bnf"]["buckets"]["weight_1m"]["own"]
        .as_u64()
        .unwrap();
    up.status.store(200, Ordering::SeqCst);
    // Repeated queries for the same invalid symbol return 400 immediately without spending weight.
    for u in [
        "klines?symbol=NOPEUSDT&interval=1m&limit=500&startTime=1",
        "premiumIndex?symbol=NOPEUSDT",
    ] {
        let t = std::time::Instant::now();
        let res = c
            .get(format!("{relay}/research/x/bnf/fapi/v1/{u}"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400);
        assert!(t.elapsed().as_millis() < 20);
        assert!(res.text().await.unwrap().contains("Invalid symbol"));
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        n,
        "cached invalid symbol should not hit upstream"
    );
    assert_eq!(
        r.venue_status()["bnf"]["buckets"]["weight_1m"]["own"]
            .as_u64()
            .unwrap(),
        w0
    );
    // Other venues and valid symbols are unaffected.
    let res = c
        .get(format!(
            "{relay}/research/x/bns/api/v3/ticker/price?symbol=NOPEUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let res = c
        .get(format!(
            "{relay}/research/x/bnf/fapi/v1/premiumIndex?symbol=BTCUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    // Once TTL expires, the symbol is re-queried upstream (so newly listed symbols are picked up).
    r.bad_sym
        .lock()
        .unwrap()
        .values_mut()
        .for_each(|e| e.0 -= 601.0);
    let res = c
        .get(format!(
            "{relay}/research/x/bnf/fapi/v1/premiumIndex?symbol=NOPEUSDT"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
}

// ---------------- Lighter public GET allowlist & WAF 405 cooldown ----------------

#[tokio::test]
async fn lighter_routes_public_get_and_rejects_private() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();
    // Allowlisted public paths pass through.
    for p in [
        "api/v1/orderBooks",
        "api/v1/orderBookDetails?market_id=1",
        "api/v1/orderBookOrders?market_id=1&limit=20",
        "api/v1/candlesticks?market_id=1&resolution=1m",
        "api/v1/funding-rates",
        "api/v1/announcement",
        "api/v1/announcements",
    ] {
        let r = c
            .get(format!("{relay}/signal/x/lighter/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{p}");
    }
    assert_eq!(up.calls.load(Ordering::SeqCst), 7);
    // Private and write paths are rejected with 403 without hitting upstream.
    for p in [
        "api/v1/account?by=index&value=1",
        "api/v1/accountsByL1Address?l1_address=0x0",
        "api/v1/apikeys?account_index=1",
        "api/v1/nextNonce?account_index=1&api_key_index=0",
        "api/v1/sendTx",
        "api/v1/sendTxBatch",
        "api/v1/transfer",
        "api/v1/orderBooks/../account",
    ] {
        let r = c
            .get(format!("{relay}/live/x/lighter/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "{p}");
    }
    // Auth or signature query params are rejected even on public paths.
    for q in ["auth=abc", "authorization=abc", "signature=ab", "api_key=k"] {
        let r = c
            .get(format!("{relay}/live/x/lighter/api/v1/orderBooks?{q}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "{q}");
    }
    let r = c
        .get(format!("{relay}/live/x/lighter/api/v1/orderBooks"))
        .header("Authorization", "tok")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    // Non-GET methods are not accepted on exchange routes.
    let r = c
        .post(format!("{relay}/live/x/lighter/api/v1/sendTx"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert!(r.status() == 405 || r.status() == 404);
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        7,
        "rejected requests must never reach upstream"
    );
    assert_eq!(
        venues().iter().find(|v| v.key == "lighter").unwrap().base,
        "https://mainnet.zklighter.elliot.ai"
    );
    assert_eq!(
        venues()
            .iter()
            .find(|v| v.key == "lighter")
            .unwrap()
            .buckets[0]
            .ceiling,
        35
    );
}

#[tokio::test]
async fn lighter_short_ttl_cache_and_rate_cap() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();
    let mut hs = vec![];
    for i in 0..8 {
        let c = c.clone();
        let u = format!("{relay}/paper/c{i}/lighter/api/v1/orderBookDetails?market_id=1");
        hs.push(tokio::spawn(async move {
            c.get(u).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        1,
        "8 concurrent requests coalesce into 1 upstream call"
    );
    let res = c
        .get(format!(
            "{relay}/signal/x/lighter/api/v1/orderBookDetails?market_id=1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "hit");
    let res = c
        .get(format!(
            "{relay}/signal/x/lighter/api/v1/orderBookDetails?market_id=2"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.headers()["x-relay"],
        "miss",
        "distinct query hits upstream"
    );
    assert_eq!(up.calls.load(Ordering::SeqCst), 2);
    // Expire cache entries to verify refetch.
    {
        let mut cache = r.cache.lock().unwrap();
        for e in cache.values_mut() {
            e.at -= 60.0;
        }
    }
    let res = c
        .get(format!(
            "{relay}/signal/x/lighter/api/v1/orderBookDetails?market_id=1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "miss");
    // Research ceiling is 35 * 0.35 = 12 requests/min.
    let n0 = up.calls.load(Ordering::SeqCst);
    let mut ok = 0;
    for i in 100..140 {
        let res = c
            .get(format!(
                "{relay}/research/x/lighter/api/v1/orderBookDetails?market_id={i}"
            ))
            .header("x-max-wait", "0")
            .send()
            .await
            .unwrap();
        if res.status() == 200 {
            ok += 1;
        } else {
            assert_eq!(res.status(), 429);
        }
    }
    let used = up.calls.load(Ordering::SeqCst) - n0;
    assert!(used <= 12, "must not exceed 1m lane ceiling: {used}");
    assert_eq!(ok as u64, used);
}

#[tokio::test]
async fn lighter_405_waf_ban_blocks_then_releases_with_backoff() {
    let up = mk();
    let base = fake(up.clone()).await;
    let dir = std::env::temp_dir().join(format!("restweir_test405_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _ = std::fs::remove_file(dir.join("ban.json"));
    let (relay, r) = start(&base, Some(dir.clone())).await;
    let c = reqwest::Client::new();
    // First 405 triggers immediate 120s cooldown and returns 429 + Retry-After.
    up.status.store(405, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/live/x/lighter/api/v1/orderBooks"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers().get("retry-after").is_some());
    let b = r.banned_for("lighter");
    assert!(b > 110.0 && b <= 120.5, "initial ban should be 120s: {b}");
    assert_eq!(r.venue_status()["lighter"]["ban_code"], 405);
    let n = up.calls.load(Ordering::SeqCst);
    assert_eq!(n, 1);
    up.status.store(200, Ordering::SeqCst);
    // Zero upstream calls across all lanes during cooldown.
    for (lane, p) in [
        ("live", "api/v1/orderBookDetails?market_id=1"),
        ("signal", "api/v1/funding-rates"),
        ("research", "api/v1/candlesticks?market_id=1"),
    ] {
        let res = c
            .get(format!("{relay}/{lane}/x/lighter/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 429, "{lane}");
    }
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        n,
        "no upstream traffic during ban"
    );
    // Other venues remain unaffected.
    let res = c
        .get(format!("{relay}/live/x/bns/api/v3/time"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    // Ban persists across restarts.
    let (relay2, r2) = start(&base, Some(dir.clone())).await;
    assert!(r2.banned_for("lighter") > 100.0);
    let res = c
        .get(format!("{relay2}/signal/x/lighter/api/v1/orderBooks"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    // Once cooldown expires, 2xx succeeds and resets consecutive strike count.
    r.venues["lighter"].ban.lock().unwrap().until = restweir::now_s() - 1.0;
    let res = c
        .get(format!("{relay}/live/x/lighter/api/v1/orderBooks"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(r.venues["lighter"].ban.lock().unwrap().strikes, 0);
    // Consecutive 405s back off exponentially: 120 -> 240 -> 480 -> 900 (capped).
    up.status.store(405, Ordering::SeqCst);
    let mut seen = vec![];
    for i in 0..5 {
        r.venues["lighter"].ban.lock().unwrap().until = restweir::now_s() - 1.0;
        let res = c
            .get(format!(
                "{relay}/live/x/lighter/api/v1/orderBookDetails?market_id={i}"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 429);
        seen.push(r.banned_for("lighter").round() as i64);
    }
    assert_eq!(seen, vec![120, 240, 480, 900, 900], "{seen:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------- Read-only EVM JSON-RPC relay ----------------

/// Mock JSON-RPC upstream.
/// `mode`: 0=ok, 1=HTTP 500, 2=HTTP 429, 3=JSON-RPC rate limit, 4=capability (range too large),
/// 5=revert, 6=HTTP 401, 7=HTTP 403.
#[derive(Clone)]
struct RpcUp {
    calls: Arc<AtomicU64>,
    mode: Arc<AtomicU16>,
    last_key: Arc<std::sync::Mutex<String>>,
    last_body: Arc<std::sync::Mutex<String>>,
}

fn rpc_mk() -> RpcUp {
    RpcUp {
        calls: Arc::new(AtomicU64::new(0)),
        mode: Arc::new(AtomicU16::new(0)),
        last_key: Arc::new(std::sync::Mutex::new(String::new())),
        last_body: Arc::new(std::sync::Mutex::new(String::new())),
    }
}

async fn rpc_fake(up: RpcUp, tag: &'static str) -> String {
    let app = Router::new().fallback(axum::routing::post(
        move |h: axum::http::HeaderMap, body: axum::body::Bytes| {
            let up = up.clone();
            async move {
                up.calls.fetch_add(1, Ordering::SeqCst);
                *up.last_key.lock().unwrap() = h
                    .get("drpc-key")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                *up.last_body.lock().unwrap() = String::from_utf8_lossy(&body).to_string();
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let one = |x: &serde_json::Value| -> serde_json::Value {
                    match up.mode.load(Ordering::SeqCst) {
                        3 => serde_json::json!({"jsonrpc": "2.0", "id": x["id"], "error": {"code": -32005, "message": "rate limit exceeded"}}),
                        4 => serde_json::json!({"jsonrpc": "2.0", "id": x["id"], "error": {"code": -32000, "message": "block range is too large"}}),
                        5 => serde_json::json!({"jsonrpc": "2.0", "id": x["id"], "error": {"code": 3, "message": "execution reverted: amount exceeds balance"}}),
                        _ => serde_json::json!({"jsonrpc": "2.0", "id": x["id"], "result": format!("{tag}:{}", x["method"].as_str().unwrap_or(""))}),
                    }
                };
                let out = match &v {
                    serde_json::Value::Array(a) => {
                        serde_json::Value::Array(a.iter().map(one).collect())
                    }
                    x => one(x),
                };
                let st = match up.mode.load(Ordering::SeqCst) {
                    1 => 500,
                    2 => 429,
                    6 => 401,
                    7 => 403,
                    _ => 200,
                };
                (StatusCode::from_u16(st).unwrap(), out.to_string()).into_response()
            }
        },
    ));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{a}")
}

async fn rpc_start(table: &str, dir: Option<std::path::PathBuf>) -> (String, Arc<Relay>) {
    let base = "http://127.0.0.1:9".to_string();
    let relay = Relay::new(defs(&base), dir);
    relay.rpc.set_base(table);
    *relay.rpc.key_path.lock().unwrap() = None;
    let r2 = relay.clone();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, router(r2)).await.unwrap() });
    (format!("http://{a}"), relay)
}

fn rpc_body(method: &str, id: u64) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"{method}\",\"params\":[]}}")
}

#[tokio::test]
async fn rpc_read_passes_and_writes_denied() {
    let a = rpc_mk();
    let ua = rpc_fake(a.clone(), "A").await;
    let (relay, r) = rpc_start(
        &format!(
            "{{\"aliases\":{{\"eth\":\"ethereum\"}},\"chains\":{{\"ethereum\":{{\"chainId\":1,\"rpc\":[\"{ua}\"]}}}}}}"
        ),
        None,
    )
    .await;
    let c = reqwest::Client::new();
    let res = c
        .post(format!("{relay}/paper/t1/rpc/eth"))
        .body(rpc_body("eth_call", 77))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers()["x-rpc-upstream"],
        ua.trim_start_matches("http://")
    );
    let j: serde_json::Value = res.json().await.unwrap();
    assert_eq!(j["id"], 77, "preserves caller JSON-RPC id");
    assert_eq!(j["result"], "A:eth_call");
    // Write and signing methods return 403 without reaching upstream.
    let n = a.calls.load(Ordering::SeqCst);
    for m in [
        "eth_sendRawTransaction",
        "eth_sendTransaction",
        "eth_sign",
        "personal_sign",
        "debug_traceCall",
    ] {
        let res = c
            .post(format!("{relay}/live/t1/rpc/ethereum"))
            .body(rpc_body(m, 1))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 403, "{m}");
    }
    let res = c
        .post(format!("{relay}/live/t1/rpc/ethereum"))
        .body(format!(
            "[{},{}]",
            rpc_body("eth_call", 1),
            rpc_body("eth_sendRawTransaction", 2)
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        403,
        "batch containing any disallowed method is rejected"
    );
    assert_eq!(a.calls.load(Ordering::SeqCst), n);
    // Unknown chain, unknown lane, and auth headers.
    assert_eq!(
        c.post(format!("{relay}/paper/t1/rpc/nochain"))
            .body(rpc_body("eth_call", 1))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        c.post(format!("{relay}/nolane/t1/rpc/ethereum"))
            .body(rpc_body("eth_call", 1))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        c.post(format!("{relay}/paper/t1/rpc/ethereum"))
            .header("authorization", "x")
            .body(rpc_body("eth_call", 1))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    // Read-only batches forward as-is (including numeric chainId resolution).
    let res = c
        .post(format!("{relay}/research/t2/rpc/1"))
        .body(format!(
            "[{},{}]",
            rpc_body("eth_call", 5),
            rpc_body("eth_getLogs", 6)
        ))
        .send()
        .await
        .unwrap();
    let j: serde_json::Value = res.json().await.unwrap();
    assert_eq!(j[0]["id"], 5);
    assert_eq!(j[1]["result"], "A:eth_getLogs");
    // Per-caller stats accounting.
    let (row, _) = r.drain(1_000_000);
    let rows = row["rows"].as_array().unwrap();
    let ok: u64 = rows
        .iter()
        .filter(|x| x["caller"] == "t1" && x["venue"] == "rpc.ethereum")
        .map(|x| x["ok"].as_u64().unwrap())
        .sum();
    let den: u64 = rows
        .iter()
        .filter(|x| x["caller"] == "t1")
        .map(|x| x["denied"].as_u64().unwrap())
        .sum();
    assert_eq!((ok, den), (1, 6));
    let day = r.rpc.day_json(1_000_000);
    assert_eq!(day["callers"]["t1"]["ok"], 1);
    assert_eq!(day["callers"]["t2"]["ok"], 1);
}

#[tokio::test]
async fn rpc_failover_bans_and_skips() {
    let (a, b) = (rpc_mk(), rpc_mk());
    let (ua, ub) = (
        rpc_fake(a.clone(), "A").await,
        rpc_fake(b.clone(), "B").await,
    );
    let (relay, r) = rpc_start(
        &format!("{{\"chains\":{{\"base\":{{\"chainId\":8453,\"rpc\":[\"{ua}\",\"{ub}\"]}}}}}}"),
        None,
    )
    .await;
    let c = reqwest::Client::new();
    for (mode, banned) in [(1u16, true), (2, true), (3, true), (4, false)] {
        a.mode.store(mode, Ordering::SeqCst);
        r.rpc.ban.lock().unwrap().clear();
        let res = c
            .post(format!("{relay}/live/x/rpc/base"))
            .body(rpc_body("eth_call", 9))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "mode {mode}");
        let j: serde_json::Value = res.json().await.unwrap();
        assert_eq!(j["result"], "B:eth_call", "mode {mode} fails over to B");
        assert_eq!(
            r.rpc.ban.lock().unwrap().contains_key(&ua),
            banned,
            "mode {mode}"
        );
    }
    // Cooling-down upstreams are skipped.
    a.mode.store(1, Ordering::SeqCst);
    r.rpc.ban.lock().unwrap().clear();
    let _ = c
        .post(format!("{relay}/live/x/rpc/base"))
        .body(rpc_body("eth_call", 1))
        .send()
        .await
        .unwrap();
    let na = a.calls.load(Ordering::SeqCst);
    a.mode.store(0, Ordering::SeqCst);
    let res = c
        .post(format!("{relay}/live/x/rpc/base"))
        .body(rpc_body("eth_getBalance", 1))
        .send()
        .await
        .unwrap();
    let j: serde_json::Value = res.json().await.unwrap();
    assert_eq!(j["result"], "B:eth_getBalance");
    assert_eq!(
        a.calls.load(Ordering::SeqCst),
        na,
        "banned upstream is skipped during cooldown"
    );
    // Application-level revert returns immediately without failing over.
    r.rpc.ban.lock().unwrap().clear();
    a.mode.store(5, Ordering::SeqCst);
    let nb = b.calls.load(Ordering::SeqCst);
    let j: serde_json::Value = c
        .post(format!("{relay}/live/x/rpc/base"))
        .body(rpc_body("eth_estimateGas", 3))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(j["error"]["message"].as_str().unwrap().contains("revert"));
    assert_eq!(b.calls.load(Ordering::SeqCst), nb);
    // All upstreams failing returns 502 with a JSON-RPC error payload.
    a.mode.store(1, Ordering::SeqCst);
    b.mode.store(1, Ordering::SeqCst);
    r.rpc.ban.lock().unwrap().clear();
    let res = c
        .post(format!("{relay}/signal/x/rpc/base"))
        .body(rpc_body("eth_call", 4))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 502);
    let j: serde_json::Value = res.json().await.unwrap();
    assert_eq!(j["id"], 4);
    assert!(j["error"]["message"]
        .as_str()
        .unwrap()
        .contains("all_upstreams_failed"));
    // Even when every provider is cooling down, one pass is still attempted.
    a.mode.store(0, Ordering::SeqCst);
    let res = c
        .post(format!("{relay}/live/x/rpc/base"))
        .body(rpc_body("eth_call", 4))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let (row, _) = r.drain(2_000_000);
    let fo: u64 = row["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["failover"].as_u64().unwrap())
        .sum();
    assert!(fo >= 5, "failover {fo}");
    assert_eq!(r.rpc.day_json(2_000_000)["callers"]["x"]["err"], 1);
}

#[tokio::test]
async fn rpc_cache_coalesce_and_drpc_key_hidden() {
    let (a, d) = (rpc_mk(), rpc_mk());
    let (ua, ud) = (
        rpc_fake(a.clone(), "A").await,
        rpc_fake(d.clone(), "D").await,
    );
    let dir = std::env::temp_dir().join(format!("restweir_rpc_test_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (relay, r) = rpc_start(
        &format!(
            "{{\"chains\":{{\"arbitrum\":{{\"chainId\":42161,\"drpc\":\"arbitrum\",\"rpc\":[\"{ua}\"]}}}}}}"
        ),
        Some(dir.clone()),
    )
    .await;
    let c = reqwest::Client::new();
    // Without a key file, dRPC is skipped.
    let j: serde_json::Value = c
        .post(format!("{relay}/paper/k/rpc/arbitrum"))
        .body(rpc_body("eth_getCode", 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(j["result"], "A:eth_getCode");
    // With a key file configured, keyed dRPC is tried first via Drpc-Key header and never leaked.
    let secret = "SECRETKEY123456";
    let kp = dir.join("key");
    std::fs::write(&kp, secret).unwrap();
    *r.rpc.key_path.lock().unwrap() = Some(kp.clone());
    *r.rpc.drpc_url.lock().unwrap() = format!("{ud}/ogrpc?network={{net}}");
    let res = c
        .post(format!("{relay}/paper/k/rpc/arbitrum"))
        .body(rpc_body("eth_getCode", 2))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-rpc-upstream"], "drpc-key/arbitrum");
    let txt = res.text().await.unwrap();
    assert!(txt.contains("D:eth_getCode") && !txt.contains(secret));
    assert_eq!(*d.last_key.lock().unwrap(), secret);
    assert!(!r.status().to_string().contains(secret));
    // Failover when dRPC errors must not leak the key into status or logs.
    d.mode.store(1, Ordering::SeqCst);
    let j: serde_json::Value = c
        .post(format!("{relay}/paper/k/rpc/arbitrum"))
        .body(rpc_body("eth_getStorageAt", 3))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(j["result"], "A:eth_getStorageAt");
    assert!(!r.status().to_string().contains(secret));
    let (row, lines) = r.drain(3_000_000);
    assert!(!row.to_string().contains(secret) && !lines.join("\n").contains(secret));
    *r.rpc.key_path.lock().unwrap() = None;
    // eth_blockNumber is cached for 1s while preserving each caller's JSON-RPC id.
    let n = a.calls.load(Ordering::SeqCst);
    for i in 0..3 {
        let j: serde_json::Value = c
            .post(format!("{relay}/live/k/rpc/arbitrum"))
            .body(rpc_body("eth_blockNumber", 10 + i))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(j["id"], 10 + i);
    }
    assert_eq!(a.calls.load(Ordering::SeqCst), n + 1);
    // 10 identical concurrent eth_call requests coalesce into 1 upstream call with per-caller ids.
    let n = a.calls.load(Ordering::SeqCst);
    let mut hs = vec![];
    for i in 0..10u64 {
        let (c, u) = (c.clone(), format!("{relay}/signal/k{i}/rpc/arbitrum"));
        hs.push(tokio::spawn(async move {
            c.post(u)
                .body(rpc_body("eth_call", 100 + i))
                .send()
                .await
                .unwrap()
                .json::<serde_json::Value>()
                .await
                .unwrap()
        }));
    }
    for (i, h) in hs.into_iter().enumerate() {
        assert_eq!(h.await.unwrap()["id"], 100 + i as u64);
    }
    assert_eq!(a.calls.load(Ordering::SeqCst), n + 1);
    // rpc_extra.json reloads by mtime and filters out non-HTTPS, loopback, and excluded hosts.
    std::fs::write(
        dir.join("rpc_extra.json"),
        "{\"zz\":{\"chainId\":999,\"rpc\":[\"http://127.0.0.1:1\",\"https://rpc.zz.example\",\"https://api.hyperliquid.xyz/evm\"]}}",
    )
    .unwrap();
    r.rpc.table.lock().unwrap().checked = 0.0;
    let (name, def) = r.rpc.resolve("999").unwrap();
    assert_eq!(
        (name.as_str(), def.rpc.clone()),
        ("zz", vec!["https://rpc.zz.example".to_string()])
    );
    // Persist and reload rolling 24h caller counters.
    let (_row, _) = r.drain(3_000_060);
    std::fs::write(
        dir.join("rpc_callers.json"),
        r.rpc.day_json(3_000_060).to_string(),
    )
    .unwrap();
    let st2 = restweir::rpc::RpcState::new(Some(&dir));
    assert!(
        st2.day_json(3_000_060)["callers"]["k"]["ok"]
            .as_u64()
            .unwrap()
            >= 5
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rpc_classify() {
    use restweir::rpc::{classify_err, ErrKind};
    let e = |c: i64, m: &str| classify_err(&serde_json::json!({"code": c, "message": m}));
    assert_eq!(e(-32011, "request limit reached"), ErrKind::RateLimit);
    assert_eq!(e(-32005, "x"), ErrKind::RateLimit);
    assert_eq!(
        e(-32000, "query returned more than 10000 results"),
        ErrKind::Capability
    );
    assert_eq!(e(-32000, "header not found"), ErrKind::Capability);
    assert_eq!(
        e(-32601, "the method eth_x does not exist"),
        ErrKind::Capability
    );
    assert_eq!(
        e(
            3,
            "execution reverted: ERC20: transfer amount exceeds balance"
        ),
        ErrKind::Answer
    );
    assert_eq!(
        e(-32000, "gas required exceeds allowance (30000000)"),
        ErrKind::Answer
    );
    assert_eq!(e(-32602, "invalid argument 0"), ErrKind::Answer);
    assert_eq!(e(-32602, "block range too large"), ErrKind::Capability);
    assert_eq!(
        e(-32602, "eth_getLogs is limited to a 10000 block range"),
        ErrKind::Capability
    );
    assert_eq!(
        e(
            -32602,
            "invalid argument 0: hex string has length 3, want 40"
        ),
        ErrKind::Answer
    );
}

fn rpc_call_body(id: u64, params: &str) -> String {
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"eth_call\",\"params\":{params}}}")
}

#[tokio::test]
async fn rpc_research_drpc_last_lane_ttl_auth_ban() {
    use restweir::{rpc::rpc_ttl_lane, Lane};
    let (a, d) = (rpc_mk(), rpc_mk());
    let (ua, ud) = (
        rpc_fake(a.clone(), "A").await,
        rpc_fake(d.clone(), "D").await,
    );
    let dir = std::env::temp_dir().join(format!("restweir_rpc_lane_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (relay, r) = rpc_start(
        &format!(
            "{{\"chains\":{{\"polygon\":{{\"chainId\":137,\"drpc\":\"polygon\",\"rpc\":[\"{ua}\"]}}}}}}"
        ),
        None,
    )
    .await;
    let kp = dir.join("key");
    std::fs::write(&kp, "K").unwrap();
    *r.rpc.key_path.lock().unwrap() = Some(kp);
    *r.rpc.drpc_url.lock().unwrap() = format!("{ud}/ogrpc?network={{net}}");
    let (_, def) = r.rpc.resolve("polygon").unwrap();
    let hosts = |l: Lane| {
        r.rpc
            .upstreams_for(&def, l)
            .into_iter()
            .map(|x| x.1)
            .collect::<Vec<_>>()
    };
    for l in [Lane::Live, Lane::Signal, Lane::Paper] {
        assert_eq!(
            hosts(l)[0],
            "drpc-key/polygon",
            "{l:?} tries keyed dRPC first"
        );
    }
    assert_eq!(hosts(Lane::Research).last().unwrap(), "drpc-key/polygon");
    assert_eq!(
        r.rpc.upstreams(&def)[0].1,
        "drpc-key/polygon",
        "upstreams() uses live ordering"
    );
    let c = reqwest::Client::new();
    let up = |res: &reqwest::Response| {
        res.headers()["x-rpc-upstream"]
            .to_str()
            .unwrap()
            .to_string()
    };
    let res = c
        .post(format!("{relay}/research/scanner/rpc/polygon"))
        .body(rpc_body("eth_getCode", 1))
        .send()
        .await
        .unwrap();
    assert_eq!(up(&res), ua.trim_start_matches("http://"));
    let res = c
        .post(format!("{relay}/live/bot/rpc/polygon"))
        .body(rpc_body("eth_getCode", 2))
        .send()
        .await
        .unwrap();
    assert_eq!(up(&res), "drpc-key/polygon");
    // Research still falls back to keyed dRPC if all public providers fail.
    a.mode.store(1, Ordering::SeqCst);
    let res = c
        .post(format!("{relay}/research/scanner/rpc/polygon"))
        .body(rpc_body("eth_getStorageAt", 3))
        .send()
        .await
        .unwrap();
    assert_eq!(up(&res), "drpc-key/polygon");
    a.mode.store(0, Ordering::SeqCst);
    r.rpc.ban.lock().unwrap().clear();

    // Per-lane eth_call TTL rules.
    let p2 =
        "[{\"to\":\"0x0000000000000000000000000000000000000001\",\"data\":\"0x01\"},\"latest\"]";
    let p1 = "[{\"to\":\"0x0000000000000000000000000000000000000001\",\"data\":\"0x02\"}]";
    let pblk =
        "[{\"to\":\"0x0000000000000000000000000000000000000001\",\"data\":\"0x03\"},\"0x10\"]";
    let pov = "[{\"to\":\"0x0000000000000000000000000000000000000001\",\"data\":\"0x04\"},\"latest\",{\"0x01\":{\"balance\":\"0x1\"}}]";
    let pv = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
    for (lane, want) in [
        (Lane::Live, 0.0),
        (Lane::Signal, 0.0),
        (Lane::Paper, 0.5),
        (Lane::Research, 2.0),
    ] {
        assert_eq!(rpc_ttl_lane("eth_call", &pv(p2), lane), want);
        assert_eq!(rpc_ttl_lane("eth_call", &pv(p1), lane), want);
        assert_eq!(
            rpc_ttl_lane("eth_call", &pv(pblk), lane),
            0.0,
            "pinned block tags are never cached"
        );
        assert_eq!(
            rpc_ttl_lane("eth_call", &pv(pov), lane),
            0.0,
            "state overrides are never cached"
        );
        assert_eq!(rpc_ttl_lane("eth_blockNumber", &pv("[]"), lane), 1.0);
    }
    let total = || a.calls.load(Ordering::SeqCst) + d.calls.load(Ordering::SeqCst);
    let n = total();
    for i in 0..3 {
        let j: serde_json::Value = c
            .post(format!("{relay}/live/bot/rpc/polygon"))
            .body(rpc_call_body(10 + i, p2))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(j["id"], 10 + i);
    }
    assert_eq!(total(), n + 3, "live eth_call always hits upstream");
    let n = total();
    for i in 0..3 {
        let j: serde_json::Value = c
            .post(format!("{relay}/research/scanner/rpc/polygon"))
            .body(rpc_call_body(20 + i, p1))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(j["id"], 20 + i);
        assert_eq!(j["result"], "A:eth_call");
    }
    assert_eq!(
        total(),
        n + 1,
        "identical research eth_call is cached for 2s"
    );
    let n = total();
    for i in 0..3 {
        c.post(format!("{relay}/research/scanner/rpc/polygon"))
            .body(rpc_call_body(30 + i, pov))
            .send()
            .await
            .unwrap();
    }
    assert_eq!(total(), n + 3, "eth_call with state override is not cached");

    // HTTP 401 and 403 apply the 5-minute auth cooldown; 500 uses the shorter ban_io_s.
    for (mode, code) in [(6u16, 401), (7, 403)] {
        r.rpc.ban.lock().unwrap().clear();
        a.mode.store(mode, Ordering::SeqCst);
        let res = c
            .post(format!("{relay}/research/scanner/rpc/polygon"))
            .body(rpc_body("eth_getBalance", 40))
            .send()
            .await
            .unwrap();
        assert_eq!(up(&res), "drpc-key/polygon", "fails over after HTTP {code}");
        let left = r
            .rpc
            .ban
            .lock()
            .unwrap()
            .get(&ua)
            .map(|b| b.until - restweir::now_s())
            .unwrap();
        assert!(left > 290.0, "HTTP {code} should ban for 5m ({left:.0}s)");
    }
    r.rpc.ban.lock().unwrap().clear();
    a.mode.store(1, Ordering::SeqCst);
    c.post(format!("{relay}/research/scanner/rpc/polygon"))
        .body(rpc_body("eth_getBalance", 41))
        .send()
        .await
        .unwrap();
    let left = r
        .rpc
        .ban
        .lock()
        .unwrap()
        .get(&ua)
        .map(|b| b.until - restweir::now_s())
        .unwrap();
    assert!(
        left < 60.0,
        "HTTP 500 uses shorter IO cooldown ({left:.0}s)"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------- bitFlyer (`bfl`) and Coincheck (`cck`) public GET venues ----------------

#[tokio::test]
async fn bitflyer_routes_public_get_and_rejects_private() {
    let up = mk();
    let base = fake(up.clone()).await;
    let (relay, _) = start(&base, None).await;
    let c = reqwest::Client::new();

    // Default venue metadata matches bitFlyer public API and stays inside the 500 / 5m IP cap.
    let bfl = venues().into_iter().find(|v| v.key == "bfl").unwrap();
    assert_eq!(bfl.base, "https://api.bitflyer.com");
    assert_eq!(bfl.buckets[0].name, "req_5m");
    assert_eq!(bfl.buckets[0].cap_ip, 500);
    assert!(bfl.buckets[0].ceiling < 500);

    // Public GET endpoints pass through with expected fixture bodies.
    for (p, needle) in [
        (
            "v1/getticker?product_code=BTC_JPY",
            "\"product_code\":\"BTC_JPY\"",
        ),
        (
            "v1/getboard?product_code=BTC_JPY",
            "\"mid_price\":7419350.0",
        ),
        (
            "v1/getexecutions?product_code=BTC_JPY&count=2",
            "1000000002",
        ),
        ("v1/markets", "FX_BTC_JPY"),
        ("v1/gethealth?product_code=BTC_JPY", "\"status\":\"NORMAL\""),
        ("v1/getchats", "\"nickname\":\"user1\""),
    ] {
        let r = c
            .get(format!("{relay}/signal/x/bfl/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{p}");
        let body = r.text().await.unwrap();
        assert!(body.contains(needle), "{p}: {body}");
    }
    assert_eq!(up.calls.load(Ordering::SeqCst), 6);

    // Private / order paths and traversal attempts are rejected with 403 without hitting upstream.
    for p in [
        "v1/me/getpermissions",
        "v1/me/getbalance",
        "v1/me/sendchildorder",
        "v1/me/cancelchildorder",
        "v1/me/getchildorders",
        "v1/getticker/../me/getbalance",
        "v1/unknown",
    ] {
        let r = c
            .get(format!("{relay}/live/x/bfl/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "{p}");
    }
    for hdr in [
        "ACCESS-KEY",
        "ACCESS-TIMESTAMP",
        "ACCESS-SIGN",
        "Authorization",
        "X-API-KEY",
    ] {
        let r = c
            .get(format!(
                "{relay}/live/x/bfl/v1/getticker?product_code=BTC_JPY"
            ))
            .header(hdr, "secret")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "header {hdr}");
    }
    for q in ["api_key=k", "access_key=k", "signature=ab", "timestamp=1"] {
        let r = c
            .get(format!("{relay}/live/x/bfl/v1/getticker?{q}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "query {q}");
    }
    let r = c
        .post(format!("{relay}/live/x/bfl/v1/me/sendchildorder"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert!(r.status() == 405 || r.status() == 404);
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        6,
        "rejected bitFlyer calls must never hit upstream"
    );
}

#[tokio::test]
async fn bitflyer_rate_headers_cache_coalesce_and_fallback() {
    let up = mk();
    up.bfl_rem.store(426, Ordering::SeqCst);
    up.bfl_period.store(188, Ordering::SeqCst);
    up.bfl_reset
        .store(restweir::now_s() as i64 + 188, Ordering::SeqCst);
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();

    // Concurrent identical requests coalesce into 1 upstream call, then hit cache.
    let mut hs = vec![];
    for i in 0..8 {
        let c = c.clone();
        let u = format!("{relay}/signal/w{i}/bfl/v1/getticker?product_code=BTC_JPY");
        hs.push(tokio::spawn(async move {
            c.get(u).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(up.calls.load(Ordering::SeqCst), 1);
    let res = c
        .get(format!(
            "{relay}/paper/x/bfl/v1/getticker?product_code=BTC_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "hit");

    // Header tracking computes used = cap_ip (500) - remaining (426) = 74.
    let st = r.venue_status();
    assert_eq!(st["bfl"]["buckets"]["req_5m"]["hdr_used"], 74);
    assert!(st["bfl"]["buckets"]["req_5m"]["used"].as_u64().unwrap() >= 74);

    // Orderbook (/v1/getboard) is never cached on live/signal, but cached on paper.
    let r1 = c
        .get(format!(
            "{relay}/live/x/bfl/v1/getboard?product_code=BTC_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.headers()["x-relay"], "miss");
    let r2 = c
        .get(format!(
            "{relay}/signal/x/bfl/v1/getboard?product_code=BTC_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.headers()["x-relay"], "miss");
    let r3 = c
        .get(format!(
            "{relay}/paper/x/bfl/v1/getboard?product_code=BTC_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.headers()["x-relay"], "hit");

    // Low remaining count (180 -> used=320) blocks signal/paper/research while live (350) still passes.
    up.bfl_rem.store(180, Ordering::SeqCst);
    up.bfl_period.store(30, Ordering::SeqCst);
    let res = c
        .get(format!(
            "{relay}/live/x/bfl/v1/gethealth?product_code=BTC_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let res = c
        .get(format!(
            "{relay}/signal/x/bfl/v1/getchats?from_date=2026-01-01"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers().get("retry-after").is_some());

    // Very low remaining count (10 -> used=490 >= ceiling 350) stops live too until period elapses.
    up.bfl_rem.store(10, Ordering::SeqCst);
    up.bfl_period.store(1, Ordering::SeqCst);
    let res = c
        .get(format!(
            "{relay}/live/x/bfl/v1/getboard?product_code=ETH_JPY"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let n_before = up.calls.load(Ordering::SeqCst);
    let res = c
        .get(format!(
            "{relay}/live/x/bfl/v1/getboard?product_code=FX_BTC_JPY"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        429,
        "live must stop when X-RateLimit-Remaining is low"
    );
    assert_eq!(up.calls.load(Ordering::SeqCst), n_before);

    // Once the 1s period expires, requests resume.
    up.bfl_rem.store(499, Ordering::SeqCst);
    up.bfl_period.store(300, Ordering::SeqCst);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let res = c
        .get(format!(
            "{relay}/live/x/bfl/v1/getboard?product_code=FX_BTC_JPY"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // Also test x-ratelimit-reset alone (without x-ratelimit-period) and 429 ban isolation.
    up.bfl_rem.store(5, Ordering::SeqCst);
    up.bfl_period.store(-1, Ordering::SeqCst);
    up.bfl_reset
        .store(restweir::now_s() as i64 + 10, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/live/x/bfl/v1/gethealth"))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let res = c
        .get(format!(
            "{relay}/live/x/bfl/v1/getboard?product_code=XRP_JPY"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        429,
        "x-ratelimit-reset alone also enforces cooldown"
    );

    // Without rate-limit headers, the conservative default ceiling (350 / 5m -> research 122) still caps traffic.
    let up2 = mk();
    up2.delay_ms.store(0, Ordering::SeqCst);
    let base2 = fake(up2.clone()).await;
    let (relay2, _) = start(&base2, None).await;
    let mut ok = 0u64;
    for i in 0..140 {
        let res = c
            .get(format!(
                "{relay2}/research/x/bfl/v1/getticker?product_code=P{i}"
            ))
            .header("x-max-wait", "0")
            .send()
            .await
            .unwrap();
        if res.status() == 200 {
            ok += 1;
        } else {
            assert_eq!(res.status(), 429);
        }
    }
    assert_eq!(
        ok, 122,
        "research ceiling without headers should be 350 * 0.35 = 122"
    );
    assert_eq!(up2.calls.load(Ordering::SeqCst), 122);
    // Live still has headroom reserved.
    let res = c
        .get(format!(
            "{relay2}/live/x/bfl/v1/getticker?product_code=LIVE"
        ))
        .header("x-max-wait", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
}

#[tokio::test]
async fn coincheck_routes_cache_rate_cap_ban_and_rejects_private() {
    let up = mk();
    up.delay_ms.store(0, Ordering::SeqCst);
    let base = fake(up.clone()).await;
    let (relay, r) = start(&base, None).await;
    let c = reqwest::Client::new();

    // Default venue metadata uses Coincheck base URL and conservative 60 req/min ceiling.
    let cck = venues().into_iter().find(|v| v.key == "cck").unwrap();
    assert_eq!(cck.base, "https://coincheck.com");
    assert_eq!(cck.buckets[0].name, "req_1m");
    assert_eq!(cck.buckets[0].ceiling, 60);

    // Public GET endpoints (including /api/rate/<pair> and /api/rate/all) pass through with fixture responses.
    for (p, needle) in [
        ("api/ticker?pair=btc_jpy", "\"last\":7417668.0"),
        ("api/order_books", "\"asks\""),
        ("api/trades?pair=btc_jpy&limit=5", "100000001"),
        ("api/rate/btc_jpy", "\"rate\":\"7420777.0\""),
        ("api/rate/all", "\"rate\":\"7420777.0\""),
        ("api/exchange_status", "\"exchange_status\""),
    ] {
        let r = c
            .get(format!("{relay}/signal/x/cck/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{p}");
        let body = r.text().await.unwrap();
        assert!(body.contains(needle), "{p}: {body}");
    }
    assert_eq!(up.calls.load(Ordering::SeqCst), 6);

    // Cached ticker hit and uncached live/signal order_books.
    let res = c
        .get(format!("{relay}/paper/x/cck/api/ticker?pair=btc_jpy"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "hit");
    let res = c
        .get(format!("{relay}/live/x/cck/api/order_books"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "miss");
    let res = c
        .get(format!("{relay}/paper/x/cck/api/order_books"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.headers()["x-relay"], "hit");

    // Private / order paths and malformed /api/rate/* paths are rejected with 403.
    let n_before = up.calls.load(Ordering::SeqCst);
    for p in [
        "api/exchange/orders",
        "api/exchange/orders/opens",
        "api/exchange/orders/transactions",
        "api/exchange/orders/rate",
        "api/accounts",
        "api/accounts/balance",
        "api/deposit_money",
        "api/withdraws",
        "api/rate/",
        "api/rate/BTC_JPY",
        "api/rate/btc_jpy/../accounts",
        "api/rate/btc_jpy/../../accounts",
    ] {
        let r = c
            .get(format!("{relay}/live/x/cck/{p}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "{p}");
    }
    for hdr in [
        "ACCESS-KEY",
        "ACCESS-NONCE",
        "ACCESS-SIGNATURE",
        "Authorization",
    ] {
        let r = c
            .get(format!("{relay}/live/x/cck/api/ticker?pair=btc_jpy"))
            .header(hdr, "secret")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 403, "header {hdr}");
    }
    let r_post = c
        .post(format!("{relay}/live/x/cck/api/exchange/orders"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert!(r_post.status() == 405 || r_post.status() == 404);
    assert_eq!(
        up.calls.load(Ordering::SeqCst),
        n_before,
        "rejected Coincheck calls must never hit upstream"
    );

    // Concurrent identical calls coalesce into 1 upstream request.
    up.delay_ms.store(30, Ordering::SeqCst);
    let n0 = up.calls.load(Ordering::SeqCst);
    let mut hs = vec![];
    for i in 0..8 {
        let c = c.clone();
        let u = format!("{relay}/signal/c{i}/cck/api/rate/eth_jpy");
        hs.push(tokio::spawn(async move {
            c.get(u).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(up.calls.load(Ordering::SeqCst), n0 + 1);

    // Conservative rate cap: research ceiling is 60 * 0.35 = 21 req/min.
    up.delay_ms.store(0, Ordering::SeqCst);
    let n1 = up.calls.load(Ordering::SeqCst);
    let mut ok = 0u64;
    for i in 0..35 {
        let res = c
            .get(format!("{relay}/research/x/cck/api/rate/pair_{i}"))
            .header("x-max-wait", "0")
            .send()
            .await
            .unwrap();
        if res.status() == 200 {
            ok += 1;
        } else {
            assert_eq!(res.status(), 429);
        }
    }
    assert!(ok <= 21, "research must not exceed 1m ceiling (21): {ok}");
    assert_eq!(up.calls.load(Ordering::SeqCst) - n1, ok);

    // 429 on cck bans cck across all lanes without affecting bfl.
    up.status.store(429, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/live/x/cck/api/rate/ban_trigger"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(r.banned_for("cck") > 50.0);
    up.status.store(200, Ordering::SeqCst);
    let res = c
        .get(format!("{relay}/live/x/cck/api/rate/after_ban"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    let res = c
        .get(format!("{relay}/live/x/bfl/v1/gethealth"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "ban on cck must not affect bfl");
}
