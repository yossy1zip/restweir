//! Read-only EVM JSON-RPC relay endpoint: `POST /<lane>/<caller>/rpc/<chain>`
//! (supports single and batch JSON-RPC 2.0 payloads).
//!
//! Built-in chain definitions are embedded from `src/rpc_chains.json`, with optional
//! dynamic additions reloaded by mtime from `<stats_dir>/rpc_extra.json` (or `--rpc-extra`).
//! - When `--drpc-key <path>` is configured, `lb.drpc.org` is added using the `Drpc-Key`
//!   request header (the key is never emitted in logs, stats, or responses).
//! - Transport failures, HTTP 5xx, 401/403, 429, and JSON-RPC rate-limit errors place
//!   the upstream into temporary cooldown and fail over to the next provider.
//! - Provider capability limits (such as block range limits or unsupported methods) fail
//!   over without cooling down the upstream; contract reverts and invalid arguments are
//!   returned directly to the caller.
//! - Only allowlisted read methods (`READ_METHODS`) are forwarded; write, signing, and
//!   admin methods return `403 Forbidden`.
//! - Short-TTL caching and in-flight coalescing deduplicate identical single requests.
//! - Rolling 24-hour per-caller ok/error counters are persisted every minute to
//!   `<stats_dir>/rpc_callers.json`.
use crate::{now_s, Lane, Relay};
use axum::body::Bytes;
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::sync::OnceCell;

/// Built-in EVM chain and public RPC table.
pub const BUILTIN_CHAINS: &str = include_str!("rpc_chains.json");
pub const DRPC_URL: &str = "https://lb.drpc.org/ogrpc?network={net}";

/// Allowlisted read-only JSON-RPC methods. All other methods (e.g. `eth_sendRawTransaction`,
/// `eth_sendTransaction`, `eth_sign*`, `personal_*`, `debug_*`, `admin_*`, `engine_*`)
/// are rejected with `403 Forbidden`.
pub const READ_METHODS: &[&str] = &[
    "eth_call",
    "eth_getLogs",
    "eth_blockNumber",
    "eth_getBlockByNumber",
    "eth_getBlockByHash",
    "eth_getBlockReceipts",
    "eth_getTransactionReceipt",
    "eth_getTransactionByHash",
    "eth_getTransactionCount",
    "eth_getBalance",
    "eth_chainId",
    "eth_getCode",
    "eth_getStorageAt",
    "eth_getProof",
    "eth_estimateGas",
    "eth_createAccessList",
    "eth_gasPrice",
    "eth_maxPriorityFeePerGas",
    "eth_feeHistory",
    "eth_blobBaseFee",
    "eth_syncing",
    "eth_getBlockTransactionCountByNumber",
    "net_version",
    "web3_clientVersion",
];

#[derive(Clone, Debug, Default)]
pub struct ChainDef {
    pub chain_id: u64,
    pub drpc: Option<String>,
    pub rpc: Vec<String>,
}

#[derive(Default)]
pub struct Table {
    pub base: HashMap<String, ChainDef>,
    pub aliases: HashMap<String, String>,
    pub extra: HashMap<String, ChainDef>,
    pub extra_mtime: Option<SystemTime>,
    pub checked: f64,
}

#[derive(Clone, Debug, Default)]
pub struct UpBan {
    pub until: f64,
    pub reason: String,
}

#[derive(Clone, Debug)]
pub struct RpcFail {
    pub status: u16,
    pub reason: String,
}

/// Upstream outcome: `(json_response, upstream_host, ended_on_capability_error)`.
type RpcOutcome = Result<(Value, String, bool), RpcFail>;

/// Per-caller rolling 24-hour minute buckets: `(minute_ts, ok, err, req)`.
pub type CallerDayMap = HashMap<String, VecDeque<(i64, u64, u64, u64)>>;

pub struct RpcState {
    pub table: Mutex<Table>,
    pub extra_path: Mutex<Option<PathBuf>>,
    pub key_path: Mutex<Option<PathBuf>>,
    key_cache: Mutex<(Option<SystemTime>, Option<String>)>,
    pub drpc_url: Mutex<String>,
    pub http: reqwest::Client,
    pub ban: Mutex<HashMap<String, UpBan>>,
    /// Per-upstream `(ok, fail)` counters exposed in `/stats` (host/path only, no query).
    pub up_stats: Mutex<HashMap<String, (u64, u64)>>,
    pub cache: Mutex<HashMap<String, (f64, Value)>>,
    pub inflight: Mutex<HashMap<String, Arc<OnceCell<RpcOutcome>>>>,
    /// Per-caller rolling 24-hour minute buckets.
    pub day: Mutex<CallerDayMap>,
    pub ban_io_s: f64,
    pub ban_429_s: f64,
}

pub fn parse_table(s: &str) -> (HashMap<String, ChainDef>, HashMap<String, String>) {
    let v: Value = serde_json::from_str(s).unwrap_or(Value::Null);
    let chains = v.get("chains").cloned().unwrap_or_else(|| v.clone());
    let mut out = HashMap::new();
    if let Some(m) = chains.as_object() {
        for (k, c) in m {
            if k.starts_with('_') || k == "aliases" {
                continue;
            }
            let rpc: Vec<String> = c
                .get("rpc")
                .and_then(|x| x.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|u| u.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            out.insert(
                k.to_ascii_lowercase(),
                ChainDef {
                    chain_id: c.get("chainId").and_then(|x| x.as_u64()).unwrap_or(0),
                    drpc: c.get("drpc").and_then(|x| x.as_str()).map(String::from),
                    rpc,
                },
            );
        }
    }
    let mut al = HashMap::new();
    if let Some(m) = v.get("aliases").and_then(|x| x.as_object()) {
        for (k, t) in m {
            if let Some(t) = t.as_str() {
                al.insert(k.to_ascii_lowercase(), t.to_ascii_lowercase());
            }
        }
    }
    (out, al)
}

/// Extra upstreams loaded from `rpc_extra.json` must be public HTTPS endpoints
/// (rejects loopback, private networks, template placeholders, and exchange-shared
/// endpoints such as `hyperliquid.xyz`).
pub fn extra_url_ok(u: &str) -> bool {
    let Some(rest) = u.strip_prefix("https://") else {
        return false;
    };
    let host = rest
        .split(['/', '?', ':'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    !(host.is_empty()
        || u.contains("${")
        || host == "localhost"
        || host.ends_with(".local")
        || host.starts_with("127.")
        || host.starts_with("10.")
        || host.starts_with("192.168.")
        || host.starts_with("169.254.")
        || host.starts_with('[')
        || host.ends_with("hyperliquid.xyz"))
}

pub fn host_of(u: &str) -> String {
    let rest = u.split("://").nth(1).unwrap_or(u);
    let h = rest.split(['?', '#']).next().unwrap_or("");
    // Keep path to distinguish shared hosts (e.g. 1rpc.io/eth vs 1rpc.io/op), strip query string.
    h.trim_end_matches('/').chars().take(80).collect()
}

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum ErrKind {
    /// Upstream quota or congestion: cool down this provider and fail over.
    RateLimit,
    /// Provider-specific limitation (range cap, unsupported method, pruned state): fail over without cooldown.
    Capability,
    /// Valid application-level result (revert, invalid arguments, out of gas): return to caller as-is.
    Answer,
}

pub fn classify_err(err: &Value) -> ErrKind {
    let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
    let msg = format!(
        "{} {}",
        err.get("message").and_then(|m| m.as_str()).unwrap_or(""),
        err.get("data").map(|d| d.to_string()).unwrap_or_default()
    )
    .to_ascii_lowercase();
    // Some providers return -32602 for range/size limits (e.g. getLogs "range too large"); treat as capability limit.
    const LIMIT: &[&str] = &[
        "range",
        "too large",
        "more than",
        "exceed",
        "too many blocks",
        "block limit",
        "response size",
    ];
    if code == -32602 && !msg.contains("revert") && LIMIT.iter().any(|p| msg.contains(p)) {
        return ErrKind::Capability;
    }
    if code == 3
        || msg.contains("revert")
        || code == -32602
        || msg.contains("invalid argument")
        || msg.contains("invalid param")
    {
        return ErrKind::Answer;
    }
    if msg.contains("insufficient funds")
        || msg.contains("nonce")
        || msg.contains("out of gas")
        || msg.contains("gas required")
        || msg.contains("intrinsic gas")
    {
        return ErrKind::Answer;
    }
    const RATE: &[&str] = &[
        "rate limit",
        "ratelimit",
        "rate-limit",
        "too many request",
        "limit reached",
        "request limit",
        "quota",
        "capacity",
        "throttl",
        "daily request",
        "compute unit",
        "credits",
        "try again later",
        "over rate",
        "upgrade your plan",
        "temporarily unavailable",
        "busy",
    ];
    if matches!(code, -32005 | -32029 | -32090 | 429 | -32097)
        || RATE.iter().any(|p| msg.contains(p))
    {
        return ErrKind::RateLimit;
    }
    const CAP: &[&str] = &[
        "range",
        "too large",
        "more than",
        "exceed",
        "response size",
        "not supported",
        "unsupported",
        "not available",
        "not allowed",
        "missing trie node",
        "header not found",
        "pruned",
        "historical",
        "archive",
        "unknown block",
        "timeout",
        "timed out",
        "internal error",
        "unauthorized",
        "whitelist",
        "disabled",
        "not enabled",
        "not found",
        "no backend",
        "upstream",
        "batch",
    ];
    if code == -32601 || CAP.iter().any(|p| msg.contains(p)) {
        return ErrKind::Capability;
    }
    ErrKind::Answer
}

/// Base cache TTL in seconds (`0.0` means coalesce in-flight only, do not cache).
pub fn rpc_ttl(method: &str, params: &Value) -> f64 {
    match method {
        "eth_chainId" | "net_version" => 86400.0,
        "eth_blockNumber" | "eth_gasPrice" | "eth_maxPriorityFeePerGas" | "eth_blobBaseFee" => 1.0,
        "eth_getBlockByNumber" if params.get(0).and_then(|b| b.as_str()) == Some("latest") => 1.0,
        _ => 0.0,
    }
}

/// Lane-aware cache TTL. Standard `eth_call` (`[call, "latest"]` or `[call]` with no state
/// overrides) stays uncached on `live`/`signal` and uses a short TTL on `paper` (0.5s) and
/// `research` (2.0s) to absorb repeated polling. All other methods use `rpc_ttl`.
pub fn rpc_ttl_lane(method: &str, params: &Value, lane: Lane) -> f64 {
    if method == "eth_call" && matches!(lane, Lane::Paper | Lane::Research) {
        let std_latest = match params.as_array() {
            Some(a) if a.len() == 1 => true,
            Some(a) if a.len() == 2 => a[1].as_str() == Some("latest"),
            _ => false,
        };
        if std_latest {
            return if lane == Lane::Paper { 0.5 } else { 2.0 };
        }
    }
    rpc_ttl(method, params)
}

/// Minimum cooldown (seconds) for upstream HTTP 401/403 responses.
pub const BAN_AUTH_S: f64 = 300.0;

fn method_timeout(method: &str) -> f64 {
    if method == "eth_getLogs" || method == "batch" || method == "eth_getBlockReceipts" {
        30.0
    } else {
        10.0
    }
}

fn lane_budget(lane: Lane) -> f64 {
    [15.0, 25.0, 40.0, 120.0][lane.idx()]
}

impl RpcState {
    pub fn new(state_dir: Option<&PathBuf>) -> Self {
        let (base, aliases) = parse_table(BUILTIN_CHAINS);
        let st = RpcState {
            table: Mutex::new(Table {
                base,
                aliases,
                ..Default::default()
            }),
            extra_path: Mutex::new(state_dir.map(|d| d.join("rpc_extra.json"))),
            key_path: Mutex::new(None),
            key_cache: Mutex::new((None, None)),
            drpc_url: Mutex::new(DRPC_URL.to_string()),
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(8)
                .tcp_nodelay(true)
                .timeout(Duration::from_secs(60))
                .user_agent("restweir-rpc/0.1")
                .build()
                .unwrap(),
            ban: Mutex::new(HashMap::new()),
            up_stats: Mutex::new(HashMap::new()),
            cache: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            day: Mutex::new(HashMap::new()),
            ban_io_s: 30.0,
            ban_429_s: 60.0,
        };
        if let Some(d) = state_dir {
            st.load_day(&d.join("rpc_callers.json"));
        }
        st
    }

    /// Replace the built-in chain table (used by tests to inject local HTTP mocks).
    pub fn set_base(&self, json: &str) {
        let (b, a) = parse_table(json);
        let mut t = self.table.lock().unwrap();
        t.base = b;
        t.aliases = a;
    }

    fn reload_extra(&self) {
        let now = now_s();
        let path = self.extra_path.lock().unwrap().clone();
        let mut t = self.table.lock().unwrap();
        if now - t.checked < 10.0 {
            return;
        }
        t.checked = now;
        let Some(p) = path else { return };
        let m = std::fs::metadata(&p).and_then(|m| m.modified()).ok();
        if m == t.extra_mtime {
            return;
        }
        t.extra_mtime = m;
        let (ex, _) = parse_table(&std::fs::read_to_string(&p).unwrap_or_default());
        t.extra = ex
            .into_iter()
            .map(|(k, mut c)| {
                c.rpc.retain(|u| extra_url_ok(u));
                c.drpc = None;
                (k, c)
            })
            .filter(|(_, c)| !c.rpc.is_empty())
            .collect();
    }

    pub fn resolve(&self, chain: &str) -> Option<(String, ChainDef)> {
        self.reload_extra();
        let t = self.table.lock().unwrap();
        let c = chain.to_ascii_lowercase();
        let c = t.aliases.get(&c).cloned().unwrap_or(c);
        if let Some(d) = t.base.get(&c) {
            return Some((c, d.clone()));
        }
        // Numeric identifiers resolve by chainId.
        if let Ok(id) = c.parse::<u64>() {
            for (k, d) in t.base.iter().chain(t.extra.iter()) {
                if d.chain_id == id {
                    return Some((k.clone(), d.clone()));
                }
            }
        }
        t.extra.get(&c).map(|d| (c.clone(), d.clone()))
    }

    fn key(&self) -> Option<String> {
        if std::env::var_os("DRPC_KEY_OFF").is_some() {
            return None;
        }
        let p = self.key_path.lock().unwrap().clone()?;
        let m = std::fs::metadata(&p).and_then(|m| m.modified()).ok()?;
        let mut kc = self.key_cache.lock().unwrap();
        if kc.0 != Some(m) {
            let k = std::fs::read_to_string(&p)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            *kc = (Some(m), k);
        }
        kc.1.clone()
    }

    pub fn has_key(&self) -> bool {
        self.key().is_some()
    }

    /// Upstream order: `(url, display_host, attach_drpc_key)` using live-lane ordering
    /// (keyed dRPC first when configured).
    pub fn upstreams(&self, d: &ChainDef) -> Vec<(String, String, bool)> {
        self.upstreams_for(d, Lane::Live)
    }

    /// Lane-aware upstream ordering. `research` tries public endpoints first and falls
    /// back to keyed dRPC last so bulk scans do not exhaust keyed quota needed by higher lanes.
    pub fn upstreams_for(&self, d: &ChainDef, lane: Lane) -> Vec<(String, String, bool)> {
        let mut v = vec![];
        let keyed = if let (Some(net), true) = (&d.drpc, self.has_key()) {
            let u = self.drpc_url.lock().unwrap().replace("{net}", net);
            Some((u, format!("drpc-key/{net}"), true))
        } else {
            None
        };
        let research = lane == Lane::Research;
        if !research {
            v.extend(keyed.clone());
        }
        for u in &d.rpc {
            v.push((u.clone(), host_of(u), false));
        }
        if research {
            v.extend(keyed);
        }
        v
    }

    fn banned_left(&self, url: &str, now: f64) -> f64 {
        self.ban
            .lock()
            .unwrap()
            .get(url)
            .map(|b| b.until - now)
            .unwrap_or(0.0)
    }

    fn set_up_ban(&self, url: &str, host: &str, secs: f64, reason: &str) {
        let now = now_s();
        let mut m = self.ban.lock().unwrap();
        let b = m.entry(url.to_string()).or_default();
        if now + secs > b.until {
            b.until = now + secs;
        }
        b.reason = reason.chars().take(120).collect();
        drop(m);
        eprintln!("[restweir] rpc {host}: {reason}; cooling down for {secs:.0}s");
    }

    fn up_note(&self, host: &str, ok: bool) {
        let mut m = self.up_stats.lock().unwrap();
        let e = m.entry(host.to_string()).or_default();
        if ok {
            e.0 += 1
        } else {
            e.1 += 1
        }
    }

    /// Append one minute of per-caller totals and evict buckets older than 24 hours.
    pub fn note_minute(&self, ts: i64, rows: &HashMap<String, (u64, u64, u64)>) {
        let mut d = self.day.lock().unwrap();
        for (c, &(ok, err, req)) in rows {
            d.entry(c.clone())
                .or_default()
                .push_back((ts, ok, err, req));
        }
        for q in d.values_mut() {
            while q.front().is_some_and(|e| e.0 < ts - 86400) {
                q.pop_front();
            }
        }
        d.retain(|_, q| !q.is_empty());
    }

    pub fn day_json(&self, ts: i64) -> Value {
        let d = self.day.lock().unwrap();
        let mut cs = Map::new();
        for (c, q) in d.iter() {
            let (mut ok, mut err, mut req, mut last_ok, mut last_err) =
                (0u64, 0u64, 0u64, 0i64, 0i64);
            for &(t, o, e, r) in q {
                if t < ts - 86400 {
                    continue;
                }
                ok += o;
                err += e;
                req += r;
                if o > 0 {
                    last_ok = last_ok.max(t);
                }
                if e > 0 {
                    last_err = last_err.max(t);
                }
            }
            let m: Vec<Value> = q.iter().map(|&(t, o, e, r)| json!([t, o, e, r])).collect();
            cs.insert(
                c.clone(),
                json!({
                    "ok": ok,
                    "err": err,
                    "req": req,
                    "err_rate": if ok + err > 0 { err as f64 / (ok + err) as f64 } else { 0.0 },
                    "last_ok_t": last_ok,
                    "last_err_t": last_err,
                    "m": m
                }),
            );
        }
        json!({"t": ts, "window_s": 86400, "callers": cs})
    }

    fn load_day(&self, p: &PathBuf) {
        let Ok(s) = std::fs::read_to_string(p) else {
            return;
        };
        let Ok(v) = serde_json::from_str::<Value>(&s) else {
            return;
        };
        let mut d = self.day.lock().unwrap();
        if let Some(cs) = v.get("callers").and_then(|x| x.as_object()) {
            for (c, o) in cs {
                let q: VecDeque<(i64, u64, u64, u64)> = o
                    .get("m")
                    .and_then(|m| m.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|e| {
                                Some((
                                    e.get(0)?.as_i64()?,
                                    e.get(1)?.as_u64()?,
                                    e.get(2)?.as_u64()?,
                                    e.get(3).and_then(|x| x.as_u64()).unwrap_or(0),
                                ))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                if !q.is_empty() {
                    d.insert(c.clone(), q);
                }
            }
        }
    }

    pub fn status(&self) -> Value {
        let now = now_s();
        self.reload_extra();
        let t = self.table.lock().unwrap();
        let bans = self.ban.lock().unwrap();
        let ups = self.up_stats.lock().unwrap();
        let mut chains = Map::new();
        let key = self.has_key();
        for (k, d) in t.base.iter() {
            let mut rows = vec![];
            if let (Some(net), true) = (&d.drpc, key) {
                let u = self.drpc_url.lock().unwrap().replace("{net}", net);
                let h = format!("drpc-key/{net}");
                let b = bans.get(&u).cloned().unwrap_or_default();
                let s = ups.get(&h).cloned().unwrap_or_default();
                rows.push(json!({
                    "up": h,
                    "banned_s": (b.until - now).max(0.0),
                    "reason": b.reason,
                    "ok": s.0,
                    "fail": s.1
                }));
            }
            for u in &d.rpc {
                let h = host_of(u);
                let b = bans.get(u).cloned().unwrap_or_default();
                let s = ups.get(&h).cloned().unwrap_or_default();
                rows.push(json!({
                    "up": h,
                    "banned_s": (b.until - now).max(0.0),
                    "reason": b.reason,
                    "ok": s.0,
                    "fail": s.1
                }));
            }
            chains.insert(k.clone(), Value::Array(rows));
        }
        json!({
            "drpc_key": key,
            "chains": chains,
            "extra_chains": t.extra.len(),
            "cache_n": self.cache.lock().unwrap().len()
        })
    }
}

pub struct RpcAnswer {
    pub status: u16,
    pub how: &'static str,
    pub body: Bytes,
    pub upstream: Option<String>,
}

fn fail_body(id: &Value, code: i64, msg: &str) -> Bytes {
    Bytes::from(
        json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}}).to_string(),
    )
}

impl Relay {
    pub async fn rpc_handle(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        chain: &str,
        body: &[u8],
        max_wait: Option<f64>,
    ) -> RpcAnswer {
        let t0 = std::time::Instant::now();
        let a = self.rpc_inner(lane, caller, chain, body, max_wait).await;
        self.stats
            .lock()
            .unwrap()
            .lat_ms
            .entry(lane)
            .or_default()
            .push((t0.elapsed().as_secs_f64() * 1000.0) as f32);
        a
    }

    async fn rpc_inner(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        chain: &str,
        body: &[u8],
        max_wait: Option<f64>,
    ) -> RpcAnswer {
        let ans = |status: u16, how: &'static str, body: Bytes, up: Option<String>| RpcAnswer {
            status,
            how,
            body,
            upstream: up,
        };
        let Some((chain, def)) = self.rpc.resolve(chain) else {
            return ans(
                404,
                "fail",
                Bytes::from(json!({"error": "unknown_chain", "chain": chain}).to_string()),
                None,
            );
        };
        let venue = format!("rpc.{chain}");
        let Ok(v) = serde_json::from_slice::<Value>(body) else {
            self.count(lane, caller, &venue, "bad", |c| {
                c.req += 1;
                c.denied += 1
            });
            return ans(
                400,
                "fail",
                fail_body(&Value::Null, -32700, "parse error"),
                None,
            );
        };
        let items: Vec<&Value> = match &v {
            Value::Array(a) if !a.is_empty() && a.len() <= 1000 => a.iter().collect(),
            Value::Object(_) => vec![&v],
            _ => {
                self.count(lane, caller, &venue, "bad", |c| {
                    c.req += 1;
                    c.denied += 1
                });
                return ans(
                    400,
                    "fail",
                    fail_body(&Value::Null, -32600, "invalid request"),
                    None,
                );
            }
        };
        let is_batch = v.is_array();
        for it in &items {
            let m = it.get("method").and_then(|m| m.as_str()).unwrap_or("");
            if !READ_METHODS.contains(&m) {
                let ep: String = m
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .take(48)
                    .collect();
                self.count(lane, caller, &venue, &ep, |c| {
                    c.req += 1;
                    c.denied += 1
                });
                let id = if is_batch {
                    Value::Null
                } else {
                    it.get("id").cloned().unwrap_or(Value::Null)
                };
                return ans(
                    403,
                    "fail",
                    Bytes::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32601,
                                "message": format!("method_not_relayed: {m} (read-only methods only)")
                            }
                        })
                        .to_string(),
                    ),
                    None,
                );
            }
        }
        let budget = max_wait
            .unwrap_or_else(|| lane_budget(lane))
            .clamp(1.0, 300.0);
        let deadline = now_s() + budget;
        if is_batch {
            let ep = "batch";
            self.count(lane, caller, &venue, ep, |c| c.req += 1);
            let out = self
                .rpc_forward(lane, caller, &venue, ep, &def, &v, deadline)
                .await;
            return match out {
                Ok((j, host, cap)) => {
                    self.count(lane, caller, &venue, ep, |c| {
                        if cap {
                            c.err += 1
                        } else {
                            c.ok += 1
                        }
                    });
                    ans(200, "miss", Bytes::from(j.to_string()), Some(host))
                }
                Err(f) => {
                    self.count(lane, caller, &venue, ep, |c| c.err += 1);
                    ans(
                        f.status,
                        "fail",
                        fail_body(&Value::Null, -32603, &format!("relay: {}", f.reason)),
                        None,
                    )
                }
            };
        }
        let id = v.get("id").cloned().unwrap_or(Value::Null);
        let method = v["method"].as_str().unwrap_or("").to_string();
        let params = v.get("params").cloned().unwrap_or_else(|| json!([]));
        let ep = method.as_str();
        self.count(lane, caller, &venue, ep, |c| c.req += 1);
        let ttl = rpc_ttl_lane(&method, &params, lane);
        let key = format!("{chain}|{method}|{params}");
        // Separate research coalescing keys because research tries public upstreams before keyed dRPC.
        let fkey = if lane == Lane::Research {
            format!("r|{key}")
        } else {
            key.clone()
        };
        let reply = |mut j: Value| -> Bytes {
            if let Some(o) = j.as_object_mut() {
                o.insert("id".into(), id.clone());
                o.entry("jsonrpc").or_insert(json!("2.0"));
            }
            Bytes::from(j.to_string())
        };
        if ttl > 0.0 {
            let hit = self
                .rpc
                .cache
                .lock()
                .unwrap()
                .get(&key)
                .filter(|e| now_s() - e.0 < ttl)
                .map(|e| e.1.clone());
            if let Some(j) = hit {
                self.count(lane, caller, &venue, ep, |c| {
                    c.hit += 1;
                    c.ok += 1
                });
                return ans(200, "hit", reply(j), None);
            }
        }
        let cell = {
            let mut m = self.rpc.inflight.lock().unwrap();
            m.entry(fkey.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let leader = std::sync::atomic::AtomicBool::new(false);
        let payload = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let out = cell
            .get_or_init(|| {
                leader.store(true, std::sync::atomic::Ordering::Relaxed);
                self.rpc_forward(lane, caller, &venue, ep, &def, &payload, deadline)
            })
            .await
            .clone();
        let is_leader = leader.into_inner();
        if is_leader {
            self.rpc.inflight.lock().unwrap().remove(&fkey);
            if let (Ok((j, _, false)), true) = (&out, ttl > 0.0) {
                if j.get("result").is_some() {
                    let mut c = self.rpc.cache.lock().unwrap();
                    if c.len() > 20_000 {
                        c.clear();
                    }
                    c.insert(key.clone(), (now_s(), j.clone()));
                }
            }
        } else {
            self.count(lane, caller, &venue, ep, |c| c.coalesced += 1);
        }
        match out {
            Ok((j, host, cap)) => {
                self.count(lane, caller, &venue, ep, |c| {
                    if cap {
                        c.err += 1
                    } else {
                        c.ok += 1
                    }
                });
                ans(
                    200,
                    if is_leader { "miss" } else { "coalesced" },
                    reply(j),
                    Some(host),
                )
            }
            Err(f) => {
                self.count(lane, caller, &venue, ep, |c| c.err += 1);
                ans(
                    f.status,
                    "fail",
                    fail_body(&id, -32603, &format!("relay: {}", f.reason)),
                    None,
                )
            }
        }
    }

    /// Try upstreams in order. Returns `Ok((json, host, ended_on_capability_error))`.
    #[allow(clippy::too_many_arguments)]
    async fn rpc_forward(
        &self,
        lane: Lane,
        caller: &str,
        venue: &str,
        ep: &str,
        def: &ChainDef,
        payload: &Value,
        deadline: f64,
    ) -> RpcOutcome {
        let now = now_s();
        let all = self.rpc.upstreams_for(def, lane);
        if all.is_empty() {
            return Err(RpcFail {
                status: 502,
                reason: "no_upstream".into(),
            });
        }
        let mut order: Vec<_> = all
            .iter()
            .filter(|u| self.rpc.banned_left(&u.0, now) <= 0.0)
            .cloned()
            .collect();
        if order.is_empty() {
            // When all providers are cooling down, try one pass sorted by soonest expiry.
            let mut b = all.clone();
            b.sort_by(|x, y| {
                self.rpc
                    .banned_left(&x.0, now)
                    .total_cmp(&self.rpc.banned_left(&y.0, now))
            });
            order = b;
            self.count(lane, caller, venue, ep, |c| c.banned += 1);
        }
        let body = payload.to_string();
        let is_batch = payload.is_array();
        let mut last_cap: Option<(Value, String)> = None;
        let mut last_reason = String::from("no_attempt");
        let key = self.rpc.key();
        for (i, (url, host, keyed)) in order.iter().enumerate() {
            let left = deadline - now_s();
            if left <= 0.05 {
                last_reason = format!("deadline {last_reason}");
                break;
            }
            if i > 0 {
                self.count(lane, caller, venue, ep, |c| c.failover += 1);
            }
            self.count(lane, caller, venue, ep, |c| c.upstream += 1);
            let mut rq = self
                .rpc
                .http
                .post(url)
                .header("content-type", "application/json")
                .timeout(Duration::from_secs_f64(left.min(method_timeout(ep))));
            if *keyed {
                let Some(k) = key.as_deref() else { continue };
                rq = rq.header("Drpc-Key", k);
            }
            let t0 = std::time::Instant::now();
            let r = rq.body(body.clone()).send().await;
            let r = match r {
                Ok(r) => r,
                Err(e) => {
                    let why = if e.is_timeout() {
                        "timeout".to_string()
                    } else {
                        format!("io {}", e.without_url())
                    };
                    self.rpc.set_up_ban(url, host, self.rpc.ban_io_s, &why);
                    self.rpc.up_note(host, false);
                    last_reason = format!("{host} {why}");
                    continue;
                }
            };
            let status = r.status().as_u16();
            let retry = r
                .headers()
                .get("retry-after")
                .and_then(|h| h.to_str().ok())
                .and_then(|s| s.trim().parse::<f64>().ok());
            let bytes = r.bytes().await;
            self.stats
                .lock()
                .unwrap()
                .up_lat_ms
                .entry(lane)
                .or_default()
                .push((t0.elapsed().as_secs_f64() * 1000.0) as f32);
            if status == 429 {
                self.count(lane, caller, venue, ep, |c| c.u429 += 1);
                self.rpc.set_up_ban(
                    url,
                    host,
                    retry.unwrap_or(0.0).max(self.rpc.ban_429_s),
                    "http 429",
                );
                self.rpc.up_note(host, false);
                last_reason = format!("{host} http 429");
                continue;
            }
            if status >= 500 || status == 401 || status == 403 {
                let secs = if status == 401 || status == 403 {
                    self.rpc.ban_io_s.max(BAN_AUTH_S)
                } else {
                    self.rpc.ban_io_s
                };
                self.rpc
                    .set_up_ban(url, host, secs, &format!("http {status}"));
                self.rpc.up_note(host, false);
                last_reason = format!("{host} http {status}");
                continue;
            }
            let j = match bytes
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            {
                Some(j) => j,
                None => {
                    self.rpc.set_up_ban(
                        url,
                        host,
                        self.rpc.ban_io_s,
                        &format!("http {status} not json"),
                    );
                    self.rpc.up_note(host, false);
                    last_reason = format!("{host} http {status} not json");
                    continue;
                }
            };
            // Inspect response payload shape to distinguish valid answers from rate/capability errors.
            let kind = if is_batch {
                match &j {
                    Value::Array(a) => {
                        let ks: Vec<ErrKind> = a
                            .iter()
                            .filter_map(|x| x.get("error"))
                            .map(classify_err)
                            .collect();
                        if ks.contains(&ErrKind::RateLimit) {
                            ErrKind::RateLimit
                        } else {
                            ErrKind::Answer
                        }
                    }
                    other => other
                        .get("error")
                        .map(classify_err)
                        .map(|k| {
                            if k == ErrKind::Answer {
                                ErrKind::Capability
                            } else {
                                k
                            }
                        })
                        .unwrap_or(ErrKind::Capability),
                }
            } else if j.get("result").is_some() {
                ErrKind::Answer
            } else if let Some(e) = j.get("error") {
                classify_err(e)
            } else {
                ErrKind::Capability
            };
            match kind {
                ErrKind::Answer => {
                    self.rpc.up_note(host, true);
                    return Ok((j, host.clone(), false));
                }
                ErrKind::RateLimit => {
                    self.count(lane, caller, venue, ep, |c| c.u429 += 1);
                    self.rpc.set_up_ban(
                        url,
                        host,
                        retry.unwrap_or(0.0).max(self.rpc.ban_429_s),
                        "rpc rate limit",
                    );
                    self.rpc.up_note(host, false);
                    last_reason = format!("{host} rpc rate limit");
                }
                ErrKind::Capability => {
                    self.rpc.up_note(host, false);
                    let msg: String = j
                        .get("error")
                        .map(|e| e.to_string())
                        .unwrap_or_default()
                        .chars()
                        .take(120)
                        .collect();
                    last_reason = format!("{host} {msg}");
                    last_cap = Some((j, host.clone()));
                }
            }
        }
        if let Some((j, h)) = last_cap {
            return Ok((j, h, true));
        }
        let mut reason = format!("all_upstreams_failed: {last_reason}");
        if let Some(k) = key.as_deref() {
            reason = reason.replace(k, "***");
        }
        Err(RpcFail {
            status: 502,
            reason,
        })
    }
}
