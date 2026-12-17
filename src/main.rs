//! Local HTTP relay server for public exchange REST APIs and read-only EVM JSON-RPC
//! (see `lib.rs` for routing and metering details).
use clap::Parser;
use restweir::{now_s, router, venues, Relay};
use std::{io::Write, net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(
    name = "restweir",
    about = "Rate-limited local HTTP relay for public exchange REST APIs and read-only EVM JSON-RPC"
)]
struct Cli {
    /// Loopback address to bind the HTTP server to
    #[arg(long, default_value = "127.0.0.1:18878")]
    listen: SocketAddr,
    /// Directory for per-minute stats, status snapshots, and persisted ban state
    #[arg(long, default_value = "./restweir-stats")]
    stats_dir: PathBuf,
    /// Optional InfluxDB v1 write endpoint (leave empty to disable)
    #[arg(long, default_value = "")]
    influx: String,
    /// Optional JSON file with extra EVM JSON-RPC chains (defaults to <stats_dir>/rpc_extra.json)
    #[arg(long, default_value = "")]
    rpc_extra: String,
    /// Optional path to a file containing a dRPC API key (never logged or exposed)
    #[arg(long, default_value = "")]
    drpc_key: String,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if !cli.listen.ip().is_loopback() {
        return Err("listen must be loopback".into());
    }
    std::fs::create_dir_all(&cli.stats_dir)?;
    let relay = Relay::new(venues(), Some(cli.stats_dir.clone()));
    if !cli.rpc_extra.is_empty() {
        *relay.rpc.extra_path.lock().unwrap() = Some(PathBuf::from(&cli.rpc_extra));
    }
    if !cli.drpc_key.is_empty() {
        *relay.rpc.key_path.lock().unwrap() = Some(PathBuf::from(&cli.drpc_key));
    }
    let r2 = relay.clone();
    let dir = cli.stats_dir.clone();
    let influx = cli.influx.clone();
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let mut n = 0u32;
        loop {
            let now = now_s();
            let next = (now / 60.0).floor() * 60.0 + 60.0;
            tokio::time::sleep(Duration::from_secs_f64(next - now)).await;
            let ts = next as i64 - 60;
            let (mut row, lines) = r2.drain(ts);
            row["status"] = r2.status();
            if let Ok(mut f) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("stats_1m.jsonl"))
            {
                let _ = writeln!(f, "{row}");
            }
            let _ = std::fs::write(dir.join("status.json"), r2.status().to_string());
            if !influx.is_empty() && !lines.is_empty() {
                let _ = http.post(&influx).body(lines.join("\n")).send().await;
            }
            n += 1;
            if n.is_multiple_of(5) {
                r2.sweep();
            }
        }
    });
    let listener = tokio::net::TcpListener::bind(cli.listen).await?;
    axum::serve(listener, router(relay)).await?;
    Ok(())
}
