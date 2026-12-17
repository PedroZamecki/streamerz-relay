//! Stress test: runs the relay binary against a fake Kick, then measures acknowledgement and
//! delivery times, lost and repeated events, memory and CPU through a steady rate, a burst with a
//! desktop that stops reading, and a restart.
//!
//!   cargo build --release --features bench
//!   target/release/relay-bench --relay target/release/streamerz-relay [--rate 100] [--seconds 30]
//!       [--broadcasters 50] [--desktops 2] [--burst-seconds 10] [--concurrency 64] [--workers 2]
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use streamerz_relay::fake::{FakeKick, new_key, sign};
use tokio::process::{Child, Command};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const SECRET: &str = "bench-secret-bench-secret-bench-secret-00";

struct Args {
    relay: String,
    rate: u64,
    seconds: u64,
    broadcasters: u64,
    desktops: usize,
    burst_seconds: u64,
    concurrency: usize,
    workers: String,
}

fn args() -> Args {
    let mut a = Args {
        relay: "target/release/streamerz-relay".into(),
        rate: 100,
        seconds: 30,
        broadcasters: 50,
        desktops: 2,
        burst_seconds: 10,
        concurrency: 64,
        workers: "2".into(),
    };
    let list: Vec<String> = std::env::args().skip(1).collect();
    for pair in list.chunks(2) {
        let value = pair.get(1).cloned().unwrap_or_default();
        let number = || {
            value
                .parse()
                .unwrap_or_else(|_| panic!("{} needs a number", pair[0]))
        };
        match pair[0].as_str() {
            "--relay" => a.relay = value.clone(),
            "--rate" => a.rate = number(),
            "--seconds" => a.seconds = number(),
            "--broadcasters" => a.broadcasters = number(),
            "--desktops" => a.desktops = number() as usize,
            "--burst-seconds" => a.burst_seconds = number(),
            "--concurrency" => a.concurrency = number() as usize,
            "--workers" => a.workers = value.clone(),
            other => panic!("unknown option {other}"),
        }
    }
    a
}

/// What every desktop got, and when each event was sent.
#[derive(Default)]
struct Ledger {
    sent: Mutex<HashMap<String, (Instant, u64)>>,
    delivery_us: Mutex<Vec<u64>>,
    delivered: AtomicUsize,
    repeats: AtomicUsize,
    last_seen: Mutex<HashMap<u64, String>>,
}

struct Phase {
    name: &'static str,
    posted: usize,
    ok: usize,
    failed: usize,
    ack_us: Vec<u64>,
    expected: usize,
    delivered: usize,
    repeats: usize,
    delivery_us: Vec<u64>,
    seconds: f64,
    rss_kb: u64,
    peak_kb: u64,
    cpu: f64,
}

fn pct(values: &mut [u64], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_unstable();
    let i = ((values.len() as f64 - 1.0) * p).round() as usize;
    values[i] as f64 / 1000.0
}

fn proc_mem(pid: u32) -> (u64, u64) {
    let text = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let field = |name: &str| {
        text.lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

/// CPU seconds the process has used.
fn proc_cpu(pid: u32) -> f64 {
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let after = text.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    // utime and stime are fields 14 and 15; `after` starts at field 3.
    (ticks(11) + ticks(12)) / 100.0
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn spawn_relay(args: &Args, kick: &str, dir: &std::path::Path, port: u16) -> Child {
    let child = Command::new(&args.relay)
        .env_clear()
        .env("KICK_CLIENT_ID", "client-id")
        .env("KICK_CLIENT_SECRET", "client-secret")
        .env("RELAY_SHARED_SECRET", SECRET)
        .env("DATA_DIR", dir)
        .env("PORT", port.to_string())
        .env("KICK_API_URL", format!("{kick}/public/v1"))
        .env("KICK_TOKEN_URL", format!("{kick}/oauth/token"))
        .env("WORKERS", &args.workers)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("start the relay");
    let http = reqwest::Client::new();
    for _ in 0..200 {
        if http
            .get(format!("http://127.0.0.1:{port}/healthz"))
            .send()
            .await
            .is_ok()
        {
            return child;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the relay did not start");
}

async fn desktop(port: u16, uid: u64, after: Option<String>, ledger: Arc<Ledger>) {
    let query = after.map(|a| format!("?after={a}")).unwrap_or_default();
    let mut request = format!("ws://127.0.0.1:{port}/api/v1/desktop/kick/events/{uid}{query}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {SECRET}").parse().unwrap());
    let (socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("desktop refused");
    let (mut sink, mut stream) = socket.split();
    let mut seen = HashSet::new();
    tokio::spawn(async move {
        while let Some(Ok(message)) = stream.next().await {
            match message {
                Message::Text(text) => {
                    let id = text
                        .split("\"id\":\"")
                        .nth(1)
                        .and_then(|r| r.split('"').next())
                        .unwrap_or("")
                        .to_owned();
                    let at = ledger.sent.lock().unwrap().get(&id).map(|(t, _)| *t);
                    if !seen.insert(id.clone()) {
                        ledger.repeats.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    ledger.delivered.fetch_add(1, Ordering::Relaxed);
                    if let Some(at) = at {
                        ledger
                            .delivery_us
                            .lock()
                            .unwrap()
                            .push(at.elapsed().as_micros() as u64);
                    }
                    ledger.last_seen.lock().unwrap().insert(uid, id);
                }
                Message::Ping(p) => {
                    let _ = sink.send(Message::Pong(p)).await;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });
}

/// A desktop that connects and then never reads.
async fn stuck_desktop(
    port: u16,
    uid: u64,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut request = format!("ws://127.0.0.1:{port}/api/v1/desktop/kick/events/{uid}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {SECRET}").parse().unwrap());
    let (socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("desktop refused");
    socket
}

struct Poster {
    http: reqwest::Client,
    url: String,
    key: rsa::RsaPrivateKey,
    sequence: AtomicU64,
    ledger: Arc<Ledger>,
    broadcasters: u64,
    /// Post every event to this channel instead.
    fixed: Option<u64>,
    pool: Mutex<Vec<Signed>>,
}

struct Signed {
    uid: u64,
    id: String,
    time: String,
    body: String,
    signature: String,
}

impl Poster {
    /// Posts one follow for a broadcaster chosen in turn; returns the status and how long it took.
    /// One signed follow for a broadcaster chosen in turn.
    fn make(&self) -> Signed {
        let n = self.sequence.fetch_add(1, Ordering::Relaxed);
        let uid = self.fixed.unwrap_or(1000 + n % self.broadcasters);
        let id = format!("01JFGT0Y9Z{:016}", n + 1);
        let time = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let body = json!({ "broadcaster": { "user_id": uid, "username": "streamer", "channel_slug": "streamer" },
            "follower": { "user_id": 7 + n, "username": "fan", "channel_slug": "fan", "is_anonymous": false } })
        .to_string();
        let signature = sign(&self.key, &id, &time, &body);
        Signed {
            uid,
            id,
            time,
            body,
            signature,
        }
    }

    /// Signs `count` events ahead on every core, so a burst measures the relay, not the signing.
    fn presign(self: &Arc<Self>, count: usize) {
        let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
        let made: Vec<Signed> = std::thread::scope(|scope| {
            let parts: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        (0..count / threads)
                            .map(|_| self.make())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            parts.into_iter().flat_map(|p| p.join().unwrap()).collect()
        });
        self.pool.lock().unwrap().extend(made);
    }

    /// Posts one follow; returns the status and how long it took.
    async fn post(&self) -> (u16, u64) {
        let ready = self.pool.lock().unwrap().pop();
        let Signed {
            uid,
            id,
            time,
            body,
            signature,
        } = ready.unwrap_or_else(|| self.make());
        let started = Instant::now();
        self.ledger
            .sent
            .lock()
            .unwrap()
            .insert(id.clone(), (started, uid));
        let result = self
            .http
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Kick-Event-Type", "channel.followed")
            .header("Kick-Event-Version", "1")
            .header("Kick-Event-Message-Id", id)
            .header("Kick-Event-Message-Timestamp", time)
            .header("Kick-Event-Signature", signature)
            .body(body)
            .send()
            .await;
        (
            result.map(|r| r.status().as_u16()).unwrap_or(0),
            started.elapsed().as_micros() as u64,
        )
    }
}

async fn wait_for_deliveries(ledger: &Ledger, expected: usize) {
    for _ in 0..200 {
        if ledger.delivered.load(Ordering::Relaxed) >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn reset(ledger: &Ledger) {
    ledger.delivery_us.lock().unwrap().clear();
    ledger.delivered.store(0, Ordering::Relaxed);
    ledger.repeats.store(0, Ordering::Relaxed);
}

#[allow(clippy::too_many_arguments)]
async fn run_phase(
    name: &'static str,
    poster: Arc<Poster>,
    pid: u32,
    rate: Option<u64>,
    seconds: u64,
    concurrency: usize,
    desktops: usize,
) -> Phase {
    reset(&poster.ledger);
    let cpu_before = proc_cpu(pid);
    let started = Instant::now();
    let results = Arc::new(Mutex::new(Vec::new()));
    let slots = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let end = started + Duration::from_secs(seconds);
    let mut ticks =
        rate.map(|r| tokio::time::interval(Duration::from_nanos(1_000_000_000 / r.max(1))));
    let mut tasks = tokio::task::JoinSet::new();
    while Instant::now() < end {
        if let Some(t) = ticks.as_mut() {
            t.tick().await;
        }
        let permit = slots.clone().acquire_owned().await.unwrap();
        let (poster, results) = (poster.clone(), results.clone());
        tasks.spawn(async move {
            let outcome = poster.post().await;
            results.lock().unwrap().push(outcome);
            drop(permit);
        });
        while tasks.try_join_next().is_some() {}
    }
    while tasks.join_next().await.is_some() {}
    let elapsed = started.elapsed().as_secs_f64();
    let results = std::mem::take(&mut *results.lock().unwrap());
    let ok = results.iter().filter(|(s, _)| *s == 204).count();
    let expected = ok * desktops;
    wait_for_deliveries(&poster.ledger, expected).await;
    let cpu = (proc_cpu(pid) - cpu_before) / started.elapsed().as_secs_f64() * 100.0;
    let (rss_kb, peak_kb) = proc_mem(pid);
    Phase {
        name,
        posted: results.len(),
        ok,
        failed: results.len() - ok,
        ack_us: results.iter().map(|(_, us)| *us).collect(),
        expected,
        delivered: poster.ledger.delivered.load(Ordering::Relaxed),
        repeats: poster.ledger.repeats.load(Ordering::Relaxed),
        delivery_us: std::mem::take(&mut *poster.ledger.delivery_us.lock().unwrap()),
        seconds: elapsed,
        rss_kb,
        peak_kb,
        cpu,
    }
}

fn print(phases: &mut [Phase]) {
    println!(
        "| Phase | Sent | Rate/s | 204 | Failed | Ack p50 / p95 / p99 / max ms | Delivered | Repeats | Delivery p50 / p95 / p99 ms | RSS / peak MB | CPU % |"
    );
    println!("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
    for p in phases {
        let max = p.ack_us.iter().max().copied().unwrap_or(0) as f64 / 1000.0;
        println!(
            "| {} | {} | {:.0} | {} | {} | {:.2} / {:.2} / {:.2} / {:.1} | {} of {} | {} | {:.2} / {:.2} / {:.2} | {:.1} / {:.1} | {:.1} |",
            p.name,
            p.posted,
            p.posted as f64 / p.seconds,
            p.ok,
            p.failed,
            pct(&mut p.ack_us, 0.5),
            pct(&mut p.ack_us, 0.95),
            pct(&mut p.ack_us, 0.99),
            max,
            p.delivered,
            p.expected,
            p.repeats,
            pct(&mut p.delivery_us, 0.5),
            pct(&mut p.delivery_us, 0.95),
            pct(&mut p.delivery_us, 0.99),
            p.rss_kb as f64 / 1024.0,
            p.peak_kb as f64 / 1024.0,
            p.cpu,
        );
    }
}

#[tokio::main]
async fn main() {
    let args = args();
    let kick = FakeKick::new(new_key());
    let key = kick.key.lock().unwrap().clone();
    let base = kick.start().await;
    let dir = std::env::temp_dir().join(format!("relay-bench-{}", std::process::id()));
    let port = free_port();
    let mut relay = spawn_relay(&args, &base, &dir, port).await;
    let pid = relay.id().unwrap();
    let (idle_rss, _) = proc_mem(pid);
    let ledger = Arc::new(Ledger::default());
    let connect = Instant::now();
    for uid in 1000..1000 + args.broadcasters {
        for _ in 0..args.desktops {
            desktop(port, uid, None, ledger.clone()).await;
        }
    }
    let connect_ms = connect.elapsed().as_secs_f64() * 1000.0;
    let (connected_rss, _) = proc_mem(pid);
    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(args.concurrency)
        .build()
        .unwrap();
    let poster = Arc::new(Poster {
        http,
        url: format!("http://127.0.0.1:{port}/api/v1/kick/events"),
        key,
        sequence: AtomicU64::new(0),
        ledger: ledger.clone(),
        broadcasters: args.broadcasters,
        fixed: None,
        pool: Mutex::new(vec![]),
    });
    let mut phases = vec![];
    phases.push(
        run_phase(
            "Steady",
            poster.clone(),
            pid,
            Some(args.rate),
            args.seconds,
            args.concurrency,
            args.desktops,
        )
        .await,
    );
    // A desktop that stops reading must not slow the rest or grow memory without bound.
    poster.presign((args.burst_seconds * 4000) as usize);
    let stuck = stuck_desktop(port, 1000).await;
    let burst = run_phase(
        "Burst, one desktop stuck",
        poster.clone(),
        pid,
        None,
        args.burst_seconds,
        args.concurrency,
        args.desktops,
    );
    let burst = burst.await;
    phases.push(burst);
    drop(stuck);

    // Restart: events stored before the stop come back to a desktop that resumes from its last one.
    let resume_uid = 1000 + args.broadcasters;
    desktop(port, resume_uid, None, ledger.clone()).await;
    let single = Poster {
        http: reqwest::Client::new(),
        url: poster.url.clone(),
        key: poster.key.clone(),
        sequence: AtomicU64::new(10_000_000),
        ledger: ledger.clone(),
        broadcasters: 1,
        fixed: Some(resume_uid),
        pool: Mutex::new(vec![]),
    };
    reset(&ledger);
    for _ in 0..20 {
        single.post().await;
    }
    wait_for_deliveries(&ledger, 20).await;
    let last = ledger.last_seen.lock().unwrap().get(&resume_uid).cloned();
    for _ in 0..50 {
        single.post().await;
    }
    unsafe_kill(pid, 15);
    let stopped = Instant::now();
    let _ = relay.wait().await;
    let mut relay = spawn_relay(&args, &base, &dir, port).await;
    let restart_ms = stopped.elapsed().as_secs_f64() * 1000.0;
    let new_pid = relay.id().unwrap();
    let before = ledger.delivered.load(Ordering::Relaxed);
    desktop(port, resume_uid, last, ledger.clone()).await;
    wait_for_deliveries(&ledger, before + 50).await;
    let resumed = ledger.delivered.load(Ordering::Relaxed) - before;

    println!("\n## streamerz-relay stress test\n");
    println!(
        "{} broadcasters x {} desktops, {} worker threads. Idle RSS {:.1} MB, {:.1} MB with every desktop connected (connected in {:.0} ms).\n",
        args.broadcasters,
        args.desktops,
        args.workers,
        idle_rss as f64 / 1024.0,
        connected_rss as f64 / 1024.0,
        connect_ms
    );
    print(&mut phases);
    println!(
        "\nRestart: stopped and serving again in {restart_ms:.0} ms; the resuming desktop got {resumed} of the 50 events sent before the stop (repeats: {}).",
        ledger.repeats.load(Ordering::Relaxed)
    );
    unsafe_kill(new_pid, 15);
    let _ = relay.wait().await;
    let _ = std::fs::remove_dir_all(&dir);
}

fn unsafe_kill(pid: u32, signal: i32) {
    let _ = std::process::Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status();
}
