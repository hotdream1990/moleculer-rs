// Ported from moleculerjs/moleculer src/health.js
//
// Values the OS does not expose without native calls (load and memory outside Linux) are null.

use std::{
    net::UdpSocket,
    sync::OnceLock,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};

static STARTED: OnceLock<Instant> = OnceLock::new();

/// Marks the process start, for `process.uptime`.
pub(crate) fn mark_start() {
    STARTED.get_or_init(Instant::now);
}

/// Process uptime at `at`, in whole seconds: Moleculer's `Math.round(process.uptime())`.
pub(crate) fn uptime_at(at: Instant) -> u64 {
    STARTED
        .get()
        .map_or(0.0, |s| at.saturating_duration_since(*s).as_secs_f64())
        .round() as u64
}

/// The `$node.health` answer.
pub(crate) fn status() -> Value {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let load = read("/proc/loadavg").map(|s| {
        let mut parts = s.split_whitespace().map(|p| p.parse::<f64>().ok());
        [(); 3].map(|_| parts.next().flatten())
    });
    let [load1, load5, load15] = load.unwrap_or_default();
    let utilization = load1.map(|l| ((l * 100.0 / cores as f64).floor() as u64).min(100));
    let (free, total) = memory().unzip();
    let percent = free.zip(total).map(|(f, t)| f as f64 * 100.0 / t as f64);
    let uptime =
        read("/proc/uptime").and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok());
    // In KiB, so right whatever the page size.
    let rss = read("/proc/self/status").and_then(|s| {
        let line = s.lines().find(|l| l.starts_with("VmRSS:"))?;
        Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? * 1024)
    });
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    json!({
        "cpu": { "load1": load1, "load5": load5, "load15": load15, "cores": cores, "utilization": utilization },
        "mem": { "free": free, "total": total, "percent": percent },
        "os": {
            "uptime": uptime,
            "type": os_type(),
            "release": read("/proc/sys/kernel/osrelease").map(|s| s.trim().to_owned()),
            "hostname": gethostname::gethostname().to_string_lossy(),
            "arch": arch(),
            "platform": platform(),
            "user": {},
        },
        "process": {
            "pid": std::process::id(),
            "memory": { "rss": rss },
            "uptime": STARTED.get().map_or(0.0, |s| s.elapsed().as_secs_f64()),
            // Not the real arguments: they can hold secrets and any peer can ask for this.
            "argv": [],
        },
        "client": crate::transit::client_info(),
        "net": { "ip": primary_ip().into_iter().collect::<Vec<_>>() },
        "time": { "now": now.as_millis() as u64, "iso": iso(now.as_secs(), now.subsec_millis()), "utc": utc(now.as_secs()) },
    })
}

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

/// Free (available) and total memory in bytes, from `/proc/meminfo`.
fn memory() -> Option<(u64, u64)> {
    let info = read("/proc/meminfo")?;
    let field = |name: &str| {
        let line = info.lines().find(|l| l.starts_with(name))?;
        Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? * 1024)
    };
    Some((field("MemAvailable:")?, field("MemTotal:")?))
}

/// Node's `os.type()`.
fn os_type() -> &'static str {
    match std::env::consts::OS {
        "linux" => "Linux",
        "macos" => "Darwin",
        "windows" => "Windows_NT",
        other => other,
    }
}

/// Node's `os.platform()`.
fn platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// Node's `os.arch()`.
fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        "x86" => "ia32",
        other => other,
    }
}

/// The address used for outgoing traffic; no packet is sent.
fn primary_ip() -> Option<String> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    Some(socket.local_addr().ok()?.ip().to_string())
}

/// Civil date of a Unix day number.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

fn iso(secs: u64, millis: u32) -> String {
    let (y, m, d) = civil((secs / 86_400) as i64);
    let t = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        t / 3600,
        t / 60 % 60,
        t % 60
    )
}

fn utc(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = secs / 86_400;
    let (y, m, d) = civil(days as i64);
    let t = secs % 86_400;
    let (wd, mon) = (DAYS[(days % 7) as usize], MONTHS[m as usize - 1]);
    format!(
        "{wd}, {d:02} {mon} {y} {:02}:{:02}:{:02} GMT",
        t / 3600,
        t / 60 % 60,
        t % 60
    )
}
