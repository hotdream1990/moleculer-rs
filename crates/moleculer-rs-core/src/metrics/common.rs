// Ported from moleculerjs/moleculer src/metrics/commons.js
// Process and OS metrics from std and Linux /proc. Values that need native calls (network
// interfaces, V8 heap, timezone offset) are left out; /proc based ones are missing elsewhere.

use std::{
    fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::{Metric, MetricKind::*, MetricRegistry, constants::*, core::define};

pub(super) struct Common {
    start: Instant,
    last_cpu: Mutex<Option<(f64, f64)>>,
    last_collect: Mutex<Option<Instant>>,
    m: Vec<Arc<Metric>>,
}

fn proc(path: &str) -> Option<String> {
    fs::read_to_string(path).ok()
}

/// Value of a `Key: 123 kB` line, in bytes.
fn kb(text: &str, key: &str) -> Option<f64> {
    let line = text
        .lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))?;
    Some(line.split_whitespace().next()?.parse::<f64>().ok()? * 1024.0)
}

impl Common {
    pub fn new(r: &MetricRegistry) -> Self {
        let bytes = |name, help| define(r, Gauge, name, help, "byte", &[], false);
        let gauge = |name, help, unit| define(r, Gauge, name, help, unit, &[], false);
        let info = |name, help| define(r, Info, name, help, "", &[], false);
        let m = vec![
            bytes(PROCESS_MEMORY_RSS, "Process RSS size"),
            gauge(PROCESS_UPTIME, "Process uptime", "second"),
            bytes(OS_MEMORY_FREE, "OS free memory size"),
            bytes(OS_MEMORY_USED, "OS used memory size"),
            bytes(OS_MEMORY_TOTAL, "OS total memory size"),
            gauge(OS_UPTIME, "OS uptime", "second"),
            gauge(OS_DATETIME_UNIX, "Current datetime in Unix format", ""),
            info(OS_DATETIME_ISO, "Current datetime in ISO string"),
            info(OS_DATETIME_UTC, "Current UTC datetime"),
            gauge(OS_CPU_LOAD_1, "CPU load1", ""),
            gauge(OS_CPU_LOAD_5, "CPU load5", ""),
            gauge(OS_CPU_LOAD_15, "CPU load15", ""),
            gauge(OS_CPU_UTILIZATION, "CPU utilization", ""),
            gauge(OS_CPU_USER, "CPU user time", ""),
            gauge(OS_CPU_SYSTEM, "CPU system time", ""),
            gauge(OS_CPU_TOTAL, "Number of CPUs", "cpu"),
        ];
        let set_info = |name, help, value: Option<String>| {
            if let Some(value) = value {
                define(r, Info, name, help, "", &[], false).set_info(&[], value);
            }
        };
        let args = define(
            r,
            Info,
            PROCESS_ARGUMENTS,
            "Process arguments",
            "",
            &["index"],
            false,
        );
        for (i, arg) in std::env::args().enumerate() {
            args.set_info(&[("index", &i.to_string())], arg);
        }
        set_info(
            PROCESS_PID,
            "Process PID",
            Some(std::process::id().to_string()),
        );
        let status = proc("/proc/self/status").unwrap_or_default();
        let field = |key: &str, n: usize| {
            let line = status
                .lines()
                .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))?;
            line.split_whitespace().nth(n).map(str::to_owned)
        };
        let stat = proc("/proc/self/stat").unwrap_or_default();
        let ppid = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(1));
        set_info(PROCESS_PPID, "Process parent PID", ppid.map(str::to_owned));
        set_info(OS_USER_UID, "UID", field("Uid", 0));
        set_info(OS_USER_GID, "GID", field("Gid", 0));
        let var = |k| std::env::var(k).ok();
        set_info(OS_USER_USERNAME, "Username", var("USER"));
        set_info(OS_USER_HOMEDIR, "User's home directory", var("HOME"));
        let ostype = proc("/proc/sys/kernel/ostype").map(|s| s.trim().to_owned());
        set_info(
            OS_TYPE,
            "OS type",
            ostype.or_else(|| Some(std::env::consts::OS.into())),
        );
        set_info(
            OS_RELEASE,
            "OS release",
            proc("/proc/sys/kernel/osrelease").map(|s| s.trim().to_owned()),
        );
        let host = gethostname::gethostname().to_string_lossy().into_owned();
        set_info(OS_HOSTNAME, "Hostname", Some(host));
        set_info(OS_ARCH, "OS architecture", Some(arch().into()));
        set_info(OS_PLATFORM, "OS platform", Some(platform().into()));
        Self {
            start: Instant::now(),
            last_cpu: Mutex::default(),
            last_collect: Mutex::default(),
            m,
        }
    }

    /// Refreshes the values, unless that happened less than `interval` ago; called before every
    /// snapshot.
    pub fn collect(&self, interval: Duration) {
        {
            let mut last = self.last_collect.lock().unwrap_or_else(|e| e.into_inner());
            if last.is_some_and(|at| at.elapsed() < interval) {
                return;
            }
            *last = Some(Instant::now());
        }
        let [
            rss,
            uptime,
            free,
            used,
            total,
            os_up,
            unix,
            iso,
            utc,
            l1,
            l5,
            l15,
            util,
            user,
            sys,
            cpus,
        ] = &self.m[..]
        else {
            return;
        };
        let at = |m: &Metric, v: f64| m.set(&[], v);
        at(uptime, self.start.elapsed().as_secs_f64());
        if let Some(v) = proc("/proc/self/status").and_then(|s| kb(&s, "VmRSS")) {
            at(rss, v);
        }
        let mem = proc("/proc/meminfo").unwrap_or_default();
        if let (Some(t), Some(f)) = (kb(&mem, "MemTotal"), kb(&mem, "MemAvailable")) {
            at(free, f);
            at(used, t - f);
            at(total, t);
        }
        let first = |path: &str| proc(path)?.split_whitespace().next()?.parse::<f64>().ok();
        if let Some(v) = first("/proc/uptime") {
            at(os_up, v);
        }
        if let Some(load) = proc("/proc/loadavg") {
            let v: Vec<f64> = load
                .split_whitespace()
                .take(3)
                .filter_map(|v| v.parse().ok())
                .collect();
            if let [a, b, c] = v[..] {
                at(l1, a);
                at(l5, b);
                at(l15, c);
            }
        }
        if let Ok(n) = std::thread::available_parallelism() {
            at(cpus, n.get() as f64);
        }
        self.cpu(util, user, sys);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        at(unix, now.as_millis() as f64);
        let (date, utc_text) = format_time(now.as_secs(), now.subsec_millis());
        iso.set_info(&[], date);
        utc.set_info(&[], utc_text);
    }

    /// CPU utilization in percent since the previous read, and total user and system ms.
    fn cpu(&self, util: &Metric, user: &Metric, sys: &Metric) {
        let Some(stat) = proc("/proc/stat") else {
            return;
        };
        let Some(line) = stat.lines().find(|l| l.starts_with("cpu ")) else {
            return;
        };
        let v: Vec<f64> = line
            .split_whitespace()
            .skip(1)
            .filter_map(|v| v.parse().ok())
            .collect();
        if v.len() < 8 {
            return;
        }
        const MS_PER_TICK: f64 = 10.0;
        user.set(&[], (v[0] + v[1]) * MS_PER_TICK);
        sys.set(&[], v[2] * MS_PER_TICK);
        let (idle, total) = (v[3] + v[4], v[..8].iter().sum::<f64>());
        let mut last = self.last_cpu.lock().unwrap_or_else(|e| e.into_inner());
        let (prev_idle, prev_total) = last.unwrap_or_default();
        if total > prev_total {
            let busy = 1.0 - (idle - prev_idle) / (total - prev_total);
            util.set(&[], busy * 100.0);
        }
        *last = Some((idle, total));
    }
}

fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        "x86" => "ia32",
        other => other,
    }
}

fn platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// ISO 8601 and RFC 7231 (`toUTCString`) renderings of a Unix time.
fn format_time(secs: u64, millis: u32) -> (String, String) {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (days, rest) = ((secs / 86400) as i64, secs % 86400);
    let (h, mi, s) = (rest / 3600, rest % 3600 / 60, rest % 60);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let iso = format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{millis:03}Z");
    let weekday = DAYS[((days + 4).rem_euclid(7)) as usize];
    let utc = format!(
        "{weekday}, {d:02} {} {y} {h:02}:{mi:02}:{s:02} GMT",
        MONTHS[m as usize - 1]
    );
    (iso, utc)
}
