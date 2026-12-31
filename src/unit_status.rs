//! `borg status --units`: what is queued and running, how long it has
//! waited, and why a unit is not admitted.
//!
//! Three sources, each shown when it answers and named when it does not:
//!
//! * the queen's `/status` (`units`): counts, joins and receipt reuse since
//!   it started, the newest units, and the build-environment verdicts that
//!   keep a queued unit off a matching drone;
//! * `borg explain` for each of this client's queued units: the allocator's
//!   own record of the hosts it considered and why none was chosen;
//! * the local drone's admission ledger (see [`crate::drone::admission`]):
//!   what holds memory on this host, and each waiting local build with its
//!   reason.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::classes::{Class, Scope, Trust};
use crate::drone::admission::{self, LedgerStatus};
use crate::explain::{Explanation, placement_summary};
use crate::secret::Secret;
use crate::unit_peaks::UnitClassPeaks;

/// Queued units explained per invocation; each is one request to the queen.
const MAX_EXPLAINED: usize = 8;

/// One source's answer, or why it gave none.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source<T> {
    Answered(T),
    Unavailable(String),
    /// Not asked: nothing is configured for it.
    NotConfigured,
}

/// Everything `borg status --units` shows.
#[derive(Debug, Clone, Serialize)]
pub struct UnitsReport {
    /// Unix time the report was made.
    pub now: i64,
    /// The `units` object of the queen's `/status`.
    pub queen: Source<Value>,
    /// Queued unit id to the allocator's newest decision about it.
    pub explained: Vec<(String, String)>,
    pub local: Source<LedgerStatus>,
}

/// The newest decision in `explanation`, in one line: where the unit went,
/// or what each considered host said.
pub fn why_not_placed(explanation: &Explanation) -> Option<String> {
    let newest = explanation
        .history
        .iter()
        .max_by_key(|entry| (entry.at, entry.id))?;
    Some(placement_summary(newest))
}

/// `text` safe to print: every control character (escape sequences, line
/// breaks, carriage returns) becomes `?`. Unit arguments, labels and
/// reasons come from other clients and other local users, and a report
/// must not let them move the cursor, recolor or forge a line.
fn printable(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { '?' } else { c })
        .collect()
}

fn text(unit: &Value, key: &str) -> String {
    printable(unit.get(key).and_then(Value::as_str).unwrap_or("?"))
}

fn span(secs: i64) -> String {
    let secs = secs.max(0);
    if secs >= 3600 {
        format!("{}h{:02}m", secs / 3600, secs % 3600 / 60)
    } else if secs >= 60 {
        format!("{}m{:02}s", secs / 60, secs % 60)
    } else {
        format!("{secs}s")
    }
}

fn age(now: i64, since: Option<i64>) -> String {
    since.map_or_else(|| "?".to_owned(), |since| span(now.saturating_sub(since)))
}

/// The command a unit runs, short enough for one line. Units submitted by
/// `borg cargo` wrap cargo in `env` and `sh`; only the cargo words are shown.
fn command(unit: &Value) -> String {
    let argv: Vec<&str> = unit
        .get("argv")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let shown = match argv.iter().position(|w| *w == "borg-cargo") {
        // `borg-cargo <dir> <cargo> <args...>`
        Some(i) if argv.len() > i + 2 => {
            let mut words = vec!["cargo"];
            words.extend(&argv[i + 3..]);
            words
        }
        _ => argv,
    };
    let line = printable(&shown.join(" "));
    if line.chars().count() > 96 {
        let clipped: String = line.chars().take(93).collect();
        format!("{clipped}...")
    } else {
        line
    }
}

fn render_queen(out: &mut String, units: &Value, explained: &[(String, String)], now: i64) {
    if units.get("enabled").and_then(Value::as_bool) != Some(true) {
        out.push_str("fleet: work units are off on this queen\n");
        return;
    }
    let count = |state: &str| {
        units
            .pointer(&format!("/counts/{state}"))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let number = |key: &str| units.get(key).and_then(Value::as_u64).unwrap_or(0);
    let _ = writeln!(
        out,
        "fleet: {} queued, {} placed, {} running; oldest queued {}; since the queen started {} joined a running unit and {} reused a receipt",
        count("queued"),
        count("leased"),
        count("running"),
        span(i64::try_from(number("oldest_queued_age_secs")).unwrap_or(i64::MAX)),
        number("joins"),
        number("receipt_hits"),
    );
    let recent: &[Value] = units
        .get("recent")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice);
    let blocks: &[Value] = units
        .get("not_admitted")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice);
    let mut listed = 0u64;
    for unit in recent {
        let state = text(unit, "state");
        let state = state.as_str();
        if !matches!(state, "queued" | "leased" | "running") {
            continue;
        }
        listed += 1;
        let id = text(unit, "id");
        let at = |key: &str| unit.get(key).and_then(Value::as_i64);
        let timing = match state {
            "running" => format!(
                "running {} on {} (waited {})",
                age(now, at("started_at")),
                text(unit, "drone"),
                age(at("started_at").unwrap_or(now), at("created_at")),
            ),
            "leased" => format!(
                "placed on {}, not started (waited {})",
                text(unit, "drone"),
                age(now, at("created_at"))
            ),
            _ => format!("queued {}", age(now, at("created_at"))),
        };
        let _ = writeln!(
            out,
            "  {id}  {} {}  {timing}  {}",
            text(unit, "class"),
            text(unit, "scope"),
            command(unit)
        );
        if state != "queued" {
            continue;
        }
        if unit.get("awaiting_bundle").and_then(Value::as_bool) == Some(true) {
            out.push_str("      not admitted: waiting for the client to upload the tree\n");
        }
        for block in blocks.iter().filter(|b| text(b, "unit_id") == id) {
            let _ = writeln!(
                out,
                "      not admitted on {}: {}",
                text(block, "drone"),
                text(block, "why")
            );
        }
        if let Some((_, why)) = explained.iter().find(|(unit, _)| *unit == id) {
            let _ = writeln!(out, "      last placement pass: {}", printable(why));
        }
    }
    // The queen lists only its newest units, finished ones included, so an
    // older unit that is still queued or running can be counted above and
    // missing here. Say so: an absent line is not an absent build.
    let active = count("queued") + count("leased") + count("running");
    if active > listed {
        let _ = writeln!(
            out,
            "  {} more queued or running unit(s) are older than the {} newest the queen lists and are not shown",
            active - listed,
            recent.len()
        );
    }
    render_memory(out, units);
}

/// One line per class: what finished units used against what each reserves.
fn render_memory(out: &mut String, units: &Value) {
    // An older queen sends none.
    let peaks: Vec<UnitClassPeaks> = units
        .get("memory")
        .and_then(|m| Vec::deserialize(m).ok())
        .unwrap_or_default();
    for p in peaks {
        let _ = writeln!(
            out,
            "  memory, {}: {} MiB reserved each; {} measured, median peak {} MiB, p95 {} MiB, highest {} MiB, {} over the reservation",
            p.class.as_str(),
            p.reserved_mib,
            p.measured,
            p.p50_mib,
            p.p95_mib,
            p.max_mib,
            p.over_reserved,
        );
    }
}

fn render_local(out: &mut String, ledger: &LedgerStatus, now: i64) {
    let _ = writeln!(
        out,
        "this host: {} of {} MiB reserved, {} of {} compiler jobs; {} running, {} waiting",
        ledger.reserved_mem_mib,
        ledger.budget.mem_budget_mib,
        ledger.jobs_in_use,
        ledger.budget.jobs_budget,
        ledger.running.len(),
        ledger.waiting.len(),
    );
    match ledger.fleet_ready_age_secs {
        Some(age) if ledger.fleet_ready() => {
            let _ = writeln!(out, "  the queen can place units here (last answer {} ago)", span(i64::try_from(age).unwrap_or(i64::MAX)));
        }
        Some(age) => {
            let _ = writeln!(
                out,
                "  the queen has not answered this drone for {}: checks build here under a local token",
                span(i64::try_from(age).unwrap_or(i64::MAX))
            );
        }
        None => out.push_str(
            "  this drone takes no fleet work now (no queen answer, or it is not accepting): checks build here under a local token\n",
        ),
    }
    let measured = |v: Option<u64>| v.map_or_else(|| "not measured".to_owned(), |v| v.to_string());
    let _ = writeln!(
        out,
        "  available memory {} MiB, load per CPU {} permille, memory pressure {} permille",
        measured(ledger.live.mem_available_mib),
        measured(ledger.live.load_per_cpu_pm.map(u64::from)),
        measured(ledger.live.mem_pressure_pm.map(u64::from)),
    );
    for holder in &ledger.running {
        let _ = writeln!(
            out,
            "  {}  {}  running {}  {} MiB, {} jobs  {}",
            printable(&holder.id),
            holder.class,
            age(now, Some(holder.since)),
            holder.mem_mib,
            holder.jobs,
            printable(&holder.label)
        );
    }
    for id in &ledger.placed_waiting {
        let _ = writeln!(
            out,
            "  {}  placed here by the queen, waiting for memory; local builds wait behind it",
            printable(id)
        );
    }
    for waiter in &ledger.waiting {
        let _ = writeln!(
            out,
            "  {}  {} {}  waiting {}  {}",
            printable(&waiter.id),
            waiter.class,
            waiter.scope.as_str(),
            age(now, Some(waiter.since)),
            printable(&waiter.label)
        );
        let why = waiter
            .reason
            .as_ref()
            .map_or_else(|| "not looked at yet".to_owned(), ToString::to_string);
        let _ = writeln!(out, "      not admitted: {why}");
    }
    for released in &ledger.released {
        let _ = writeln!(
            out,
            "  {}  taken back {} ago: {}  {}",
            printable(&released.id),
            span(now.saturating_sub(released.at)),
            printable(&released.reason),
            printable(&released.label)
        );
    }
}

pub fn render_text(report: &UnitsReport) -> String {
    let mut out = String::new();
    match &report.queen {
        Source::Answered(units) => render_queen(&mut out, units, &report.explained, report.now),
        Source::Unavailable(why) => {
            let _ = writeln!(out, "fleet: the queen did not answer ({})", printable(why));
        }
        Source::NotConfigured => {
            out.push_str("fleet: no queen configured (--queen or BORG_QUEEN)\n");
        }
    }
    match &report.local {
        Source::Answered(ledger) => render_local(&mut out, ledger, report.now),
        Source::Unavailable(why) => {
            let _ = writeln!(out, "this host: no local admission ({})", printable(why));
        }
        Source::NotConfigured => {}
    }
    out
}

async fn queen_status(queen: &str) -> Result<Value, String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| e.to_string())?;
    let mut current = queen.trim_end_matches('/').to_owned();
    let mut visited = HashSet::new();
    for _ in 0..3 {
        if !visited.insert(current.clone()) {
            return Err("queen leadership status contains a cycle".into());
        }
        let url = format!("{current}/status");
        let status = client
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("GET {url}: {e}"))?
            .json::<Value>()
            .await
            .map_err(|e| format!("unreadable status: {e}"))?;
        let leadership = status.get("leadership");
        if leadership
            .and_then(|v| v.get("role"))
            .and_then(Value::as_str)
            != Some("follower")
        {
            return Ok(status);
        }
        let Some(next) = leadership
            .and_then(|v| v.get("leader"))
            .and_then(Value::as_str)
            .and_then(|value| reqwest::Url::parse(value).ok())
            .filter(|url| matches!(url.scheme(), "http" | "https"))
            .map(|url| url.to_string())
        else {
            return Ok(status);
        };
        current = next.trim_end_matches('/').to_owned();
    }
    Err("queen leadership changed too often to establish current capacity".into())
}

async fn queen_units(queen: &str) -> Result<Value, String> {
    queen_status(queen)
        .await?
        .get("units")
        .cloned()
        .ok_or_else(|| "the status has no units section".to_owned())
}

// Only count capacity the allocator can offer this work unit. Older
// status responses omitted trust and reported shared hosts.
fn admits_unit(drone: &Value, scope: Scope) -> bool {
    let trust = match drone.get("trust") {
        None => Trust::default(),
        Some(value) => match Trust::deserialize(value) {
            Ok(trust) => trust,
            Err(_) => return false,
        },
    };
    trust.runs_units() && trust.admits(scope)
}

/// Whether the queen's own status says it could ever place `class` work on
/// the drone that reports `hostname`: its `theoretical_slots` for the class,
/// which are 0 when the drone is not accepting, the class needs Docker the
/// host lacks, the build environment contract blocks the class, or the caps
/// leave no room for one. The queen's work-unit restrictions apply as well.
pub fn placeable_in(
    status: &Value,
    hostname: &str,
    class: Class,
    scope: Scope,
) -> Result<(), String> {
    let drones = status
        .get("drones")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let mut here = drones
        .iter()
        .filter(|d| d.get("hostname").and_then(Value::as_str) == Some(hostname))
        .peekable();
    if here.peek().is_none() {
        return Err(format!("the queen lists no drone on {hostname}"));
    }
    let class = class.as_str();
    let pointer = format!("/theoretical_slots/{class}");
    let placeable = here.any(|d| {
        admits_unit(d, scope)
            && d.get("runs_units").and_then(Value::as_bool) != Some(false)
            && !d
                .get("disallowed_unit_classes")
                .and_then(Value::as_array)
                .is_some_and(|blocked| blocked.iter().any(|value| value.as_str() == Some(class)))
            && d.pointer(&pointer)
                .and_then(Value::as_u64)
                .is_some_and(|slots| slots > 0)
    });
    if placeable {
        Ok(())
    } else {
        Err(format!(
            "the queen cannot place {class} work on this host (work-unit restrictions, not accepting, Docker the class requires, the build environment, or caps)"
        ))
    }
}

/// Host kinds that only run Linux. A Mac drone reports `bare`, as a Linux
/// host on bare metal does, so `bare` never proves the platform.
const LINUX_KINDS: [&str; 3] = ["wsl", "lxc", "vm"];

/// Whether the queen's status lists a drone other than `hostname` that runs
/// `platform` work and has a slot for `class` (the [`placeable_in`] rules).
/// For a host whose own drone takes no fleet work, such as a shared Linux
/// workstation whose drone only admits local builds: a check from there can
/// still run on another Linux drone. The status does not name a drone's
/// platform, so only Linux is matched, by host kind; elsewhere this is
/// always a refusal and the build stays on this host.
pub fn placeable_elsewhere_in(
    status: &Value,
    hostname: Option<&str>,
    platform: &str,
    class: Class,
    scope: Scope,
) -> Result<(), String> {
    let class = class.as_str();
    if !platform.starts_with("linux-") {
        return Err(format!("no other {platform} drone is known to the queen"));
    }
    let pointer = format!("/theoretical_slots/{class}");
    let placeable = status
        .get("drones")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|d| hostname.is_none_or(|h| d.get("hostname").and_then(Value::as_str) != Some(h)))
        .any(|d| {
            admits_unit(d, scope)
                && d.get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| LINUX_KINDS.contains(&kind))
                && d.get("runs_units").and_then(Value::as_bool) == Some(true)
                && d.get("accepting").and_then(Value::as_bool) != Some(false)
                && d.get("fresh").and_then(Value::as_bool) != Some(false)
                && !d
                    .get("disallowed_unit_classes")
                    .and_then(Value::as_array)
                    .is_some_and(|blocked| blocked.iter().any(|v| v.as_str() == Some(class)))
                && d.pointer(&pointer)
                    .and_then(Value::as_u64)
                    .is_some_and(|slots| slots > 0)
        });
    if placeable {
        Ok(())
    } else {
        Err(format!(
            "no other {platform} drone can take {class} work (work-unit restrictions, not accepting, Docker the class requires, the build environment, or caps)"
        ))
    }
}

/// [`placeable_elsewhere_in`] against the live queen.
pub async fn placeable_elsewhere(
    queen: &str,
    hostname: Option<&str>,
    platform: &str,
    class: Class,
    scope: Scope,
) -> Result<(), String> {
    placeable_elsewhere_in(
        &queen_status(queen).await?,
        hostname,
        platform,
        class,
        scope,
    )
}

/// Whether a unit from the host whose drone reports `hostname`, and takes
/// fleet work, can be placed: on that drone ([`placeable_in`]) or, when the
/// queen gives it no slot for `class`, on another drone of `platform`
/// ([`placeable_elsewhere_in`]). A shared workstation that lends the fleet a
/// few light slots runs light units only (`units.drone_classes`) and
/// advertises no room while its own people build, so its heavy checks still
/// go to the drones that take them instead of building on the workstation.
pub fn placeable_here_or_elsewhere_in(
    status: &Value,
    hostname: &str,
    platform: &str,
    class: Class,
    scope: Scope,
) -> Result<(), String> {
    let Err(here) = placeable_in(status, hostname, class, scope) else {
        return Ok(());
    };
    placeable_elsewhere_in(status, Some(hostname), platform, class, scope)
        .map_err(|elsewhere| format!("{here}, and {elsewhere}"))
}

/// [`placeable_here_or_elsewhere_in`] against the live queen. Without a
/// hostname from the drone (an older drone) nothing is known, which is not a
/// refusal.
pub async fn placeable_here_or_elsewhere(
    queen: &str,
    hostname: Option<&str>,
    platform: &str,
    class: Class,
    scope: Scope,
) -> Result<(), String> {
    let Some(hostname) = hostname else {
        return Ok(());
    };
    placeable_here_or_elsewhere_in(
        &queen_status(queen).await?,
        hostname,
        platform,
        class,
        scope,
    )
}

/// Ask the queen (when given), explain this client's queued units, and ask
/// the drone on `socket`.
pub async fn collect(queen: Option<&str>, token: Option<&Secret>, socket: &Path) -> UnitsReport {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let (queen_answer, explained) = match queen {
        None => (Source::NotConfigured, Vec::new()),
        Some(url) => match queen_units(url).await {
            Err(why) => (Source::Unavailable(why), Vec::new()),
            Ok(units) => {
                let queued: Vec<String> = units
                    .get("recent")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter(|u| text(u, "state") == "queued")
                    .map(|u| text(u, "id").to_owned())
                    .take(MAX_EXPLAINED)
                    .collect();
                let mut explained = Vec::new();
                for id in queued {
                    // Another client's unit is not ours to read; it simply
                    // has no explanation line.
                    if let Ok(explanation) = crate::explain::fetch(url, &id, token).await
                        && let Some(why) = why_not_placed(&explanation)
                    {
                        explained.push((id, why));
                    }
                }
                (Source::Answered(units), explained)
            }
        },
    };
    let local = match admission::status(socket).await {
        Ok(ledger) => Source::Answered(ledger),
        Err(why) => Source::Unavailable(why.to_string()),
    };
    UnitsReport {
        now,
        queen: queen_answer,
        explained,
        local,
    }
}

#[cfg(test)]
mod tests;
