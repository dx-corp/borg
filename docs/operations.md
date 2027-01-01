# Operations guide

Configuration, scheduling, drone administration, and protocol details for
[Borg](../README.md). Start with the README for installation and fleet setup.

## Contents

- [Labels](#labels)
- [Classes config](#classes-config)
- [Config files](#config-files)
- [Queen](#queen)
  - [Job telemetry](#job-telemetry)
  - [Per-job host diagnostics](#per-job-host-diagnostics)
  - [Demand pressure and placement scores](#demand-pressure-and-placement-scores)
  - [Build environment contract](#build-environment-contract)
  - [borg run](#borg-run)
  - [Work units (gate and hook runs)](#work-units-gate-and-hook-runs)
  - [Builds on a shared workstation](#builds-on-a-shared-workstation)
  - [Build-box reclaim](#build-box-reclaim)
  - [Quorum rollout](#quorum-rollout)
  - [Learned profiles](#learned-profiles)
  - [Learned job memory](#learned-job-memory)
  - [Owned hosts before burst](#owned-hosts-before-burst)
  - [Host health](#host-health)
  - [Cloud burst drones](#cloud-burst-drones)
  - [Deploy-trust drone](#deploy-trust-drone)
  - [Starvation guard](#starvation-guard)
  - [Pull-request turns](#pull-request-turns)
  - [Preemption](#preemption)
  - [Host-lost jobs](#host-lost-jobs)
  - [Admission by CPU pressure](#admission-by-cpu-pressure)
  - [Standby runners and deploy fail-open](#standby-runners-and-deploy-fail-open)
- [Drone](#drone)
  - [Separate job user (Linux)](#separate-job-user-linux)
  - [Labels, environment, hooks](#labels-environment-hooks)
  - [Drone trust](#drone-trust)
  - [Owner caps](#owner-caps)
  - [What a lease does](#what-a-lease-does)
  - [Host caches](#host-caches)
- [Updating a drone](#updating-a-drone)

## Labels

A job asks for a class with a runner label: `<prefix><class>` for jobs from
the default branch or a merge queue, and `<prefix><class>-pr` for pull
requests. The default prefix is `borg-ci-`; set `label_prefix` in the classes
config to change it (for example `example-ci-`). A runner minted for main
demand carries only the bare label. A runner minted for pull-request demand
carries both labels. With this workflow labeling convention, default-branch
and merge-queue jobs request the bare label; pull-request jobs request the
`-pr` label. Labels route jobs; they do not enforce an event restriction.

Deploy-path jobs (prod OIDC, signing, registry push) ask for
`<prefix><class>-deploy`. A runner minted for deploy demand carries only that
label, so GitHub can hand it nothing but deploy jobs. Deploy demand is
scheduled before main demand, and main before pull-request demand.

A deploy drone never runs a pull-request job or a work unit; a shared drone
never runs a deploy job; a pr-only drone runs nothing but pull-request jobs.
Which drones are deploy or pr-only drones is set per drone with `trust` (see
[Drone trust](#drone-trust)).

## Classes config

The `classes` table is partial; omitted fields keep their defaults:

```toml
[classes]
label_prefix = "example-ci-"
heavy = { mem_mib = 20480, vcpu = 6, docker = true }
```

Existing `runs-on` labels outside the prefix can be answered too with
`aliases`, a map from label to a class name (main scope) or to an object
naming the class and scope:

```toml
[classes.aliases]
"example-legacy-lane" = "medium"
"example-promote-lane" = { class = "medium", scope = "deploy" }
```

Queued jobs with an alias label count as demand of the alias's scope, so a
`deploy` alias is deploy demand. A runner carries an alias label only when its
grant scope equals the alias's scope: a deploy alias rides on deploy runners
only, and a main alias rides on main and pull-request runners (both carry the
bare label). Alias labels must not start with the prefix and the scope must be
`main` or `deploy`.

## Config files

Queen and drone configs are TOML or JSON with the same keys, defaults and
validation. A `.toml` or `.json` extension picks the format; any other name is
read as JSON when it starts with `{` and as TOML otherwise. Unknown keys are
errors, reported with the file, line and key. TOML has no null, so settings
that JSON turns off with `null` take `false` in either format
(`starvation_after_secs = false`).

```sh
borg config check queen.toml            # validate and print the effective config
borg config check --drone drone.toml
```

`check` prints every setting with its defaults filled in; secrets print as
`[redacted]`.

## Queen

```sh
borg queen enroll --config queen.toml host-a   # prints a one-time token
borg queen run --config queen.toml
```

Example `queen.toml` (every key except `github`, `repos` and `db_path` is
optional):

```toml
repos = ["example-org/app"]
db_path = "/var/lib/borg/queen.db"
listen = "127.0.0.1:8080"
starvation_after_secs = 120

[github]
org = "example-org"
app_id = "12345"
private_key_path = "/etc/borg/app.pem"

[classes]
label_prefix = "example-ci-"
```

Operators can stop new leases to one drone with `borg queen quarantine
--config queen.toml --reason "<why>" <drone>` and lift it with `borg queen
release --config queen.toml <drone>`. Set `rollout_target_version` in the queen
config to have `/metrics` and `/status` report how many drones run that borg
version. The queen sends that target as `desired_version`; drones update
between jobs. Configure `rollout.previous_version` to gate the rollout
through canaries and waves (see [Quorum rollout](#quorum-rollout)).

`warm_floors` keep idle runners alive per class and scope. A floor may name
`"scope": "deploy"`; the allocator keeps those runners on deploy drones.

Pending runners absorb queued demand of the same label: a pending
pull-request runner (it carries the bare label) may absorb main demand, but
deploy demand is absorbed only by pending deploy runners, and a pending deploy
runner absorbs nothing else.

### Running build and health file

`/status` `queen` names what the queen runs: `version` (`0.1.0+` and the first
12 hex digits of the binary's SHA-256, the scheme drones report and release
manifests pin), `build_sha` (the git commit, when the build set
`BORG_BUILD_SHA`) and `started_at`. Build releases with
`BORG_BUILD_SHA=$(git rev-parse HEAD) CC_x86_64_unknown_linux_musl=musl-gcc cargo build --release -p borg --target x86_64-unknown-linux-musl`.

With `health_file` set, the queen writes the updater's health record (see
[Updating a drone](#updating-a-drone)) after each successful pass, but only
once a drone has heartbeated to this process, so a queen that ticks while no
drone reaches it does not count as healthy.

### Private config delivery

`borg config fetch --out <file>` writes `config/borg/queen.json` (only when
this binary parses and validates it as a queen config; a rejected fetch
leaves `<file>` untouched and exits non-zero) from
`dx-corp/mono` at `--git-ref` (default `main`) using the queen config's
existing contents-read App (`mirror_auth`, else
`supersede_janitor.compare_auth`). The token is minted per call with
`contents: read` on that one repository. The queen config is never published
with a release; the queen host's self-update unit fetches it, runs
`config check`, swaps it and rolls back without health.

### Leader lease

For same-host process failover, set `"local_leader": {"ttl_secs": 15, "renew_secs": 5}`
and supervise two `borg queen run` processes with the same config, local SQLite
file and listen address. Only the lease holder binds the socket and starts the
reconcile, janitor and rerun loops. The successor waits for the old process's
lock and lease to clear, then uses the existing SQLite records to reconcile
both running and pending leases. New runners carry the new epoch in their names.

Enable the setting on both processes before starting the standby. Keep the
SQLite file and its sibling `.leader-lock` file on a local filesystem and
leave the lock file in place while either process runs. The supervisor must
terminate a wedged process to release its kernel lock. This setup covers
process failure on a single host. Host failover needs shared authoritative
lease and enrollment state.

### Job telemetry

A drone may add a `telemetry` object to `POST /v1/leases/{id}/result`:

```json
{
  "exit_code": 1, "duration_secs": 412,
  "telemetry": {
    "job_name": "rust-test (shard 2)", "repo": "example-org/app", "run_id": 123456789,
    "conclusion": "failure", "failure_class": "host", "queue_wait_secs": 18,
    "steps": [{ "name": "cargo test", "duration_secs": 401, "conclusion": "failure" }]
  }
}
```

`conclusion` is `success`, `failure`, `cancelled`, `skipped`, `timed_out` or
`unknown`; `failure_class` is `host` (machine or runner failure), `code` (the
job's own failure) or `unknown`. Unrecognized values read as `unknown`; at most
64 steps and 120 characters per name are kept; `job_name` and a `owner/name`
`repo` are required, otherwise the telemetry is dropped and the result still
recorded. The queen keeps it for `telemetry_retention_days` (default 30).
`borg report --queen <url>` (or `--config queen.json` on the queen host) and
`GET /report` summarize time by job and step, queue wait per class, the
cancellation share and host-caused failures per drone. The drone table also
counts leases that ended because the host was lost (`host-lost`) and the jobs
re-run for it (`rerun`), and a `Host-lost jobs` section lists the newest ones
with what the queen did; see [host-lost jobs](#host-lost-jobs).

#### GitHub job feedback

The queen also collects outcomes directly from the GitHub job records it reads
while polling queued and in-progress workflows. It accepts a job only when both
its runner ID and runner name match a lease the queen minted. Completed jobs
supply their actual execution duration, conclusion, step timings and queue wait
to the existing telemetry store, reports and learned placement profiles.
Missing or reversed timestamps remain unavailable; they never become placeholder
zeroes. GitHub failures retain `failure_class: unknown`, because an API result
does not establish whether the host caused the failure. Drone reports can add
that evidence and take precedence over this fallback.

Once a running job is observed, its repository and job ID are retained in the
queen's existing SQLite store until completion. This lets the next poll query
the job directly after its workflow leaves the active list, including after a
queen restart. These bindings expire with `telemetry_retention_days`; a deleted
job (HTTP 404) or a completed job without usable timing drops its binding.
Collection runs after grants and the status snapshot are published. A pass has
five seconds, with at most sixteen direct lookups and one second per lookup;
the starting job rotates each tick so a slow job cannot starve other bindings.
Collection errors are logged and do not fail queue admission. No additional credentials or permissions are required beyond
the existing Actions read access.

This is polling coverage: a job whose entire workflow starts and finishes
between polls can be missed. Reports count only collected outcomes. The existing
profile minimum sample and confidence rules still apply, and profiles refresh
on `profiles.refresh_secs`. This change does not alter owner resource caps,
class sizes or warm-floor settings.

#### What a drone-side parser should produce

The queen validates but does not interpret these fields, so the drone owns
their meaning. Keep it consistent across drones:

- **Identity.** `repo`, `run_id` and `job_name` come from the job the runner
  executed (its job context: repository, run id, job display name), not from
  log text a workflow can print. `job_name` is the name as GitHub shows it,
  including matrix suffixes.
- **Steps.** One entry per step in execution order, `duration_secs` rounded
  down to whole seconds, `conclusion` mapped from the step result (succeeded to
  `success`, failed to `failure`, canceled to `cancelled`, skipped to
  `skipped`, anything else to `unknown`). Report names only; never log lines,
  environment values or step output.
- **Conclusion.** The job's result, mapped the same way; a job the drone killed
  at `max_job_secs` is `timed_out`.
- **`queue_wait_secs`.** Seconds from the job being queued on GitHub to the
  runner starting it. Omit it when it cannot be determined; do not send 0 as a
  placeholder, because the report averages the values it receives.
- **`failure_class`.** `host` when the machine or the runner failed rather than
  the job: the runner process was killed by a signal or the kernel (OOM), the
  disk filled, Docker was unreachable, the runner lost its connection, or the
  lease was torn down by the drone. `code` when the job's own step exited
  non-zero on a healthy host. `unknown` when the drone cannot tell. Leave it
  `unknown` for jobs that did not fail.
- **Failure behaviour.** Parsing is best effort and must never delay or fail
  the result: if anything cannot be read, send the result without `telemetry`
  (or with fewer fields), and send it in the same request as `exit_code` and
  `duration_secs`. A retried result may be sent again; the queen keeps the
  latest.

### Per-job host diagnostics

A job that fails on an overloaded drone looks like a code failure unless
someone compares runners by hand. The drone samples its host just before the
runner starts and again when it exits, and sends both samples with the lease
result (`host: {start, end}` next to `exit_code`). Each sample has:

| Field | Source |
| --- | --- |
| `at`, `cpus` | Unix seconds; CPUs the drone may use. |
| `load` | `/proc/loadavg` 1, 5 and 15 minute averages. Inside an LXC, lxcfs computes this and it over-reports, so use the pressure and busy fields instead. |
| `cpu_psi`, `memory_psi`, `io_psi` | `/proc/pressure/*`, `some`/`full` `avg10`/`avg60` in percent. |
| `cgroup_cpu_psi`, `cgroup_memory_psi` | `/sys/fs/cgroup/*.pressure`: the cgroup-namespace root, which is the whole container in an LXC. |
| `host_cpu_usage_usec`, `host_cpu_busy_cores` | `usage_usec` of `/sys/fs/cgroup/cpu.stat`, and the cores busy since the drone's previous reading (heartbeats feed it, so at most one heartbeat old). |
| `drone_cpu_usage_usec`, `drone_cpu_throttled_usec` | `cpu.stat` of the drone's own cgroup (`/proc/self/cgroup`). Jobs run inside it. |
| `mem_available_mib`, `work_free_mib`, `cache_free_mib` | `MemAvailable`; `df` of `work_root` and `cache_root`. |
| `active_leases` | Leases the drone held at that moment, this one included. |

Every field is optional, and a field the drone cannot read is left out. A drone
that predates this sends no `host`, and the row still records which drone ran
the job.

The queen stores one row per lease in `lease_hosts`. It adds the GitHub run id,
job id and job name when its queue poll sees the job on a runner it minted
(the same match as [GitHub job feedback](#github-job-feedback)). Rows are kept
for 7 days and at most 50,000 rows, oldest first. Two read endpoints are
unauthenticated like `/status`:

- `GET /jobs/{job_id}` returns the lease that ran the job, or 404.
- `GET /runs/{run_id}` returns per-lease `jobs`, queue phases, bounded
  `placement_evidence`, and direct `job_fit_evidence`. Placement evidence is
  class/scope window history only; job-fit rows are keyed by repository, run
  ID and job ID, including waiting jobs that did not receive a runner. Their
  bounds and unknown cases are in
  [placement diagnostics](placement-diagnostics.md#run-history-placement-evidence).

```json
{
  "lease_id": "a1b2c3", "drone": "shared-box", "class": "heavy", "scope": "main",
  "repo": "example-org/app", "run_id": 123456789, "job_id": 987654321, "job_name": "ui-e2e (shard 3)",
  "leased_at": 1760650000, "finished_at": 1760651800, "duration_secs": 1790, "exit_code": 1,
  "start": { "at": 1760650010, "cpus": 16, "load": [77.1, 60.2, 50.3],
             "cgroup_cpu_psi": { "some_avg10": 54.9, "some_avg60": 52.4 },
             "host_cpu_busy_cores": 15.2, "active_leases": 2, "…": "…" },
  "end": { "…": "…" },
  "during": { "secs": 1790, "host_cpu_busy_cores": 15.5, "drone_cpu_busy_cores": 3.0,
              "drone_cpu_throttled_secs": 0.0 },
  "slow_host": true,
  "slow_host_reasons": ["cpu pressure 54.9% at start (threshold 30%)"]
}
```

`slow_host` is true when any of these held: CPU pressure (`some avg10`, the
higher of the host and cgroup files) at start at or above the admission soft
threshold (`psi_soft_pm / 10`, or 30% without an `admission` block); memory
pressure at start at or above 10%; load average per CPU at start at or above
1.5, used only when the host has no CPU pressure reading; 90% of the CPUs busy
at start or on average during the job; less than 10 GiB free on the work or
cache volume at start. `during` is computed from the two samples.

The job id is known only if a queue poll saw the job while it ran or a direct
lookup found it afterwards (see [GitHub job feedback](#github-job-feedback)).
A job that starts and finishes between polls has a row without `job_id`, and
`/jobs/{job_id}` returns 404 for it.

### Demand pressure and placement scores

`/status` and `borg_demand_pressure{class}` show a demand pressure (0 to 1000)
per class: 0 when every queued job has a runner coming, 1000 when unplaced jobs
outnumber idle slots two to one or a job is starving.

Among drones that may take a lease, the highest score wins: the learned profile
term (see [Learned profiles](#learned-profiles)) plus the host and cost terms.
Ties go to the tightest memory fit, then the drone name. GitHub still chooses
which queued job a runner takes, so scores decide only which host gets it.

### Build environment contract

[Capability admission](capability-admission.md) adds bounded job-user execution
proofs for sandbox, Docker, work-root and cache-root access.

Optional (`env_contract.enabled`, off by default). Before a CI runner lease or a
work unit is placed on a drone, the queen checks what the drone last reported
about its build environment. Five checks, each `required`, `advisory` or `off`
globally and per class (`env_contract.checks`, `env_contract.classes.<class>`):

* `compiler_cache`: `RUSTC_WRAPPER` is an allowed wrapper (`allowed_wrappers`,
  by file name: `sccache` by default, plus any single-flight wrapper in front of
  it), `SCCACHE_DIR` is set, the sccache server is reachable.
* `toolchain`: when the work declares a Rust toolchain, the drone has it. A unit
  declares it (`rust_toolchain`, which `borg run` reads from `rust-toolchain.toml`
  or `rust/rust-toolchain.toml` at the unit's tree); a class can declare it in
  config (`classes.<class>.rust_toolchain`). A mismatch is not admitted.
* `cache_store`: stats work, errors per thousand requests are under
  `max_cache_error_pm`, the cache directory has at least
  `min_cache_dir_free_bytes` free, and a write works. A hit rate at or under
  `hit_rate_warn_pm` after `min_requests_for_hit_rate` requests is a *warning* in
  `/status`, never a block.
* `resources`: memory available covers the class's memory (`mem_available_pct`)
  and CPU pressure is at most `max_cpu_psi_pm`. (Free capacity after active
  leases is the allocator's own rule.)
* `tools`: every tool in `required_tools` is on the job user's `PATH`.

A required check that fails **or is unknown** makes the drone ineligible for the
class; nothing else changes about placement. Facts older than
`facts_max_age_secs` (180) count as unknown. A drone that has never reported is
skipped unless `require_report`, so enabling the contract does not cut off
drones that predate it. Defaults when enabled: `toolchain` and `resources`
required, `compiler_cache`, `cache_store` and `tools` advisory.

The `tools` check covers what a job expects to find on `PATH`, such as `gh` or
`node`. `env_contract.required_tools` lists the tools every class needs and
`env_contract.classes.<class>.required_tools` replaces that list for one class.
Both lists default to empty, so the check passes until the operator names tools;
names must come from the drone's probe list (`git`, `gh`, `node`, `npm`, `pnpm`,
`python3`, `docker`, `cargo`, `rustc`, `bazel`, `go`, `uv`, `mise`, `jq`,
`cosign`). A drone whose facts show a required tool as `missing` fails the check,
and the reason names the missing tools. A drone whose facts carry no `tools` map
(an older binary) passes with a warning, and fails when `require_report` is set.
`/status` shows the missing tools and every probed version under the check's
observed values.

```json
"env_contract": { "enabled": true, "checks": { "tools": "required" }, "required_tools": ["git", "gh", "node", "docker"] }
```

`/status` shows each drone's `contract` (the checks with state, reason, observed
values and warnings, and the admission per class with the reason) and
`units.not_admitted` (why a queued unit is not admitted on each matching drone).
Metrics: `borg_env_contract_check{drone,check,state}` and
`borg_env_contract_admitted{drone,class}`.

**Drone probe spec** (the heartbeat field `env_facts`). The drone only measures;
verdicts and thresholds are the queen's. Every field is optional, and `null` /
absent means "not measured" (never "fine"). Probe as the **job user**, with the
environment a job will get, and cache results about 60 seconds (resend the cached
object with its original `observed_at`; the queen treats facts over 180 seconds
old as unknown, so probe at least that often):

| Field | How |
| --- | --- |
| `observed_at` | Unix seconds the probes ran. |
| `rustc_wrapper` | `RUSTC_WRAPPER` as a job sees it, resolved to a path through `PATH` if it is a bare name; absent if unset or empty. |
| `sccache_dir` | `SCCACHE_DIR` as a job sees it; absent if unset. |
| `sccache_server_reachable` | Whether the sccache server answers (connect to `SCCACHE_SERVER_PORT` or its socket, 5 s timeout). Never start a server to find out. |
| `sccache_stats_ok` | `sccache --show-stats --stats-format json` exits 0 within 5 s. |
| `cache_requests`, `cache_hits`, `cache_errors` | From that JSON: `compile_requests`, the sum of the `cache_hits.counts` values and the sum of the `cache_errors.counts` values (check against the installed sccache's schema). |
| `cache_dir_free_bytes` | Available bytes (`f_bavail * f_frsize`) on the filesystem holding `SCCACHE_DIR`. |
| `cache_write_ok` | Create, write and remove a small file named `.borg-probe-<pid>` in `SCCACHE_DIR`. |
| `toolchains` | For each toolchain `rustup toolchain list` shows, `{channel, rustc_version}`: the channel as `rust-toolchain.toml` would name it (`1.95.0`, `stable`, `nightly-2026-01-01`; strip the host triple) and the `release:` line of `rustc +<channel> -vV`. `null` if rustup could not be queried. |
| `mem_available_mib` | Linux `MemAvailable` from `/proc/meminfo`; macOS (free + inactive + speculative pages) times the page size, in MiB. |
| `cpu_psi_some_avg10_pm` | Linux `/proc/pressure/cpu` line `some`, `avg10` times ten, rounded; absent where PSI does not exist. |
| `load_per_cpu_pm` | The 1-minute load average (`/proc/loadavg`; macOS `sysctl -n vm.loadavg`) divided by the usable CPUs, times 1000. |
| `mem_psi_some_avg10_pm` | Linux `/proc/pressure/memory` line `some`, `avg10` times ten. macOS has no PSI: `sysctl -n kern.memorystatus_vm_pressure_level` is reported on the same scale, normal (1) as 0, warning (2) as 150 and critical (4) as 1000; any other value is absent. |
| `cpu_busy_pm` | Share of the CPUs busy since the previous heartbeat, from `usage_usec` in `/sys/fs/cgroup/cpu.stat`, in permille. |
| `tools` | For each of `git`, `gh`, `node`, `npm`, `pnpm`, `python3`, `docker`, `cargo`, `rustc`, `bazel`, `go`, `uv`, `mise`, `jq`, `cosign`: resolve the executable on the job user's `PATH` (as the job user, with the job environment) and record the first line of `<tool> --version` (`go version` for `go`), trimmed, at most 80 characters. `"missing"` when it is not on `PATH`, `"unknown"` when it is but prints nothing. The map is absent when the probe did not run. |

A unit's toolchain (`rust_toolchain`) matches an installed `channel` or
`rustc_version` exactly.

### `borg run`

```sh
borg run [--index | --tree <sha>] [--publish] [--class medium] [--wait-secs 60] -- <command...>
```

Runs a command on the fleet when a drone has capacity. It falls back locally
only when no fleet unit was accepted; with no `BORG_QUEEN` set it runs locally,
so wrappers can call it unconditionally. An uncertain result after acceptance
returns 125 rather than risk executing the same command twice.

* Environment: `BORG_QUEEN` (queen URL), `BORG_CLIENT_TOKEN` or
  `BORG_CLIENT_TOKEN_FILE` (default `~/.config/borg/client-token`; the token comes
  from `borg queen enroll-client`), `BORG_QUEEN_URLS` (comma-separated additional
  Queen URLs trusted for follower redirects), `BORG_RUN_WAIT_SECS`, `BORG_PUBLISH`,
  `BORG_TOOLCHAIN`. The equivalent repeated CLI option is `--queen-url`.
  Bearer-authenticated requests follow one 307 only when its target matches a
  configured Queen URL.
* The tree is `HEAD^{tree}` by default, `git write-tree` of the index with
  `--index` (pre-commit hooks), or `--tree <sha>`. The unit's identity is the repo,
  tree, argv, platform and toolchain, so an identical command that already passed
  for this tree is not run again (the receipt is reported, exit 0) and one that is
  running is joined.
* The drone has to be able to get the tree. A tree from a pushed commit is in
  its git mirror. Otherwise `--publish` uploads a `git bundle` to the queen
  (`PUT /v1/units/{id}/bundle`): a synthetic commit of the tree whose parent is the
  merge base with `origin/main`, bundled without everything that merge base
  already reaches, so it is small. Nothing is pushed to any remote. Without
  `--publish`, an unpublished tree runs locally.
* Falls back locally when the queen is unset or unreachable, refuses the unit,
  or the requested tree is unpublished without `--publish`. After acceptance,
  failure to observe completion (including pickup timeout, 60 seconds of Queen
  loss, or an infrastructure failure) returns 125. The client does not rerun
  work unless it can prove the remote unit stopped. A command that ran on a
  drone and exited nonzero returns its code.
* Ctrl-C cancels a unit this invocation created and leaves once the Queen has
  confirmed it, trying for 10 seconds. A second Ctrl-C leaves at once. A joined
  unit keeps running for the client that created it. If the client is killed
  instead, the Queen drops the unit if it is still queued (see `attached` below).

### Work units (gate and hook runs)

See [remote execution](remote-execution.md) for remote-only runs and JSON
results, [work-unit fairness](work-unit-fairness.md) for capacity shares, and
[placement diagnostics](placement-diagnostics.md) for `borg explain`.

Optional (`units.enabled`, off by default). While off, `/status` `units` shows only `enabled: false`, with empty counts and no recent units. Clients such as `borg run`, the
pre-commit hook and `mq` submit whole commands; drones run them. Enroll a client
with `borg queen enroll-client <name>` (prints a token once).

Client API (bearer: client token):

* `POST /v1/units` with `{repo, tree_sha, argv, platform, toolchain, class, timeout_secs?, force?, scope?, supersede_key?, record?, background?, attached?}`
  returns `201` `{outcome: "new", unit_id, ...}`, or `200` with `outcome:
  "joined"` (an identical unit is queued or running) or `"receipt"` (an
  identical unit succeeded recently; `receipt` has the proof). The key is
  (repo, tree SHA, argv, platform, toolchain); only successes are reused, never
  for another tree, and `force` skips reuse. `platform` is `<os>-<arch>`
  (`linux-x86_64`, `macos-aarch64`).
* `scope` is `deploy`, `main` or `pr` (default `pr`). The unit holds capacity
  under that scope and runs only on drones whose trust admits it (see
  [Drone trust](#drone-trust)): a `deploy` unit runs only on a deploy drone, a
  `pr` unit never does, and a `main` unit runs on either. Scope is part of the
  single-flight key, so a `main` or `deploy` unit never joins or reuses the
  result of a lower-scope run. Enroll a client with `borg queen enroll-client
  <name> --max-scope deploy|main|pr` (default `pr`) to set the highest scope
  its token may submit; a submission above that is refused with `403` and a
  message naming both scopes. `borg run --scope main` (or `BORG_RUN_SCOPE`)
  sets the scope on the client side.
* `supersede_key` (at most 128 characters) makes the newest submission win:
  when a new unit is created with a key, every queued unit from the same client
  with the same key is cancelled, and every running one is cancelled through
  the `cancel_units` heartbeat entry. A cancelled unit ends in state `failed`
  with `failure` set to `superseded by <unit_id>`. A unit submitted with
  `"record": true` (default `false`) is never superseded. The response lists
  the cancelled ids in `superseded`; `/status` `units.superseded` and the
  `borg_units_superseded_total` metric count them since the queen started.
* `"background": true` (default `false`) marks work nobody waits for, such as
  a shadow run. A background unit takes none of the reserved unit share, is
  placed only when no runner job is left waiting after a pass, and is placed
  after every other unit. When a later pass leaves runner jobs waiting, running
  background units are stopped through `cancel_units`, newest first, one per
  waiting job, and return to the queue without using an attempt. A background
  unit never runs on a cloud machine (`drone_expiry.burst_prefixes`) and never
  counts as demand for one, even with `units.cloud`. It is not part of the
  key: an ordinary submission of the same work joins the unit and makes it
  ordinary.
* `"attached": true` (default `false`) says the client reads the log until the
  unit ends, as `borg run` does. Each read is a check-in. The Queen fails a
  unit that is still queued 5 minutes after the last one, with `failure`
  starting `dropped:`. It counts only time in which it could have heard from
  the client, so a restart or a change of leader drops nothing. A submission
  without `attached` that joins the unit keeps it for good. A running unit is
  never dropped this way, and `attached` is not part of the key.
* `GET /v1/units/{id}` returns the unit (state `queued|leased|running|done|failed`,
  `exit_code`, `receipt`).
* `GET /v1/units/{id}/log?from=N&wait=S` returns log bytes from offset `N`,
  waiting up to `S` seconds (at most 30) for new bytes while the unit is active.
  Headers: `x-borg-next` (the offset to ask for next), `x-borg-state`, and
  `x-borg-exit` once finished and fully read.
* `POST /v1/units/{id}/cancel`.
* `PUT /v1/units/{id}/bundle` (the unit's own client; body is a git bundle, at most
  `units.max_bundle_bytes`, 64 MiB by default). A unit submitted with
  `"bundle": true` is not placed until the bundle arrives, and fails after
  `units.bundle_wait_secs` (60) without it. Bundles are deleted with their unit
  (7 days, the life of its receipt) or at once if the unit fails or is cancelled.

Drone protocol (bearer: drone token):

0. Say `runs_units: true` in every heartbeat request. The queen places units
   only on drones that do, so older drone builds (which never send it) are
   never given a unit during a rollout; `/status` shows it per drone.
1. The heartbeat response carries `units: [{unit_id, repo, tree_sha, argv, class,
   toolchain, timeout_secs, attempt, bundle_bytes}]` for units placed on this
   drone, and `cancel_units: [id]`. Placed units are resent until acknowledged.
2. Acknowledge by listing the unit id in `active_units` in the heartbeat request;
   that starts the unit. Keep listing it while it runs and until its result is
   delivered. A running unit the drone stops listing for 60 seconds is treated
   as lost and re-queued (up to `units.max_attempts`).
3. Run it: get `tree_sha` into the host git mirror of the unit's repository
   (`<cache>/git/<owner>/<name>.git`; a repository that is not a configured
   mirror gets one on first use, from the same remote base and with the queen's
   mirror credential, and the timer keeps it current). If `git cat-file -e
   <tree>` fails and the grant has `bundle_bytes > 0`, fetch
   `GET /v1/units/{id}/bundle` and `git bundle unbundle` it into the mirror; its
   prerequisite is a commit the mirror already has, so a failure refreshes the
   mirror and tries once more. Check the tree out into an emptied slot at
   `<slot>/_work/<name>/<name>`, where a CI job's checkout is, so path-keyed
   compile caches are shared with CI. Run `argv` there as the unprivileged job
   user with the same isolation rules as CI jobs (own process group, private
   `HOME`, the lease's cache environment, `CARGO_TARGET_DIR` at the slot's
   retained target `$BORG_CACHE_ROOT/<name>-ci/slots/<key>/cargo-target/<ISO
   week>`), and enforce `timeout_secs` (capped by the drone's `max_job_secs`).
   A unit counts against the drone's slots and `max_leases` like a lease.
4. Stream output with `POST /v1/units/{id}/log?offset=N` (raw bytes; `N` is the
   byte offset of the first byte of the body). Repeating a chunk is harmless;
   `409` means the queen holds fewer than `N` bytes, so resend from its length
   (the `200` body of any append is the queen's length).
5. Finish with `POST /v1/units/{id}/result` `{exit_code, duration_secs}` when the
   command ran to completion; the exit code is the command's verdict.
   Idempotent. When the drone did not run it to completion (it could not get
   the tree, the unit timed out, or a `cancel_units` entry stopped it), send
   `{exit_code, duration_secs, failure: "<why>"}` instead: the unit fails with
   that reason (a cancelled unit keeps its canceller's reason) and the client
   falls back. A drone that stops a unit because it is shutting down sends
   nothing; the queen re-queues it.

`units.drone_classes` limits the unit classes a named drone may run, for a host
that also serves people (`{"wsl-desktop": ["light", "medium"]}` keeps heavy units
off the desktop that hosts desk-build). A drone it does not name runs any class;
runner leases are unaffected.

Main and pull-request units run only on machines we own. They wait rather than
run on, or start, a paid cloud machine, unless `units.cloud` is true. Deploy
units still use the cloud deploy machines.

Units are placed by the runner allocator (class capacity, owner caps,
profiles, quarantine and probation) on drones whose `<os>-<arch>` matches, using
capacity left after CI runner demand. Among queued units the order is the one
runner leases use: `deploy` before `main` before `pr`, older first within a
scope, and `pr` units are the first held back when a drone is under CPU
pressure (see [Admission by CPU pressure](#admission-by-cpu-pressure)).

### Head watcher

Optional (`heads`, absent by default). The leader reads a repository's branch
and pull-request heads with `git ls-remote` every `poll_secs` and keeps what
changed, so work can start from a push without a GitHub webhook, workflow or
API call.

```json
"heads": {
  "repo": "example-org/app",
  "urls": ["https://git.example.test/app.git", "https://github.com/example-org/app.git"],
  "poll_secs": 5
}
```

* `urls` are tried in order on every pass and the first that answers is used:
  put our own git copy first and GitHub second. A `https://github.com/` URL
  is read with the `mirror_auth` App token when that is configured; the token
  is passed per command and never stored or logged.
* `refs` (default `refs/heads/*` and `refs/pull/*/head`) are the patterns
  asked for. `poll_secs` is 1 to 3600 (default 5). `git` is the binary.
* The first complete read of a repository stores its heads and logs nothing.
  After that, every created, moved or deleted ref is one row in a log kept for
  seven days. The log is in the queen's database, so a head that moved while
  the queen was down is logged by the first pass after the restart.
* An answer is applied whole or not at all. A pass in which no URL answers
  changes nothing: stored heads stay and nothing reads as deleted.
* `/status` `heads` shows the URL that answered last, `last_ok_at`, the number
  of heads tracked, changes logged since the queen started, and `last_error`:
  why the last pass read nothing, or which preferred URL was passed over
  (`source 1: ...`; URLs are not repeated there).
* Each pass reads the stored heads of the repository once (one row per ref)
  and writes only the refs that changed.

Adding `heads` to `config/borg/queen.json` is a live rollout; see
`docs/operations/borg.md`.

### The board

`borg board` shows and adds short notes between clients working in one
repository: what is being changed, tested or known broken. It is advice. No
command waits for a note, and without a queen or an answer it says so on
standard error and exits 0.

The queen fills most of it from work units. `borg run` and `borg cargo` send
`POST /v1/board/runs` with the lane (`BORG_LANE`, else the checkout's directory
name) and, when the unit runs a commit that is on the default branch, that
commit. When a unit ends, the queen
reads its log for libtest and nextest results and rustc and clippy errors, and
keeps names only: never a panic message or program output.

| Kept | Until |
| --- | --- |
| A failure and the trees it was seen on | 1 day |
| A failure in a `main`-scope unit | a `main`-scope unit of the same or a newer commit passes it, or 1 day unseen |
| A note | its expiry (2 to 24 hours by kind, at most 72), its author ends it, or for `broken`, every test it names passes on a commit newer than the note |

"Newer" compares commit times, so a slow run of an older commit neither closes
nor reopens a failure. A pass whose commit was not sent closes nothing, and a
fix branch tested in `main` scope neither opens nor closes one. A
compiler error closes when the same command passes, or the same subcommand with
`--all-targets` for the crate that did not compile.

Any client token reads and writes notes; the author is the token's client. A
temporary client sees notes and known failures but only its own units. Text is
at most 280 characters, control and invisible characters are removed when a
note is stored and again when it is shown, and text shaped like a credential is
refused. A client holds at most 150 live notes and the board 500. Notes are not
part of the shared authority object: a queen that takes over starts without
them.

| Endpoint | Use |
| --- | --- |
| `POST /v1/board/about` | What concerns these PRs, commit, paths, crates, tests or finished unit |
| `POST /v1/board/posts`, `DELETE /v1/board/posts/{id}` | Add a note, end your own |
| `POST /v1/board/runs` | Name the lane and commit behind a unit |

### Builds on a shared workstation

A workstation where people and agents run `cargo` by hand needs every build
admitted, not only the ones the queen places. `bargo` (`borg cargo`) is
`cargo` with that admission in front, and the drone on the same host is what
admits. The borg binary answers as `bargo` when started under that name, and
as `cargo` when installed as `cargo`, so agents can keep typing `cargo`.

```sh
bargo clippy -p example --all-targets   # = borg cargo ...; or install it as `cargo`, below
borg status --units                     # queued, running, waits, and why not admitted
```

**What `bargo` does with an invocation:**

| Invocation | What happens |
| --- | --- |
| Does not compile (`fmt`, `metadata`, `tree`, `--version`, help), or is started by an admitted build | The real cargo runs at once. |
| `check`, `clippy` (`BORG_CARGO_FLEET` changes the list) | Submitted as a work unit, like `borg run --publish`, for the tree of the tracked files as they are on disk now, uncommitted edits included. Identical invocations for an identical tree run once; the others join it or reuse its receipt. |
| `build`, `test`, `nextest`, `doc`, `bench`, `install`, `rustc`, `rustdoc`, `fix`, and a `check` or `clippy` with `--fix`, `--message-format`, `--target-dir` or `--timings`, or with `RUSTFLAGS` and similar exported | Runs here, in the caller's checkout and environment, after the drone grants a local token. |
| `run` | The build runs here under a token; the program then runs without one, so a long-lived program holds no build capacity. The program's arguments are told from cargo's options by `cargo run`'s own grammar, with or without `--`. An invocation with an option `borg cargo` does not know is run whole, under a token for as long as it runs. |
| A fleet invocation with an untracked file that is not ignored in the checkout | Runs here under a local token: the tree would not hold the file, and nothing git was not given is uploaded. `git add` the file to share the check. |
| A fleet invocation that would rewrite `Cargo.lock` (no `--locked` or `--frozen`, and `cargo metadata --locked` fails) | Runs here under a local token, so the lockfile it writes is the caller's. |
| A fleet invocation when this host's drone takes no fleet work, or takes it and the queen's status gives this host no slot for the class (a shared Linux workstation whose drone only admits local builds, or lends light slots only, such as dev-desktop) | Submitted as a work unit when the queen's status lists another Linux drone (`wsl`, `lxc` or `vm`) that runs units and has a slot for the class. The status names no platform, so a Mac never sends its work away. |
| A fleet invocation when no drone can take new work now (the queen's status gives this host no slot for the class, or its drone is not taking fleet work, and no other drone qualifies) | The fleet is still asked for a running unit to join or a receipt to reuse (`POST /v1/units/reuse`, which creates nothing; `404` when there is neither, and from a queen that predates it). Otherwise it runs here under a local token. |
| A fleet invocation the fleet cannot or did not finish (no queen, the queen's placement record shows no host that can take it as things stand, no drone took it within `BORG_CARGO_PICKUP_SECS`, the unit failed for an infrastructure reason) | Runs here under a local token. |

A work unit runs in a fresh checkout on the drone with the drone's
environment and its retained per-slot target, and its two output streams
arrive as one. Its command names `cargo`, which the drone's `PATH` resolves,
never this host's path to it, so the same check submitted from two hosts is
one unit; a unit that exits 127 (the drone has no cargo) is built here
instead. That is why only compiles whose whole result is their verdict
go to the fleet by default. `BORG_CARGO_LOCAL=1` keeps one invocation here.

There is no path around admission. When no drone answers on the admission
socket, the build is refused with exit 125 and the command that starts the
drone (`systemctl` on Linux, `launchctl` on macOS), or, when the socket
refuses this user, the group to join and a reminder that a login session
keeps the groups it started with. `BORG_CARGO_BYPASS=1` runs the real cargo without admission and says so
on standard error; it exists for the build that repairs the drone.

Other settings: `BORG_RUN_SCOPE=main` submits ahead of pull-request work, on
the fleet and in the local queue (the client token's maximum scope applies on
the fleet). `BORG_CARGO_CLASS=light|medium|heavy` sizes a build;
otherwise a build that names a package in `BORG_CARGO_HEAVY_PACKAGES` or the
whole workspace is `heavy` and any other is `medium`. `--workspace`, `--all`
and a `test` or `nextest` with no `-p` on a virtual workspace are refused
(exit 2) unless `CARGO_ALLOW_WORKSPACE=1`. `BORG_CARGO_PICKUP_SECS` (900)
bounds the wait for a drone to take a unit, `BORG_CARGO_WAIT_SECS` (10800) the
wait for a local token, and `BORG_CARGO_TIMEOUT` (2700, 0 for none) the build. Every gated build gets `CARGO_INCREMENTAL=0`,
`CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0` unless the caller
exports its own value; on the fleet they are part of the unit's command, so a
different profile is a different unit.

**Local admission in the drone.** `local_admission` in the drone config (off
by default; `borg drone install` turns it on for a new macOS drone, with the
socket at `<data>/admission.sock`):

```toml
[local_admission]
enabled = true
socket = "/usr/local/var/borg/admission.sock"
mem_budget_mib = 102400      # default: 80% of the host's memory
jobs_budget = 16             # default: the host's CPUs
min_free_mem_mib = 8192
max_load_per_cpu_pm = 2000
idle_reap_secs = 1800        # 0: never take back an idle token

[local_admission.classes]
heavy = { mem_mib = 28672, min_jobs = 4, max_jobs = 8 }
```

The class defaults are `light` 4096 MiB and 2 to 4 jobs, `medium` 12288 MiB
and 2 to 6, `heavy` 28672 MiB and 4 to 8, each sized down to the host: a class
the config does not name reserves at most the whole budget (`heavy`), half of
it (`medium`) or a quarter (`light`), runs at most `jobs_budget` jobs, and
`min_free_mem_mib` defaults to an eighth of the host, at most 8192. A 16 GiB
Mac therefore admits a `medium` build with about 8.4 GiB available. A class or
floor the config names is used as written; if a class's memory plus the floor
is more than the host has, the drone logs an error at startup naming it,
because a token of that class would wait forever.

The drone keeps one ledger for everything it lets run. A work unit or lease
the queen placed reserves its class's memory while it runs, in the same step
that checks the budget. A grant that does not fit yet is acknowledged and
held: the queen sees it as started and counts no failed attempt, the unit's
log says `[borg] waiting for memory on this host`, and it begins once its
reservation fits. While one waits, no local token is granted, so freed memory
goes to it first. The wait counts against the unit's `timeout_secs`. This
happens when a local token took the room after the last heartbeat, or when
the queen's class is smaller than this host's reservation (the queen charges
`heavy` by its own `classes` table). A local token is granted in order
(`deploy`, `main`, `pr`, oldest first) when all of these hold:

* its class's memory fits what is left of `mem_budget_mib` (an empty ledger
  always admits, so a class larger than the budget can run alone);
* the host has that memory available, plus `min_free_mem_mib`, plus the
  reservations of holders admitted in the last two minutes, which have not
  reached their peak;
* the host's memory pressure is below 100 permille (below 250 for `light`);
* the load per CPU is at most `max_load_per_cpu_pm`, unless nothing is
  admitted (load from builds outside the gate does not hold every build back).

A smaller request may go before a larger one of its own scope that waits
only because its reservation does not fit (the budget, or the host's
available memory): a light or medium build starts while a heavy one waits
for room only it needs. This stops after the larger request has waited 10
minutes; from then nothing passes it, so the next memory freed is its. A
request held by memory pressure or load is never passed, because those hold
every request alike, and work of a later scope never passes work of an
earlier one.

The load is the host's 1-minute load average, except for a drone in an LXC
on Linux. There it is the container's own: the threads of its own processes
that are runnable now (state `R`, read from `/proc/<pid>/task/<tid>/stat`),
averaged over about a minute the way the kernel averages its load, per
usable CPU. `/proc/loadavg` in a container is lxcfs's estimate or, where
lxcfs does not virtualize it, the node's own figure, raised by every other
guest; on 2026-12-13 dev-desktop read 70.6 (4400 permille on 16 CPUs) while
its own processes had 12 to 28 threads runnable and used 3.6 cores, and one
refused request held 29 behind it. Threads in uninterruptible sleep (`D`),
which the kernel's average counts, are left out: they wait on I/O and use no
CPU, and the pressure figures cover memory stalls.

An unmeasured fact blocks nothing. In a container, the host's memory and
pressure are the container's own (lxcfs reports its cap as the total), so a
drone with `host_metrics_url` set also reads the node: local admission then
uses the lower of the container's and the node's available memory and the
higher of their memory pressures. On 2026-12-08 dev-desktop's 48 GiB LXC
showed room while hephaestus-2 ran out of memory and was reset. Without
`host_metrics_url`, only the container's figures are used.

Each holder is told how many compiler jobs to run (`CARGO_BUILD_JOBS`): what
is left of `jobs_budget`, within its class's range. To keep waiting grants rare, the drone sends the queen a memory cap
of the budget less what local tokens hold, and per-class caps
(`max_class_leases`) of how many of each class the budget holds, each never
above the owner's own cap.

A token is the client's open connection to the socket. It is released when
the client closes it or dies, and taken back after `max_job_secs`. On Linux
it is also taken back when the client process (its pid from `SO_PEERCRED`
when it connected) and every process descended from it have used no CPU
time (`utime + stime`, with reaped children's time) for `idle_reap_secs`:
a liveness check, not a time limit, so any CPU used starts the count again.
A `borg cargo` blocked writing to a terminal whose ssh session is gone held
a token for almost three hours at 0% CPU before this. The drone logs a token
it takes back, closes the connection, and `borg status --units` lists the
last ten with the reason. The socket
has mode 0660: it grants a go-ahead and nothing else. Its path is at most 103
bytes, the limit of a Unix socket path on macOS. At startup the drone replaces
a socket nobody listens on (a refused connection); it refuses to start
admission, and removes nothing, when the path holds anything that is not a
socket, a socket another process answers on, or a socket it cannot reach.

`borg cargo` runs a local build in a process group of its own. On its time
limit, `SIGINT`, `SIGTERM` or `SIGHUP` it signals the whole group, cargo with
its compilers and linkers, and releases the token only when no member is left
(after 10 seconds the group is killed). A build in its own group cannot read
the terminal. A `borg cargo` that is killed outright (`SIGKILL`) releases its
token while the build it started may still be finishing.

`borg status --units` asks the same socket. It also says whether the queen
can place units on this drone now: `borg cargo` submits to the fleet only
while the queen has answered the drone within 90 seconds and the drone is
taking work, and while the queen's own status gives this host at least one
slot for the build's class (`theoretical_slots`: 0 when the class needs
Docker the host lacks, the build environment contract blocks it, or the caps
leave no room). A queen that is down, a drone that is draining and a class
the queen can never place here therefore cost a check no wait. The status
does not show every rule (`units.drone_classes` is one it omits), so a queued
check also reads its own placement record every 20 seconds and stops waiting
when the newest decision turned every host down for its trust, Docker or the
build environment, or considered none.

The queen lists only its newest units, finished ones included. When more
units are queued or running than are listed, the report says how many are not
shown. Text that comes from other clients (unit arguments, labels, reasons)
is printed with control characters replaced by `?`.

Admission reserves memory; it does not enforce a limit. On macOS there are no
cgroups, so a build that uses more than its class reserved is not stopped,
and `host_memory_guard_mib` has no effect. Build-box reclaim is Linux only; a
macOS drone removes a slot's retained cargo targets of earlier ISO weeks when a
unit next takes the slot (unless `reclaim` is off or `dry_run`), and nothing
else.

**Install on a Mac.** The drone first, then the shim:

```sh
sudo borg drone install --run-as "$USER" --queen <url> --token-file <host>.token \
  --max-leases 6 --runner-env RUSTUP_HOME="$HOME/.rustup" --runner-env PATH="<the PATH builds need>"
rust/tools/borg/scripts/install-cargo-shim.sh --zshenv
```

**Install on a shared Linux host (dev-desktop).** Its drone runs as `borg`
and lends the fleet four light slots under owner caps (`docs/operations/borg.md`,
"dev-desktop: a workstation that lends light slots"); its `local_admission` block
sizes the budget for 16 CPUs and 48 GiB (heavy 18 GiB, medium 8 GiB, light
3 GiB), with the socket at
`/var/lib/borg/admission.sock` (mode 0660, group `borg`). Put that block in
`/etc/borg/drone.json`, restart the drone, add the building user to the `borg`
group, and enroll a client for the queen (`borg queen enroll-client <name>
--max-scope main` on the queen; the token goes to `~/.config/borg/client-token`,
`BORG_QUEEN` to `~/.config/borg/env`). Then, from the Mac:

```sh
scripts/dev/install-borg-cargo.sh            # cargo and bargo in ~/.local/bin are borg cargo
scripts/dev/install-borg-cargo.sh --revert   # cargo is cargo-slot again
```

Local builds still run through `cargo-slot` (`BORG_CARGO_REAL`) for its
per-worktree target; a build borg admitted takes none of its slots.
`scripts/dev/dd-build.sh` runs `borg cargo` the same way, at main scope for a
head `origin/main` contains.

`--run-as` must be the user whose checkouts are built, so tokens and units
see the same toolchains. A unit's `HOME` is private to its slot, so name
`RUSTUP_HOME` (and a compiler cache wrapper, with `--runner-env RUSTC_WRAPPER=...`)
for it. The shim is a symlink named `cargo` to the borg binary in a directory
of its own, put first on `PATH`, with `bargo` beside it; the script refuses
to install it while no drone answers.

### Build-box reclaim

Every drone reclaims abandoned git worktrees and cargo `target/` and
`incremental/` directories by disk pressure and idle age (`reclaim` block of the
drone config; **on and deleting by default**, `"enabled": false` opts a host
out, `"dry_run": true` only logs). `reclaim::run_cycle` is the policy;
`drone::reclaim` implements `ReclaimHost` (Linux) and reports `ReclaimStats` in
the heartbeat (`reclaim`), which the queen audits (`/status` `reclaim`) and
exports as `borg_reclaim_*` metrics.

Roots: with `roots` empty the drone uses the standard build locations that exist
under every `/home/*` directory and the job user's home (`worktrees`,
`agent-worktrees`, `claude-worktrees`, `agent-work`, `.codex-worktrees`,
`.grok/worktrees` as worktree roots; `slot-targets`, `cargo-targets`,
`.cargo-targets`, `.cache`, `t` as cargo-target roots) and on the shared data
volume (`/srv/devdata/worktrees`, `/srv/devdata/agent-runs`,
`/srv/devdata/cargo-target`, `/srv/devdata/slots`). A worktree candidate is a
directory one or two levels below a worktree root that holds `.git`; a cargo
candidate is a directory one or two levels below a cargo root that holds
`.rustc_info.json`, plus each `incremental/` inside it. Roots on different
filesystems are reclaimed in separate cycles, each against its own usage.
The filesystems of `work_root` and `cache_root` are always measured, so every
drone reports usage and a recent cycle even with no build roots. Commands run as
the owner of the path or, when the drone cannot stat it (a private `750` home),
of its nearest ancestor the drone can stat; default roots are discovered the same
way.
`borg drone install` writes the default block and keeps an operator-edited one;
the off/dry-run block older installs wrote is replaced by the default.

What `drone::reclaim` guarantees, because the policy relies on it. Every probe
and deletion runs as the directory's owner (`setpriv`) under `timeout`, with
global git config ignored and no optional git locks, so a probe never rewrites
an index or leaves files owned by someone else. `probe` reports **busy** if a
process of that owner has its working directory, its executable or an open
file inside the path (`/proc/*/cwd`, `exe` and `fd`); **dirty** if `git status --porcelain` is
non-empty, untracked files included; **unpushed** if `git rev-list HEAD --not
--remotes` is non-empty; **protected** for a main checkout (git dir equals the
common dir) or a locked worktree; **not_git** when the path is not the top of a
work tree; and **unknown** whenever any step failed or timed out. Stashes live
in the repository, so removing a linked worktree never loses one. `delete` runs
`rm -rf` as the owner and, for a worktree, `git worktree prune` in its
repository. Audit sequence numbers start from the clock so they keep growing
across drone restarts.

Free space below the drone's reclaim floor counts as **critical** whatever the
percentage, and a pressure cycle then frees at least back to twice the floor.
The floor is the queen's disk floor for the largest class the drone's hardware
can host (`reclaim_floor_bytes` in the heartbeat response): a drone that hosts
heavy leases keeps the heavy floor (`env_contract.classes.heavy`) free, because
under it the queen stops placing heavy leases there. The drone keeps that floor
while it is not accepting leases (under the disk floor, a failed host
invariant such as a Docker daemon that is installed but down, draining): its heartbeat says whether it is set up to take leases
(`takes_leases`), and that decides the floor, not `accepting`. A reclaim-only
drone (`accept_leases: false`), and any drone of an older queen, uses the
queen's disk admission floor (`min_free_disk_bytes`, 10 GiB by default). The Docker tier always uses the
admission floor. CI slot tool homes
(`<cache_root>/<ns>/slots/<slot>/mise-home`) are a `cache_dir` tier between
cargo targets and worktrees; one is busy while the drone runs any lease, because
tools execute from it without holding a file open.

Reclaim cannot free the cache slot of a lease slot in use. It can free the
cargo targets inside it that no process uses once they reach the mode's age
(below). What a running job still writes, the queen covers at admission: every running lease keeps a running
reserve of the work filesystem (`env_contract.running_reserve_bytes`, 4 GiB by
default, or `env_contract.classes.<class>.running_reserve_bytes`), and new work
starts on a drone only while its free space less those reserves still holds
the new lease's floor (`docs/operations/borg.md`, rejection `disk` in
`/explain`). The drone's own floor and what reclaim keeps free do not include
the reserve.

**Build-cache slots** (`cache_slot`, the same tier). Jobs keep their retained
build output under a namespace of `cache_root` they name themselves:
`platform-ci.yml` writes `mono-ci/slots/<sha256(RUNNER_TOOL_CACHE)>/cargo-target/<week>`
and `mono-ci/hawk-shared/<week>`, publish writes `mono-publish/<service>/cargo-target`
and `mono-publish/bazel`. Every directory under `cache_root` that is not one of
the drone's managed cache kinds (or `git`) is such a namespace; each
`slots/<slot>` and each other entry of the namespace is one slot, and the slot
is the unit of eviction. The runner's tool cache is `_work/_tool` under the
lease's slot directory, so the drone knows which cache slot lease slot `N`
holds (`drone::reclaim::cache_slot_key`) and touches `.borg-last-used` in it
when the lease starts and ends: that stamp is the slot's last use (with no
stamp, the newest file inside). A slot of a lease slot in use is **busy**, and
so is anything inside it, whether or not a process has a file open there at
that instant, except its past weeks' cargo targets (`cargo-target/<week>[-<job>]`).
A job writes only the generation of the week it runs in, so this week's stays
busy with the slot (and last week's for the first day of a week, for a job that
started before the week turned): the cached nextest runner builds, checks its
result records and then runs the recorded binaries, with no process inside the
target between those steps. An older generation is busy only while a process
uses it, and otherwise goes by the `cargo_target` ages (`regenerable_min_age_secs`
under pressure and when critical, 7 days in hygiene; the default regenerable
age is 0). What it frees counts against the cache
cap in the same cycle, so the cap pass does not evict another slot for bytes
already gone.
Heavy leases reuse a drone's lowest slots, so on a drone that never idles,
such as a burst drone, those slots are always held, and before this every
heavy job's target piled up in them: `gcp-burst-q1c8ac8f` reached 98% on
2026-11-27, reclaim found nothing it could free, and `merge-gate` failed with
"No space left on device". With the default roots, each cycle also picks up
cache namespaces created since the drone started: a fresh burst drone has an
empty cache root until its first `merge-gate` job creates `mono-ci/slots`. Eviction is least recently used first: under pressure a slot is
eligible after `regenerable_min_age_secs` (0 by default), and when critical at
any age, until free space is back at twice the floor, so the disk does not fill
while admission still works. A heartbeat that finds
disk admission blocked runs a cycle at once (at most one a minute) instead of
waiting for the next `interval_secs` tick. `cache_slot_cap_gib` (default 0,
none) bounds the slots of one namespace together; above it the least recently
used go in any mode. The heartbeat's `reclaim.evicted` (and so `/status`)
counts the last run's deletions by kind. (borg-deploy-2 reached 99% on
2026-11-09 with twelve slots up to 55 GB each all used within the hour, 81 GB
of a week-old publish target and 36 GB of publish bazel cache outside every
root; reclaim deleted nothing and two CI runs failed with `No space left on
device` and a linker bus error.) With default roots and
`static_runner_work` (default on), the `_work/<repo>` checkouts of static GitHub
runners on the host (`actions.runner.*` units, `<WorkingDirectory>/_work`) are a
`runner_work` tier between tool homes and worktrees; one is busy while that
runner's `Runner.Worker` runs, and the runner's `_actions`, `_temp`, `_update`
and `_PipelineMapping` are never candidates. The same setting makes borg own the
rest of a static runner host's hygiene: each runner's tool cache
(`_work/_tool`, `runner_tool_cache`) and the caches its user's tools keep in the
home (`.cache/go-build`, `.npm`, `.pnpm-store`, `go/pkg/mod/cache`,
`runner_user_cache`) are the same tier as its checkouts and busy under the same
rule; its `_diag` directory (`runner_diag`) loses only log files older than
`runner_diag_max_age_secs` (1 day) in any mode, never the directory or the
current log; and regenerable CI temp entries in `/tmp` (`tmp_entry`: `go-build*`,
`getter*`, `trivy-*`, `rustdoctest*`, `maestro-pack-smoke-*`, `cargo-install*`,
`.*.node-gyp`, runner tarballs; an allowlist, because an unknown `/tmp` entry may
be a daemon's socket directory) go after `tmp_max_age_secs` (1 day) below high
water and by the pressure ages above it. (internal-runner-burst-01 reached 98% on
2026-11-09 with about 26 GB per runner in `_diag`, `go-build` and `_work/_tool`,
none of them a root.) Audit records of the newer
kinds (`cache_dir`, `runner_work`, `docker_*`) travel in `reclaim.recent_ext`, which a queen
older than them ignores instead of rejecting the heartbeat.

#### Docker tier

`reclaim.docker` (on by default; `"enabled": false` turns only this tier off)
runs after the file tiers, on the filesystem holding Docker's data root
(`docker info .DockerRootDir`). Each run lists containers, images and dangling
volumes, decides with the pure `drone::docker_reclaim::plan`, re-checks each
item immediately before removing it, and removes one item per command: `docker
rm -v <id>`, `docker image rm <id>` (a multi-tagged image is untagged tag by
tag), `docker volume rm <name>`, then `docker builder prune -f --filter
until=<age>` with `--reserved-space <bytes>` (buildx 0.17+) or `--keep-storage
<bytes>` (older). Nothing is forced and there is no `system prune`.

A volume is emptied in a cleanup container before `docker volume rm`. Docker
deletes a volume's files while holding the lock that creating a volume needs,
so removing a large database directly keeps every job on the host from starting
a container until it is done. A volume that is not empty after five minutes
stays, and the next cycle continues with it.

| Kind | Removed when | Always kept |
| --- | --- | --- |
| Stopped container (`exited`, `created`, `dead`) | finished `stopped_container_max_age_secs` ago (6h) | a container of a lease the drone runs; label `borg.keep` |
| Image | built or last pulled/tagged `image_max_age_secs` ago (24h) | used by any remaining container (running, paused or stopped); the newest image of each repository; label `borg.keep`; anything Docker refuses to remove |
| Build cache | unused `build_cache_max_age_secs` (24h) | `build_cache_keep_bytes` (10 GiB; 0 when critical) |
| Running CI container | started `ci_container_max_age_secs` ago (24h; not shortened by pressure; 0 = off), and provably made by CI: a GitHub Actions job/service container (`<32 hex>_...` name, the runner's 6-hex instance label, `github_network_*` network) or a CI postgres (`ci-postgres-*` with `ci.postgres.owner`). The only forced removal (`docker rm -f -v`) | anything without that provenance (a hand-started nginx stays forever); a running lease's; label `borg.keep` |
| Volume | dangling and created `volume_max_age_secs` ago (24h), only if anonymous (64-hex name) or created by a borg lease; `prune_dangling_volumes: false` turns it off | named volumes; a running lease's; label `borg.keep` |

Running databases with only `--rm`, `fsync=off` or a `mono-sqlx-<12 hex>` name stay: those fields do not establish CI ownership or that a consumer has exited. Legacy unlabelled databases require separately established ownership before cleanup.

Under pressure, images and build cache use `regenerable_min_age_secs` (0 by
default); stopped containers and volumes use `min_age_secs` (6h). In critical
mode, images and build cache keep using the regenerable age, while stopped
containers and volumes use `critical_min_age_secs` (1h); cache slots have no
age wait. Hygiene ages still cap removals; a `*_max_age_secs` of 0 means "only under pressure". The
cap `max_deletions_per_cycle` covers the tier's removals. Reclaimed bytes are
what the filesystem gained (image sizes
overlap through shared layers); they count toward `reclaimed_bytes_total`
(`borg_reclaim_bytes_total`) and separately `docker_reclaimed_bytes_total`.

#### Job-credential wipe

`credential_wipe` (on by default) removes the credential files CI jobs write into
a home: `.netrc`, `.git-credentials`, `.docker/config.json`, `.kube`,
`.config/gcloud`, `.terraform.d/credentials.tfrc.json`, `.npmrc`, `.pypirc`,
`.aws`, `.azure`, `.config/gh`, `.config/helm/registry`,
`.config/containers/auth.json`, `.cargo/credentials{,.toml}`, `.vault-token`,
plus `extra_paths`. Caches and the runner's own registration (`actions-runner/`)
stay. Leases already get a private `HOME` that is deleted with the lease; the job
user's own home is wiped anyway at startup and whenever the last running lease
ends. With `static_runner_homes` (default) the drone also wipes the homes of the
static GitHub runners on its host (users of `actions.runner.*` units, as on
internal-runner-burst-01) every `interval_secs` (300) when that runner has no
job (`Runner.Worker` not running) and the file is untouched for `min_idle_secs`
(600). Removals run as the home's owner, never as the owner of the path (which a
job could make a symlink); root-owned homes and administrator accounts (`sudo`,
`wheel`, `admin`) are never wiped. Paths are logged, never contents.

### Quorum rollout

`rollout_target_version` plus `rollout.previous_version` turns on a gated rollout
of a new drone version: the queen tells one Linux and one macOS canary the
target through `desired_version` in the heartbeat response, promotes through
waves only while success rate, host-failure rate against the control group and
heartbeat health agree, and halts and tells every drone the previous version
otherwise. State is persisted; see `rollout` in `/status` and
`borg queen rollout halt|reset`. Drones update between jobs when
`desired_version` differs from what they run, and may downgrade.
A wave never tells a busy drone that is the last one in service for some
class and scope (by its trust): it waits, saying so in `waiting`, until
another drone can take that work or the drone goes idle. Before this, a wave
drained the only deploy-trusted drone behind one long lease, and every deploy
job waited.

A wave counts as told when its share of the drones that can update now (fresh
and not held) is told; a member that was deleted, went silent or is held does
not count. `waiting` names every drone a pass did not tell, with its reason.
The last wave does not wait for a busy drone that is the last in service for a
scope or a label. When the rollout is `complete`, a drone still on another
version keeps it (`rollout.gate.state.deferred`) until a pass can tell it the
target within the same rules, `max_unavailable_pct` included; `waiting` shows
why, and the rollout log records each drone told after completion. Every other
drone, a new one included, is told the target. A told drone that has not
updated `update_timeout_secs` after it went idle, or that still takes work
that long after it was told, no longer holds the others back. The next
rollout leaves a drone still in `deferred` on the build it runs until a wave
tells it.


With `"rollout": {"follow_queen": true}` and no `rollout_target_version`, the
target is the build the queen runs (`/status` `queen.version`), so a queen
self-update carries the drones with it through the same canary and wave gate.
A queen self-update during a canary or wave keeps the persisted rollout target
until it completes or halts, including every wave's observation period. The next
pass then adopts the current queen build. A rollout whose stage has not moved
for `soak_secs` plus `supersede_stalled_after_secs` (default 2400) is stalled, and the current
queen build supersedes it with a fresh canary. The canary stage is timed from the
start of the rollout, so replacing a canary does not put the newer build off. An
explicit `rollout_target_version` still overrides the active rollout immediately.

A canary is an owned host that takes leases, never a burst drone (a name matching
`drone_expiry.burst_prefixes`). A canary that left the fleet, went silent before it
ran the target, or runs the target, holds no job and finished none for
`canary_idle_timeout_secs` (default 1800) is replaced by another host of its OS.
With no host left to try, the rollout halts after that same time.

A canary updates only once the work it holds has finished, so the queen chooses
the host that can update soonest: one holding no lease or unit, else the one
whose work is expected to end first. It estimates that from how long each
running job has usually taken over the last seven days (the 90th percentile for
its repository and job name, else for its class, else `lease_max_secs`), less
how long the lease has run; a unit runs to its timeout at most. A host expected
to hold work past `drain_timeout_secs` is the last choice.

A told canary that still holds work `canary_stuck_secs` (default 1800) after it
began to drain is released when another host of its OS is free sooner: one
holding no work, or whose work is expected to end before the canary's, however
long that is. The released host is told to keep the version it runs
(`rollout.gate.state.released` when that is not the previous version), so it
stops draining and its cordon lifts. It learns that from one heartbeat's answer
and takes work from the heartbeat after it. Its running jobs are never stopped.
With no such host the canary is kept, cordoned, and `waiting` says so.

A canary that ran the target and finished no job is not tried again in that
rollout (`rollout.gate.state.canary_idle_tried`); every other host of its OS
is tried, in name order, before the rollout halts. Every replacement is in the
rollout log with its reason, and `borg_rollout_canary_replacements{reason}`
counts them for the current rollout (`stuck`, `idle`, `gone`, `silent`,
`maintenance`, `burst`).
The previous version (what a halt rolls back to) is fixed when each rollout
starts: the last rollout's target if it completed, its previous otherwise, or
with no history the version most fresh drones run. No drone is told a
version before the gate's first pass.
### Learned profiles

The queen builds per-drone, per-class profiles from telemetry: speed against the
fleet median for the same job family (the job name without matrix suffixes) and
reliability from host-caused failures only. They add to the placement score in
proportion to the evidence, so proven faster and more reliable hosts are
preferred when placing a runner. See `profiles` in the queen config and
`profiles[]` in `/status`.

The host term covers how loaded a drone is right now:
`-1 * pressure + 250 * free_vcpu / budget_vcpu` for medium and heavy work, and
`-1 * pressure` for light work. Here `pressure` is the drone's fresh CPU
pressure in permille: PSI, or the load estimate without PSI (see
[Admission by CPU pressure](#admission-by-cpu-pressure)), and 0 when unknown or
when admission is off. With both terms, main heavy and medium work goes to
drones that are fast and idle first. A host that is historically slow (speed
550 permille costs 450 points) or loaded (PSI 450 permille costs 450 points)
gets work only when nothing better has room, and above the admission
thresholds it gets none. Light work keeps packing onto the tightest fit.
`/explain` shows each candidate's `host` term next to `profile`.

### Learned job memory

A class reserves one size for every job that asks for it, and most jobs use a
fraction of it. The queen learns what each job needs from the leases that ran
it, and reserves that instead, so the same drones run more jobs at once.

A job is its repository, workflow, GitHub job name and class. The workflow is
part of it because job names repeat: two workflows each had a job named
`sweep`, one peaking under 1 GiB and one at 18 to 22 GiB. It is the workflow's
id, which GitHub reports on the run and a rename does not change; the display
name is kept for `/status`. The queen records the job on the lease
(`leases.job_repo`, `job_workflow_id`, `job_workflow`, `job_name`) when GitHub
lists it on the lease's runner. A lease with no workflow recorded teaches
nothing, and a queued job whose workflow is not known keeps its class size.
Leases from before the workflow was recorded are not used, so after an upgrade
every job runs at its class size until it has five new leases.

A job's reservation is the 95th percentile of its peak memory over the last 14
days, times 1.25, at least 512 MiB, once it has five finished leases with a
memory reading. It is never less than the largest peak any of those leases
reached: a job whose runs come in two sizes is given room for the large one.
A lease that was OOM-killed says the job needed more than it was seen to use:
later runs reserve at least the class size, and twice the killed lease's peak,
whatever the sample count. The queen keeps the first result of a lease it had
already ended (a runner deregisters before its drone reports).

Two jobs, `full-rust-test-shard (workspace-rest)` and `merge-gate-tests (rest)`,
have readings from before 2026-12-20 22:43Z that counted shared pages once per
process. Those readings no longer raise them above the class size; later
readings and OOM kills do (`RESUMMED_JOBS`).

An OOM kill always holds something back, from the next pass, even before the
queen knows whose it was:

| What is known about the killed lease's job | What reserves at least its class size |
| --- | --- |
| Its workflow (the queen saw it on the runner) | That job |
| Only a job name (leases from before workflows were recorded) | Every job of that repository, name and class, in any workflow |
| Nothing (it started and died between two passes, and its run ended or was re-run) | Every job of the lease's class |

The last hold is wide, so the queen ends it: after placement it lists every
attempt's jobs of the few runs that can hide the job (runs that stopped being
listed when the lease ended, and runs that were re-run), at most four listings
a pass, and records the job when it finds the lease's runner. `/status` shows
`job_memory.held_classes` and `held_job_names` while holds are in force.

A lease counts as OOM-killed in two ways. With its own cgroup the drone reads
the lease's `memory.events`, which counts a kill of the job's processes
whichever limit caused it. Without one (no delegated cgroup, or limits off)
the drone compares the `oom_kill` count of its container
(`/sys/fs/cgroup/memory.events`) before and after the lease and reports
`host_oom` when it rose. That does not say whose process was killed, so every
such lease running then is recorded as OOM-killed: each was part of what the
host had no memory for. A drone on a bare host has no such count and reports
nothing.

GitHub, not the queen, chooses which queued job a new runner takes, so a lease
is sized in two steps:

| When | What the lease reserves |
| --- | --- |
| Minted | What the queued job it is sized for is known to need. Each grant is sized for the oldest queued job of its class and scope that some drone has room for; a larger job ahead of it with no room anywhere is passed over. A queued job nothing is known about counts at the class size, and a warm runner with nothing of its key queued reserves the most any queued job it could take needs (a deploy runner deploy jobs, a main runner main jobs, a pull-request runner pull-request and main jobs), else the class size. |
| Its job is known (GitHub reports the job in progress on its runner, one pass later) | What that job needs: less than the class for most jobs, more for the few that outgrow it, up to the drone's budget and the lease's memory limit. A drone without a delegated cgroup enforces no limit, so a job seen to peak above the limit reserves up to that peak. An unknown job goes back to the class size. |

GitHub, not the queen, chooses which queued job a runner takes, so a runner
sized for a small job may be handed a larger one. No runner is sized more than
2048 MiB (`MISPAIR_SLACK_MIB`, what a drone keeps back for its system by
default) under what the largest job it could take can use under its lease's
memory limit; it then overshoots by at most that until its lease is resized a
pass later. A light runner sized for a 1.4 GiB job beside a queued 3.6 GiB job
is minted at 1.4 GiB; a heavy runner beside a 34 GiB publish is still minted
near the publish's size. A pending runner keeps the size it was minted at,
raised to that floor.

A job with a `borg-disk-<N>g` or `borg-mem-<N>g` label goes only to a runner
minted with that label, so it sizes only those. Runners without one are sized
by the jobs without one. GitHub may hand a labelled runner to a job without the
label; once that job is known, the lease reserves what the job needs, not what
the runner's label declares.

A job passed over is not starved: once it has waited 600 s
(`SKIP_BOUND_SECS`), a pass that still cannot place it holds the drone with
the most room among those it could run on (`reserved_for` in `/status`), and
smaller work of its key stays off that drone until it drains enough to take
the job. `/explain` names each grant's job (`sized for receipt: 1408 MiB`),
each job passed over (`skipped propose-lower-ceilings: needs 3648 MiB, drone
has 3482 MiB (build-medium-1)`) and each drone held (`reserved build-medium-1
for propose-lower-ceilings`). Slot counts in `/status` and preemption still
count a class at the most any queued job needs.

The class still sets the vCPU share, the labels and the memory limit
(`lease_memory`: the class size plus headroom, or the mint size plus headroom
for a runner minted over its class, so the limit is never below what a lease
reserves). A drone hosts a class only if its budget fits the
class size, whatever the queued jobs need. The grant carries the reservation
(`reserve_mem_mib`) and each heartbeat answer lists what the drone's running
leases reserve now (`lease_reserve`), so a drone with
[local admission](#builds-on-a-shared-workstation) holds the same number in
its ledger. That drone still caps the leases of a class by its own class table
(`max_class_leases`).

Everything that counts room counts it the same way. Preemption cancels a job
only if what the other leases reserve leaves the starving runner its mint
size. An idle standby yields when its room fits the waiting deploy runner at
its mint size. Work units keep their class size, so the burst rule counts a
class's idle slots at the class size while units of that class wait.

```toml
[job_memory]
enabled = true       # false: every lease reserves its class size, at once
dry_run = false      # true: learn and report, reserve class sizes
window_days = 14
min_samples = 5
percentile = 95
margin_pct = 125
floor_mib = 512
oom_factor_pct = 200
refresh_secs = 300
```

With `enabled = false` or `dry_run = true` a lease sized earlier goes back to
its class size at the next grant, heartbeat and pass, and the heartbeat tells
the drone's ledger so.

`/status` reports it under `job_memory`: what a runner minted at the last pass
reserved per class and scope (`mint`), what the active leases hold next to what
their class sizes would (`active`), reserved against used memory-time and OOM
kills over the last day's finished leases (`recent`), and the 50 learned jobs
furthest from their class size with their workflow, samples, percentile,
largest peak and reservation
(`jobs`). In dry-run the same fields say what would be reserved. `/metrics`:

| Metric | Meaning |
| --- | --- |
| `borg_job_memory_applied` | 1 while leases reserve learned sizes (on and not dry-run). |
| `borg_job_memory_jobs_learned` | Jobs with a learned reservation. |
| `borg_job_memory_mint_mib{class,scope}` | What a runner minted at the last pass reserved, where under the class size. |
| `borg_job_memory_active_leases{class,coverage}` | Active leases; `coverage="learned"` counts those running a job with a learned reservation. |
| `borg_job_memory_active_reserved_mib{class,sizing}` | What the active leases reserve by `sizing="class"` and `sizing="learned"`. |
| `borg_job_memory_recent_mib_seconds{class,kind}` | Memory-time of the last day's finished leases: `reserved`, `class` and `used` (at each lease's peak). |
| `borg_job_memory_recent_leases{class,coverage}` | The last day's finished leases with a known job; `coverage="learned"` ended on a learned reservation. |
| `borg_job_memory_recent_oom_kills{class}` | OOM kills among them. |

The peak a drone reports is sampled, and without the per-lease Docker endpoint
it leaves out the job's containers, so a reservation can sit under what a job
really used. The allocator still charges a drone the larger of what its leases
reserve and what it measures in use, and the memory limit and the host memory
guard still apply.

### Owned hosts before burst

Paid burst drones (names matching `drone_expiry.burst_prefixes`) carry a cost
term: `-(burst_cost_permille - 1000)`, 0 for owned hosts.
Without it a burst VM's larger, faster profile wins every grant, the
VM is never idle long enough to drain, and owned hosts sit empty. The default
`burst_cost_permille` of 5000 (a 4000-point penalty) outweighs the speed and
idle terms, so a burst drone only gets work no owned host has room or admission
for. The cost reorders eligible drones only: trust, admission, environment,
and owner caps still decide who may take a lease.

Among burst drones, medium, heavy and light work goes to the one with the
largest share of its vCPUs in use that still has room, so one paid machine fills
before the next is used and the empty one can drain. Owned hosts keep the
opposite rule for medium and heavy work: the idle one first. CPU and memory
admission still close a burst drone that is saturated.

```json
"placement": {"burst_cost_permille": 5000}
```

`/status` `placement` counts `grants` and `burst_grants` since the queen
started, and `/explain` shows each candidate's `cost_score`. `dry_run: false`
from an older config is accepted and ignored; `dry_run: true` is rejected.

The same switch makes the profile term follow the queue. GitHub, not borg,
picks which queued job a fresh runner takes, so a runner is minted for the
jobs queued under its class. With `dry_run: false` each drone's profile counts
every queued job at that drone's speed for the job's family (its median
against the fleet median), and at the drone's class speed when it has fewer
than `profiles.min_samples` runs of that family. A family therefore goes to the
drone that runs it fastest, and new or rare families fall back to the class
profile. `/status` `queue[].families` lists the most-queued families per label.

Every allocator decision records a `reason`: the term that separated the
winner from the best other eligible drone (`cost`, `profile` or
`host`), `spares_larger` when it was kept off a drone that larger waiting
work can use, or `only_eligible`, `tightest_fit` or `name` when nothing else
did.
`/explain` shows it with each candidate's terms, and `/status`
`placement.placed` lists the newest decisions with their drone, reason and
score.

### Host health

The queen scores each drone's host-caused failures (from telemetry with
`failure_class: host`) with a half-life decay. Code failures never count. It
recommends quarantine on moderate evidence, and quarantines automatically only
when failures from several distinct runs corroborate, the failures do not look
fleet-wide, and enough other hosts remain in service. A quarantined host returns
after a cooldown, on probation (one lease at a time), once a few jobs succeed.
Tune it with a `health` block in the queen config (`auto_quarantine`,
`half_life_secs`, `window_secs`, `corroboration_runs`, `cooldown_secs`,
`proof_jobs`, and the bounds); `/status` shows each drone's `health`.

### Drone availability and expiry

A drone whose last heartbeat is older than `drone_stale_secs` (60) is
`stale`. It holds no schedulable capacity: it is left out of `slots`,
`free_slots` and placement, whatever its `health` says. `health` and
`profiles` describe past failures and speed only. Each drone in `/status`
carries `availability` (`alive` or `stale`), `last_seen_age_secs` and, for a
stale drone that will be removed, `expires_in_secs`. `stale_drones` lists the
stale names. When a drone goes stale, a `drone_stale` health event is logged.

A drone that stays silent past its expiry is removed with its token and lease
records, and a `drone_expired` health event is logged. Configure the expiry in
the queen config:

```json
"drone_expiry": {"after_secs": 604800, "burst_prefixes": ["gcp-burst-"], "burst_after_secs": 1800}
```

`after_secs` (7 days by default) applies to every drone. `burst_after_secs`
(30 minutes) applies to drones whose name starts with one of
`burst_prefixes`; cloud burst drones delete themselves and never come back
under the same token. 0 turns either expiry off. A drone that has never sent a
heartbeat is never removed. A removed drone that comes back has to be enrolled
again.

`/status` `capacity` shows, per class, `schedulable_slots` (what the alive,
accepting drones could hold if empty) and `free_slots` next to `unmet_main`,
`unmet_pr` and `unmet_deploy`. The unmet counts are the last pass's
`unmet_placeable`. When main demand of a class in `capacity_alarm.classes`
stays unmet for `capacity_alarm.after_secs` while that class has at most
`capacity_alarm.max_slots` *free admitting* slots, the queen logs a
`capacity_starved` event (drone `fleet`; the reason names the drones that
went stale within the last day, and counts the ones silent longer or never
seen).
A free admitting slot is room left after placement on a drone that admits
every scope of the class (not shedding under CPU pressure, class not blocked
by its environment); `schedulable_slots` is the nominal total and does not
gate the alarm. The starvation clock starts at the oldest queued main job of
the class, so a queen restart does not reset it. The same effective idle
count feeds `pressure` and the burst rule's `scale_up.max_free_slots`, so a
drone shedding work under pressure never masks unmet demand.
When the condition clears, it logs `capacity_restored`. `capacity.<class>.alarm`
and the metric `borg_capacity_starved{class}` show whether the alarm is
raised, and `borg_unmet_jobs{class,scope}` exports the unmet counts. The
alarm is on by default for heavy and medium, with `max_slots` 2 and
`after_secs` 600:

```json
"capacity_alarm": {"enabled": true, "classes": ["heavy", "medium"], "max_slots": 2, "after_secs": 600}
```

`capacity_starved` judges class demand, and a job pinned to labelled drones
(`cgroup-host-ns`, `borg-mem-<N>g`, ...) is split out of class demand, so it
never sees one. The per-job alarm does: a main job queued for
`capacity_alarm.job_wait_secs` (default 3600) or a deploy job queued for
`capacity_alarm.deploy_job_wait_secs` (default 720), 0 turning either off, logs a
`job_stuck` event (drone `fleet`) naming the repository, run, job, labels and
wait, once per job, and `job_unstuck` when it leaves the queue. `/status`
`stuck_jobs` lists them longest first, and `borg_stuck_jobs{scope}` counts
them. Pull-request jobs are left out: they yield to main by design.

Each `job_stuck` event gives the job, its wait and a `state`. The
`newer_job_picked_first` state means a newer job with the same labels has a
runner assigned and the current runner listing shows an online idle runner
with those labels; it reports observed ordering, not a GitHub `skipped`
conclusion. `waiting_for_capacity` means matching runners are currently busy
or offline. `runner_state_unknown` means the current listing has no matching
runner state or lacks enough assignment-age evidence, so Borg cannot distinguish
those cases. Other states identify an idle runner GitHub has not assigned after
the grace period, or idle runners that lack a requested label. The `reason` label on
`borg_stuck_job_waited_seconds` uses the same state names.

The queen reads queued jobs from GitHub's status-filtered run listings plus
the newest page of the unfiltered listing. Those listings sometimes leave out
an active run, and the unfiltered page covers only the newest hundred runs.
So a run polled with a job not yet completed is polled again on the next tick
whether or not a listing returns it, until its jobs are all completed or
GitHub refuses the read with a non-transient error.
If a listed run's first jobs read fails transiently, the queen keeps up to
four such run IDs per repository (lowest IDs first) for the next completed scan.
An omitted run gets one retry, not a queue entry: only jobs returned by
GitHub count. A second failure while omitted drops the ID. An aborted scan,
quota cooldown or reuse of a low-quota snapshot does not consume the retry.

`/status` `deploy_coverage` lists the fresh, accepting drones whose trust
admits deploy jobs (`live_drones`). Deploy jobs run nowhere else, so with
none they queue indefinitely, and `capacity_starved`, which watches main
demand, says nothing. When there has been no live deploy drone for
`capacity_alarm.after_secs`, the queen logs `deploy_uncovered` (drone `fleet`;
the reason gives the unmet deploy jobs and names the deploy drones that went
stale within the last day), and `deploy_covered` when one is live again, or
`deploy_not_required` when coverage stops being expected (no deploy drone
enrolled and no deploy job unmet). A deploy drone whose CPU-pressure
admission is `Closed` takes no new deploy lease and does not count as live
unless it holds a deploy standby, which promotion starts regardless of
pressure. The `deploy_uncovered` reason lists stale deploy drones apart from
fresh ones that take no deploy job (not accepting, or closed by pressure).
`deploy_coverage.uncovered_since` and `deploy_coverage.alarm` carry the same
state; the metrics are `borg_deploy_live_drones` and `borg_deploy_uncovered`.
The alarm follows `capacity_alarm.enabled` and is raised only once a deploy
drone is enrolled or deploy jobs wait, so a fleet that never runs deploy jobs
is not alarmed.

`/status` `static_runners_offline` lists the organization's non-borg runners
that GitHub reports offline (a static runner whose service stopped, was
OOM-killed or lost its host), each with its custom labels and the time this
queen first saw it offline (the time resets when the queen restarts). The
metric `borg_static_runners_offline{runner}` is 1 for each. Borg's own runners
are never listed; they are ephemeral and expire with their lease.

All of these events go to the same audit trail as quarantines: `health_log`,
shown as `health_events` in `/status`, and a `WARN` line in the queen journal.

#### Alert metrics

Production Prometheus scrapes `/metrics` through the tailnet (job
`borg-queen` in dx-corp/k8s), and the rules in
`k8s/monitoring/prometheus-rules/borg-queen.yaml` there post to Slack
`#ensemble`. These gauges exist for those rules:

| Metric | Meaning |
| --- | --- |
| `borg_capacity_starved_seconds{class}` | How long main demand has starved (the alarm clock above); absent when not starved. |
| `borg_capacity_admitting_free_slots{class}` | Free admitting slots after the last pass, the room the alarm judges (`capacity.<class>.admitting_free_slots`). |
| `borg_drone_stale{drone}` | 1 for each stale drone. |
| `borg_deploy_live_drones` | Fresh accepting drones that admit deploy jobs; deploy jobs queue indefinitely at 0. |
| `borg_deploy_uncovered` | 1 while `deploy_uncovered` is raised (no live deploy drone for `capacity_alarm.after_secs`). |
| `borg_drone_disk_admission{drone,state}` | 1 for the current disk admission state (`pass`, `fail`, `unknown`); `fail` blocks new leases. |
| `borg_drone_disk_free_bytes{drone,mount}` / `borg_drone_disk_min_free_bytes{drone}` | Reported free bytes on the `work` and `cache` filesystems, and the floor. |
| `borg_static_runner_offline_seconds{runner}` | Seconds since this queen first saw the runner offline. |
| `borg_burst_never_enrolled_timestamp_seconds{drone,vm,zone,bootstrap_stage}` | End time and last bootstrap stage for each VM that ended in the last 24 hours without a heartbeat. |
| `borg_burst_pool_breaker_tripped{pool}`, `borg_burst_pool_breaker_failures{pool}`, `borg_burst_pool_breaker_probe_due_timestamp_seconds{pool}` | Enrollment breaker state, failure count and probe time per pool. |
| `borg_drone_info{drone,version,trust}` | The version each drone reports: `<package>+<first 12 hex of the binary's sha256>`, so a drone that missed a roll shows a different `version` from the fleet. Rollout targets without `+` match every build of a release. |
| `borg_drone_host_invariant_failing{drone,check}` | 1 per host invariant the drone reports broken (`ip_forward`, `docker_daemon`, `container_network`, `disk`, `slots`; `drone::invariants`). The drone takes no leases while any but `disk` fails (disk has its own admission). `slots` means every slot directory holds files the drone could not remove, as root through Docker either, so it can start nothing (see [slots](#slots-path-remapping-and-compile-cache-keys)). The container network check runs a `busybox` container on the default bridge that must resolve and connect to `host_invariants.probe_host:probe_port` (github.com:443) at startup and every `interval_secs` (600). A failed probe is run again after 60 seconds, so a probe that did not finish keeps the drone out for about a minute; it still takes no leases until a probe passes. The detail of a failed probe starts with whether the host itself, outside Docker, reaches the same target. A probe that did not finish reports why in `host_invariant_failures[].detail` (at most 300 characters): timed out after 120 s, or the exit code (125 means docker could not run the container, an image pull or daemon error), then the first three stderr lines. The image comes from `host_invariants.probe_image` (`busybox:1.37`, which is Docker Hub unless the daemon has a registry mirror), pulled when missing; point it at a mirror a host without Docker Hub access can reach. |
| `borg_drone_active_leases{drone}` / `borg_drone_accepting{drone}` | Leases and placed work units the drone holds, and whether it takes new ones: a drone with free capacity 0 and nothing held while its class has queued jobs is stuck. `/status` counts the two apart (`active_leases`, `active_units`). |

### Supersede janitor

The optional supersede janitor cancels queued pull-request workflow runs whose
head commit is no longer the pull request's head. Add a `supersede_janitor`
block (optionally `token_path` or `BORG_JANITOR_TOKEN` for a static token with
`actions: write`; without either the janitor uses the queen's own App installation
token, minted and refreshed on demand, so the App needs Actions: read and write;
`dry_run` defaulting to true, `interval_secs`, `max_cancels_per_pass`) to turn
it on. By default it never cancels a run that has started.

Two further switches, both off by default and both subject to `dry_run` and
`max_cancels_per_pass`, remove other waste. `cancel_running = true` also
cancels superseded pull-request runs that are already in progress; a run that
finished between the listing and the cancel is counted as `raced`.
`dedupe_same_sha = true` looks at the queued and in-progress runs of each
repository and groups them by workflow, head commit, event and pull request
number. In a group of more than one it keeps the in-progress run (the lowest id
if several are running), or else the queued run with the lowest id, and cancels
the others only if they are still queued; a running duplicate is never
cancelled. `workflow_dispatch`, `repository_dispatch` and `merge_group` runs
are never grouped. Dispatches at the same head can carry different rollout
payloads, and publication waits on those exact runs. Each cancellation is logged with
the id of the run that was kept. With `dry_run` the log and `would_cancel` show
what would have been cancelled.

A land-green replay tests main plus one pull request from a `workflow_dispatch`
run, which GitHub links to no pull request. land-green names it
`replay for #<number> <head>`. The janitor cancels a run with that name once
the pull request is closed or at another head, counted in `closed_pr`. When the
pull request cannot be read, the run is kept. A re-run of such a run keeps its
name, so the next pass cancels it again.

`dead_merge_queue_runs = true` cancels `merge_group` runs whose merge-queue
branch (`gh-readonly-queue/...`) no longer exists: the queue entry merged or
left the queue, so the run's verdict is moot. The ref is read with
`compare_auth` when configured; only a 404 counts as gone, and any other
answer keeps the run. Running ones are cancelled only with `cancel_running`.
A workflow's own self-cancel step can't do this for jobs that never get a
runner, and those jobs are older than main's newest work, so GitHub hands
them main's runners first (`dead_merge_group` in the pass report).

The pull request's current head comes from the run's own `pull_requests`
entry, which GitHub fills at read time with the open pull requests whose head
branch matches. The janitor reads the pulls API only when that entry carries no
head, or is empty (below).

A `pull_request` run whose head repository is the repository itself and which
names no open pull request belongs to a pull request that was closed or merged
(mono merges most pull requests within seconds of opening, so every review run
of such a pull request queues forever), or to one that moved to another head.
The janitor reads the branch's pull requests (`GET /pulls?head=owner:branch`,
once per branch per pass, with `compare_auth` when configured) and cancels the
run when the branch's pull request is open at another head (`superseded`), or
when its newest pull request closed *after* the run was created (`closed_pr`).
A run created at or after the close is the `closed` event's own handler
(teardown, cleanup) and is kept, so no workflow list is needed. A refused or
failed read (the janitor's own token lacks `pull_requests: read`: the runner
App has `actions` only) is logged with the remedy, counted once per pass in
`errors`, and keeps every run of the repository that pass. A fresh read must
still show no pull request before the cancel.

Two more lists, both empty by default, cover runs the branch lookup cannot
reach:

* `closed_pr_workflows`: workflow file paths (`.github/workflows/ci.yml`) or
  names. A queued `pull_request` run of one of them (a running one too with
  `cancel_running`) that names no open pull request is cancelled without
  reading the pulls API. Keep it for the workflows that matter most when the
  read credential is missing; do not list a workflow that runs on the `closed`
  event (teardown, cleanup): its runs look the same.
* `superseded_push_workflows`: workflow paths or names whose push runs the
  rule below may supersede; empty means every workflow. List the CI verdict
  workflow (`.github/workflows/platform-ci.yml`) and nothing that delivers:
  Publish Images and the promotion workflows run one concurrency group per
  commit, supersede themselves at job start and re-dispatch what they lost at
  the end of the run, so cancelling one of their red runs loses that catch-up
  (2026-11-09: platform-api went unpublished for thirteen hours).
* `superseded_push_branches`: branch names, for example `["main"]`. A queued
  `push` run on one of them is cancelled when a newer queued, running or
  pending run of the same workflow on the same branch is on another commit
  (a run waiting for its concurrency group is `pending`, so the janitor lists
  that status too; otherwise the newest tip is invisible to it). A started push run
  is never cancelled, red or green, whatever `cancel_running` says
  (`started_push`): it is the batch verdict for every push since the previous
  completed run, and only a finished run names every failure on the branch.
  GitHub reports a run as `queued` while any of its jobs waits for a runner,
  so the janitor reads the run's jobs: one job running or concluded means
  started, even when no job is running at that moment (on a starved fleet the
  scope job finishes and every other job waits). Until 2026-12-07 a red
  started run was cancelled at its first failure; that day no main
  platform-ci run finished, so red main could be neither proven nor bisected.
* `superseded_unstarted_workflows`: delivery workflows (Publish Images), by
  path or name. Their push runs on `superseded_push_branches` are cancelled
  when a newer run of the same workflow is queued, running or pending, but
  only while none of their jobs has started. The newest run is never
  cancelled, a run with a started job is never cancelled, and
  `workflow_dispatch` runs are never candidates. Until the newest run is
  running, the oldest unstarted one is kept too: it is next in line for a
  runner, and nothing replaces it, so steady merges cannot starve delivery. List a workflow only when
  its newest run publishes what an older one would (publish.yml selects every
  image whose closure key has no published image, whichever commit changed
  it).
* `superseded_unstarted_light_jobs`: per listed workflow, the jobs that do not
  count as started (a parenthesized suffix also matches). For publish.yml
  these are `changes` and `ui-api-readiness`: they decide what to publish, get a light
  runner within seconds of every push and publish nothing. Without the list
  every Publish Images run counts as started as soon as `changes` ends, and
  a backlog of runs whose publish jobs wait for a runner is never superseded.
  A job that is not listed protects its run once it starts.
* `superseded_unstarted_force_cancel_after_mins`: a delivery run the janitor
  cancelled that GitHub still lists this many minutes later, with no counted
  job started, is force-cancelled (`force_cancelled`). Unset: never.
* `repos`: the repositories a pass covers, a subset of the queen's `repos`.
  Default: all of them. Set it when the queen also watches repositories only to
  serve their alias lanes (for example a deploy repository): `dedupe_same_sha`
  treats `workflow_run` runs of one workflow on one commit as duplicates, which
  would cancel audit records there.

`superseded_promotions` thins promotion workflows whose runs are
`repository_dispatch` runs named `Promote runtime images sha-<sha>
services=<a,b> ... source-event=<event>`. It is independent of `repos` and of
the rules above: each block names one repository and one workflow file, and
only runs of that workflow are read or cancelled. Example for dx-corp/k8s:

```toml
[[supersede_janitor.superseded_promotions]]
repo = "dx-corp/k8s"
workflow = ".github/workflows/promote-runtime-images.yml"
source_repos = { platform_runtime_images_published = "dx-corp/mono" }
dry_run = true
```

The ancestry compare needs `contents: read` on each source repository. If the
janitor's token lacks it (the runner App has `actions` only; GitHub answers
403 and every run stays unproven), set `supersede_janitor.compare_auth` to an
App that can read contents and pull requests, in the same shape as
`mirror_auth`: `{"app_id": "...", "private_key_path": "...", "repositories":
["mono"]}`. Its tokens are down-scoped to `contents: read` and `pull_requests:
read` on those repositories, and the same credential serves the pull-request
lookups above, so list every repository the janitor passes over as well as
every source repository. A refused compare is counted once per pass; the
remaining runs of that pass are kept unproven without further reads.

Every `sweep_secs` (default 300) the janitor lists the workflow's unfinished
runs and its successful ones, and cancels:

* a pending run whose `apply_job` (default `apply-platform-production`) never
  ran, when a newer run covering all of its services for the same
  `source-event` has started or succeeded (`promotion_superseded`). A newer
  run that has not started does not count, so a cohort is never pushed to the
  back of the runner queue by its own successors;
* a run older than `stale_after_hours` (default 6) in any unfinished state,
  when a newer covering run has succeeded (`promotion_stale`). This covers a
  run that applied long ago and still waits on, or holds a runner for,
  verification of a revision production no longer runs;
* a queued run with no job records older than `ghost_after_hours` (default
  24), whatever its name (`promotion_ghost`).

The newer run's sha must be the same as, or ahead of, the older run's in the
`source_repos` repository for the event; an event without an entry is never
cancelled (`promotion_unprovable`), and a failed compare keeps the run. No run
is touched while one of its `mutation_jobs` (default apply and
`rollback-verified-bad`) is in progress. A run the janitor cancelled that is
still unfinished `force_cancel_after_mins` (default 10) later is
force-cancelled (`force_cancelled`), which ends runs a runner never released.
Each block has its own `dry_run`, default true, so a new block only logs
what it would cancel (`would_cancel`) while the janitor's other rules stay
live; set it to false after reading the log. The janitor's own `dry_run` and
`max_cancels_per_pass` apply as well. The App needs
Contents: read on each `source_repos` repository for the compare.

#### Conflicting pull requests (`conflicting_pr_workflows`)

A pull request that conflicts with main cannot land at its current head, yet its
queued jobs take a runner from one that can. For the listed workflows (paths or
names) the janitor *parks* such a run: it records the run in the queen's
`parked_runs` table, then cancels it. A run is parked only when it is a queued
or running `pull_request` run from the repository itself, not on a `mergify/`
branch, none of its jobs is running, and a pull request read in that pass is
open at the run's head with `mergeable: false` and `mergeable_state: dirty`.
While GitHub answers `mergeable: null` the run is kept. At most ten runs are
parked in a pass.

Each pass then reads the pull request of every parked run:

* closed, or at another head: the row is dropped. A push or a reopen starts its
  own runs.
* mergeable again at the same head, because main moved: the queen calls
  `POST /repos/{repo}/actions/runs/{run}/rerun-failed-jobs`, which re-runs the
  cancelled and failed jobs and keeps the passed ones, then drops the row.
* anything else, a refused re-run included: the row stays for the next pass.

Rows are resumed even after the list is emptied. `/status` `janitor.conflicts`
(last pass) and `janitor.conflicts_total` count `parked`, `resumed`, `dropped`,
`waiting`, `would_park` (in `dry_run`) and `errors`.

A run with a failed job is not treated this way: a red job does not mean the
required check failed (`merge-gate` passes on failures main already has), its
other jobs report what else is wrong, and re-running the one failed job by hand
would not bring cancelled siblings back.

When the janitor is enabled, `GET /status` has a `janitor` object:

* `since`: unix time the queen started; `total` counts from here.
* `last_pass_at`: unix time of the last pass.
* `passes`: passes since `since`.
* `last`: what the last pass alone found. A run that stays queued is found
  again by every pass, so `last` is the current state.
* `total`: `last` summed over every pass. Because a run that stays queued or
  running is counted again on each pass, `duplicates`, `raced`,
  `uncancellable` and `errors` grow with time even when nothing changes; read
  `last` to judge the present and the rate of `total` to judge a trend.

| Counter | Meaning |
| --- | --- |
| `considered` | `pull_request` runs examined: queued ones, plus running ones with `cancel_running`, that name exactly one pull request or (with `closed_pr_workflows`) none. |
| `superseded` | Of those, runs whose head is no longer the pull request's head. |
| `closed_pr` | Runs of `closed_pr_workflows` whose pull request is closed or merged. |
| `superseded_push` | Queued push runs on `superseded_push_branches` with a newer run of the same workflow. |
| `cancelled` | Queued runs cancelled for any of the three reasons above. |
| `cancelled_running` | Running runs cancelled as superseded or closed-PR (`cancel_running`). |
| `duplicates` | Runs beyond the one kept in a same-workflow, same-commit group (`dedupe_same_sha`), queued or running. Running duplicates are never cancelled, so they are counted again on every pass while they run. |
| `dedup_cancelled` | Queued duplicates cancelled. |
| `would_cancel` | Runs `dry_run` would have cancelled, of any kind. |
| `deferred` | Runs left for a later pass by `max_cancels_per_pass`. |
| `started_push` | Superseded push runs kept because one of their jobs was running. |
| `raced` | Runs whose status, head or pull request changed between the listing and the re-read just before the cancel; left alone. |
| `uncancellable` | Runs whose cancel GitHub answered with 409. Runs stuck in `queued` for days (for example `workflow_run` runs GitHub never started) answer 409 on every pass and are counted each time. |
| `errors` | Failed GitHub calls: a run listing for a repository, a pulls API read, a run re-read or a cancel. Each is logged as a `janitor:` warning in the queen journal. |
| `promotion_considered` | Runs of `superseded_promotions` workflows examined (pending ones, stale ones, and nameless queued ones past the ghost age). |
| `promotion_superseded` | Pending promotion runs a newer started or successful run supersedes. |
| `promotion_stale` | Promotion runs past `stale_after_hours` a newer successful run supersedes. |
| `promotion_ghost` | Nameless queued promotion runs with no jobs past `ghost_after_hours`. |
| `promotion_cancelled` | Promotion runs cancelled for any of the three reasons above. |
| `promotion_unprovable` | Superseded promotion runs kept because their event has no `source_repos` entry. |
| `force_cancelled` | Runs the janitor cancelled that were still unfinished after `force_cancel_after_mins` and were force-cancelled. |

`GET /metrics` has `borg_janitor_<counter>_total` for each counter, summed over
passes since the queen started.

The GitHub App needs organization self-hosted runners: read and write, plus
read access to Actions on the listed repositories. For a production Queen,
prefer `github.private_key_secret` with a Google Secret Manager resource name
such as `projects/PROJECT_ID/secrets/SECRET_ID/versions/latest`. Regional
resource names use the location-scoped Secret Manager endpoint. The service
account needs the `cloud-platform` OAuth scope and
`roles/secretmanager.secretAccessor` on that secret only. Use
`BORG_GCS_CREDENTIALS_PATH` or `leadership.credentials_path` for a service
account key file, or set `BORG_GCS_USE_METADATA=1` on a GCE VM with the
required scope. Once `private_key_secret` is set, access or decoding failures
stop Queen startup; no file or environment fallback is attempted. Local
installations may continue to use `private_key_path` or
`BORG_APP_PRIVATE_KEY`. The queen speaks plain HTTP; bind it to a private
interface or put a TLS terminator in front.

| Endpoint | Purpose |
| --- | --- |
| `GET /status` | Per-class demand, slots and leases; drones and heartbeat age; oldest queued age per label; `reserved_for`. |
| `GET /metrics` | The same numbers in Prometheus text format. |
| `POST /v1/heartbeat` | Drone API. Reports capacity; returns new leases until their JIT config is acknowledged. |
| `POST /v1/leases/{id}/result` | Drone API. Reports a lease's exit code, duration and peak RSS. |

Manage drones with `borg queen drone list` and `borg queen drone remove <name>`
(which revokes the token). `borg queen enroll` prints only the token to stdout.

Drone requests carry `Authorization: Bearer <token>`. The queen stores only
the SHA-256 of each token.

### Cloud burst drones

A burst drone is a short-lived cloud VM that joins the fleet to drain a queue
and then deletes itself. Two things decide whether it is cheap and safe: how
its traffic leaves the cloud network, and how it reaches the queen.

A burst image must carry the same tools as the on-prem runners (`gh`, `node`
and the rest of the `required_tools` list). The `tools` check is how the queen
refuses a drone whose image does not.

**Egress: a public IP per VM, no NAT gateway.** Give each VM its own
ephemeral external IPv4 address. Traffic to GitHub, crate registries and
container registries then leaves the VM directly. Do not put burst drones
behind a managed NAT gateway (for example GCP Cloud NAT): the gateway bills
per gateway-hour and per gigabyte processed, on top of normal egress, and a
CI fleet pulls tens of gigabytes per host per day. Inbound transfer into the
cloud is free; you pay normal egress only for what the job uploads
(artifacts, caches, images).

**Reaching the queen: Tailscale, not NAT.** The queen usually lives on a
private network behind a home or office router. The burst drone joins the
tailnet and reaches the queen over it, so the router needs no port forward
and the cloud side needs no VPN gateway. Tailscale does not change how
traffic to the internet is billed; the public IP above is what avoids NAT
charges. Tailscale only carries the drone-to-queen connection.

**Containment.** Burst drones run pull-request code, so treat them as
untrusted:

- Join with an ephemeral, pre-approved, tagged auth key (for example
  `tag:borg-drone`). In the tailnet policy, allow that tag to reach only the
  queen's port. Nothing else on the tailnet should be reachable from it.
- Create the VM without cloud credentials: no service account and no API
  scopes, so a job cannot read the metadata server for a cloud token.
- Put the VM on a dedicated network with no inbound firewall rules. Manage it
  through the cloud's identity-aware tunnel or Tailscale SSH.
- Do not serve deploy-trust work (image publishing, promotion, anything that
  signs or holds production credentials) from a burst drone that also runs
  pull-request jobs.

**Lifetime.** Use STANDARD capacity with a hard maximum run duration and
delete-on-termination, so a forgotten drone costs at most one run duration.
Spot and preemptible VMs are banned (founder, 2026-11-18: they cost more in
egress than they saved); the queen rejects `burst.gce.spot: true`. Run burst
VMs in us-central1, the region of Artifact Registry, the sccache bucket and
GKE; the queen rejects zones outside it.

**One template.** Put all of the above in an instance template and name it in
`burst.gce.instance_template`. The queen creates every burst VM from it and
adds only the VM name, two labels and the bootstrap metadata, so a host
cannot drift from the template by way of the queen's config. Ours is the CI
host template in dx-corp/iac (`infrastructure/gcp/modules/ci-host`): STANDARD,
us-central1, one ephemeral external IPv4 and no NAT gateway, no ingress but
the identity-aware tunnel, a baked image, and owner, purpose and lane labels.

#### Additional estimated dollar ceilings

The `budget` block can also set **both**
`max_estimated_usd_per_day` and `max_estimated_usd_per_month`.
When present they are enforced *in addition to* the VM-hour caps:
both already-accrued VM time and the configured `reserve_hours` for
existing and prospective drones must fit under each dollar ceiling.
A crossed cap drains owned VMs and prevents new creation, preserving
running leases until they complete.

Dollar limits use `burst.hourly_cost_usd`, an **operator estimate**
that must be conservative enough to include the expected STANDARD compute,
boot disk, public IP and traffic overhead. Unlike cloud billing budgets,
the estimated ceiling **cannot guarantee a maximum invoice**: real prices
vary and network egress is workload-dependent. Live mode persists the VM
records in the queen's store (`burst_vms`), so the drone-hour and dollar
accounting survives a queen restart; a cloud billing budget on the project
is still the backstop.

If only one dollar limit is configured, or a value is nonfinite, zero,
negative, or the daily limit exceeds the monthly limit, config
validation fails. With neither limit configured, old VM-hour-only
behavior is preserved. The status `burst.budget` object and
`borg_burst_budget_estimated_usd{window="day|month"}` metric expose
these configured dollar estimates without credentials.

#### Temporary budget (`budget.temporary`)

Each founder-approved raise goes in `burst.budget.temporary`, never in the
base values. Raises expire independently, and every unexpired raise is
combined with the base by taking the highest value for each field:

```json
"budget": {
  "drone_hours_per_day": 192, "drone_hours_per_month": 5000, "reserve_hours": 2,
  "max_estimated_usd_per_day": 140, "max_estimated_usd_per_month": 3500,
  "temporary": [{
    "max_estimated_usd_per_day": 165, "drone_hours_per_day": 312, "max_drones": 13,
    "expires_at": "2026-12-08T07:30:00Z",
    "approved_by": "haasonsaas",
    "reason": "founder 2026-12-07: \"extend gcp cap to 200\", \"i just meant for one day\""
  }]
}
```

An entry can set `drone_hours_per_day`, `drone_hours_per_month`,
`max_estimated_usd_per_day`, `max_estimated_usd_per_month`, `reserve_hours`,
`max_drones` (the cap across all pools; each pool's own cap still binds) and
`pool_max_drones` (a map from pool name to its cap, 1 to 10, for example
`{"shared": 6, "light": 8}`; every name must be a configured pool). Each
entry needs its own `expires_at` (RFC 3339, like
`burst.allowance.expires_at`), `approved_by` and `reason`. An expired entry
stops applying on the next pass; nothing needs restarting or editing.
Control-API overrides of the drone-hour budgets still apply on top.

For overlapping approvals, put every entry in the same list. Entry order does
not matter:

```json
"budget": {
  "temporary": [{
    "max_estimated_usd_per_day": 300, "drone_hours_per_day": 360,
    "expires_at": "2027-01-01T08:00:00Z",
    "approved_by": "haasonsaas", "reason": "year-end raise"
  }, {
    "max_estimated_usd_per_day": 450, "drone_hours_per_day": 480,
    "expires_at": "2026-12-14T08:00:00Z",
    "approved_by": "haasonsaas", "reason": "one-day raise"
  }]
}
```

The one-day raise wins for the USD/day and drone-hours/day fields while both
entries are active. When it expires, the year-end raise remains; when that
expires, the base values apply. A legacy single-object `temporary` value is
still accepted as one raise. The older `temporary_overrides` field is also
accepted for existing configs, but new entries should use the `temporary`
list.

Config validation rejects any entry that sets no value, lacks `approved_by`,
`reason` or a parseable `expires_at`, has a nonpositive/nonfinite value, or
makes an effective budget invalid (day above month or one dollar limit
without the other). Each raise's `max_drones` and drone-hour values must stay
within `burst.ceilings`; if `ceilings` is omitted, the base values are the
limits. `max_drones` remains in 1 to 20. A unit test validates the committed
`config/borg/queen.json`, because a queen that fetches an invalid config keeps
its old one without a visible error. Expired entries remain valid and stop
applying without a cleanup edit.

While they apply, `/status` `burst.budget.temporary` shows every active raise
with its `expires_at`, `approved_by` and `reason`. `borg queen-ctl status`
prints one `budget: temporary until <expires_at>` line per active raise.

#### Pacing the day's dollars (`burst.pacing`)

The budget day is a UTC day, so it resets at 16:00 Pacific. Without pacing the
shared pools spend it first come, first served, and every shared drone drains at
once when the line is reached: on 2026-12-21 that was 15:15 UTC, 07:15 Pacific.

```json
"pacing": {"front_share": 0.9, "cover_hours": 4}
```

`front_share` of a shared pool's line is available from 00:00 UTC and the rest
is released evenly over the day. A drone is created only when the release at
`cover_hours` from now (or at the day's end, if sooner) covers what is spent
plus those hours of every running drone and the new one. As the line comes near,
the pool runs fewer drones for longer. What is not spent stays released, and all
of it is out by the end of the day.

- Pacing only holds back creates (pool outcome `paced`). It never drains a
  drone, and the caps above still decide when one must stop.
- Deploy-only pools are not paced; what they spend counts. A shared pool's own
  `reserve_usd_per_day` is already set aside for it, so creates that fit in it
  are not paced either.
- With pacing on, hours past midnight UTC are not held back from today's
  headroom, and a pool's `reserve_usd_per_day` holds no more than the pool at its
  `max_drones` could still spend before midnight. Otherwise the last hours'
  dollars would go unspent.

`src/burst/tests/replay.rs` replays the recorded demand of 2026-12-20 and
2026-12-21 with the committed config, with and without pacing. Print waits and
machines by hour with
`cargo test -p borg --lib burst::tests::replay -- --nocapture`.

#### Burst rule (`burst`)

With `reserve_deploy_slot: true`, other burst pools leave one global drone
slot and one drone's launch headroom in hours and estimated dollars for a
deploy-only pool. A deploy-only drone that already counts toward the global
cap occupies that reservation. Demand still controls when deploy starts.
Enabling the reservation on a full fleet does not interrupt running leases.

The `burst` block decides when the queen adds or removes burst drones. With
`dry_run` (the default) it only logs and simulates; with `dry_run: false` it
creates and deletes VMs (see "Live burst drones" below).

**No VM without a founder allowance.** Since 2026-11-21 (founder: "you also
need to stop them from getting auto-created") the queen creates nothing unless
the config file records an unexpired allowance:

```json
"allowance": {"approved_by": "haasonsaas", "approval": "<the founder's words or a link>",
              "expires_at": "2026-11-22T03:00:00Z"}
```

Without one, or once `expires_at` has passed, burst behaves as disabled: it
drains and deletes only the drones it made and creates none. `/status`
`burst.outcome` is `no_allowance` with the reason, and each refused create is
logged as a warning while demand holds. The create site checks again before a
VM can exist. `borg queen-ctl burst` can change `enabled` but cannot set an
allowance. Model: `docs/formal/burst_allowance`.

Each pass it:

- weighs the unmet jobs borg must place in `scale_up.classes` (`main` and `pr`
  weights; deploy jobs never count for the single pool, because its drones
  have shared trust; see **Pools** below),
  ignoring a class with more than `max_free_slots` free slots;
- would create `step` drones, or one per ten times `min_weighted_unmet` of
  weight when that is more, once that weight stays at or above
  `min_weighted_unmet` for `sustained_secs`. A create does not restart the
  window, so while demand holds the next pass after the new drones enroll
  may create more. Nothing is created while a drone is still
  provisioning, `max_drones` is reached (drones made by hand with the burst
  prefix count), or the day or month drone-hour budget lacks `reserve_hours`
  of headroom for every live drone plus the new one;
- would drain a drone idle for `idle_secs`, near its maximum run time
  (`retire_margin_secs`) or once a budget is spent, and delete it on a later
  pass only when it holds no lease. A drone near its maximum run time no
  longer counts toward `max_drones`: while demand holds, its replacement is
  created in the pass that drains it, so for up to `retire_margin_secs` there
  is one drone more than `max_drones`. The old drone takes no new lease and
  still counts toward the drone-hour budgets and their headroom.

What it would do is logged as `burst_would_create`, `burst_would_drain`,
`burst_would_undrain` and `burst_would_delete` health events under the drone
name `burst`. `/status` `burst` shows the demand weight, the outcome of the
last pass (`no_demand`, `sustaining`, `provisioning`, `at_max_drones`,
`no_headroom`, `paced`, `over_budget` or `create`) with a count per outcome since the
queen started, simulated spend in drone-hours and dollars, and the simulated
VMs. Metrics: `borg_burst_dry_run`, `borg_burst_drones{kind}`,
`borg_burst_drone_hours{window}`, `borg_burst_budget_drone_hours{window}`,
`borg_burst_weighted_unmet`, `borg_burst_demand_holds`,
`borg_burst_passes{outcome}`.

**Pools.** `burst.pools` declares several kinds of burst drone. Without it,
the top-level `drone_prefix`, `hourly_cost_usd`, `scale_up`, `gce.vm_prefix`,
`gce.instance_template` and `gce.machine_type` make one pool, `default`, with
shared trust, exactly as before. With it, those keys move into each pool
(setting them at the top is rejected):

```json
"pools": [
  {"name": "shared", "vm_prefix": "borg-burst-", "drone_prefix": "gcp-burst-",
   "instance_template": "projects/<project>/global/instanceTemplates/borg-shared-v1",
   "machine_type": "n2d-standard-16", "max_drones": 4, "hourly_cost_usd": 0.9,
   "trust": "shared", "drone_max_vcpu": 14, "drone_max_mem_mib": 57344,
   "scale_up": {"classes": ["heavy", "medium"], "weights": {"main": 3, "pr": 1},
                "min_weighted_unmet": 6, "sustained_secs": 600}},
  {"name": "deploy", "vm_prefix": "borg-deploy-", "drone_prefix": "gcp-deploy-",
   "instance_template": "projects/<project>/global/instanceTemplates/borg-deploy-v1",
   "machine_type": "n2d-standard-16", "max_drones": 2, "hourly_cost_usd": 0.9,
   "trust": "deploy-only", "extra_labels": ["gcp-usc1"],
   "scale_up": {"classes": ["light", "medium", "heavy"],
                "weights": {"deploy": 3, "main": 0, "pr": 0},
                "min_weighted_unmet": 3, "sustained_secs": 300}}
]
```

- `trust` is what the VM's drone enrolls with (`borg drone install --trust`):
  `shared`, `deploy`, `deploy-only` or `pr-only`. A scope the trust cannot take
  must weigh 0, so a shared or pr-only pool never counts deploy jobs.
- Each class and scope with a nonzero weight belongs to one pool at most, so
  two pools never create drones for the same jobs. Names, `drone_prefix` and
  `vm_prefix` are unique and never nest (`gcp-burst-` beside
  `gcp-burst-light-` is rejected), and every `drone_prefix` must be covered by
  `drone_expiry.burst_prefixes`.
- `zones` (default `gce.zones`), `drone_max_vcpu` and `drone_max_mem_mib`
  (default the `gce` values) are optional; zones and regional templates must be
  us-central1, and Spot stays rejected.
- `extra_labels` are runner labels the pool's drones enroll with
  (`--extra-label`). A queued job asking for one is pinned (`queen/pinned.rs`)
  even before such a drone runs, so no runner is minted for it on a drone
  without the label, and its unmet demand counts for the pool whose labels
  cover it, within that pool's classes and weights, and for no other pool. A
  job asks for it with `runs-on: [<class label or alias>, gcp-usc1]`.
- Each pool plans on its own: its demand, its live VMs (by prefix), its own
  `max_drones`, idle drain and retirement, and its own zone cooldowns. The
  top-level `max_drones`, budgets, ceilings and allowance are shared:
  the top-level `max_drones` caps all pools together, and dollars are each VM's
  hours at its own pool's `hourly_cost_usd`. Pools create in config order, so
  an earlier pool takes budget headroom first.
- Every VM carries the label `borg-burst-pool=<name>` beside `borg-burst` and
  `borg-drone`.

`gce.zone_policy` chooses the zone of a new VM: `spread` (the default) takes
the zone with the fewest of the pool's live VMs; `ordered` takes the first
listed zone that is not cooling down after a failed create, so with
`["us-central1-a", "us-central1-b"]` every VM goes to -a and -b is used only
after a stockout in -a.

`/status` `burst.pools` lists each pool's trust, machine type, caps, demand,
drone counts and outcome; the top-level `burst.outcome` is the single pool's,
or with several `create` when any pool creates. Metrics per pool:
`borg_burst_pool_drones{pool,kind}`, `borg_burst_pool_max_drones{pool}`,
`borg_burst_pool_weighted_unmet{pool}`, `borg_burst_pool_demand_holds{pool}`
and `borg_burst_pool_outcome{pool,outcome}`; the existing `borg_burst_*`
metrics are totals across pools.

Simulated drones enroll 12 minutes after creation and never take a job, so
while demand lasts, dry-run spend is the most the rule would allow, not what
real drones would cost. The simulation is in memory: a queen restart forgets it.

#### Live burst drones (`dry_run: false`)

Live, every action is carried out and logged as `burst_create`,
`burst_drain`, `burst_undrain`, `burst_scrub` and `burst_delete` (or
`<action>_failed` with the error; a failed action is retried next pass, and a
zone whose create failed is avoided for 15 minutes while another is open).
The queen needs, under `burst.gce`:

- `instance_template`: the instance template every burst VM is created from,
  as `projects/<project>/global/instanceTemplates/<name>` (the full URL and a
  us-central1 regional template are accepted too). The template decides the
  host: provisioning model, machine type, image, disk, network, address,
  identity and labels. The queen reads it, then creates the VM with
  `sourceInstanceTemplate` and sends only the VM name, the template's labels
  plus `borg-burst` and `borg-drone`, and the template's metadata plus the
  bootstrap script and its two secrets. Before it enrolls a drone the queen
  checks that the template is STANDARD, deletes the VM on termination, and
  has a `maxRunDuration` equal to `max_run_secs`: the queen retires drones,
  counts drone hours and stops tracking a VM by `max_run_secs`, so a template
  that deletes sooner would cut jobs off and one that deletes later would
  leave a VM nobody counts. A template that differs is refused
  (`burst_create_failed`). `network`, `subnet`, `machine_type`,
  `boot_disk_gb`, `boot_disk_type`, `image_family` and `image_project` are
  still parsed, so older configs load, but nothing reads them. Without a
  template the queen creates nothing: a config with burst enabled and
  `dry_run: false` fails validation, and burst enabled later through the
  control API logs `burst_create_failed` instead of building a host itself.
  Ours is the CI host template in dx-corp/iac
  (`infrastructure/gcp/modules/ci-host`, `kind = "template"`).
- `credentials_path`: a service-account key file (JSON). The account needs
  only `compute.instances.{create,get,list,delete,setMetadata,setLabels}`,
  `compute.instanceTemplates.{get,useReadOnly}`,
  `compute.disks.create`, `compute.subnetworks.{use,useExternalIp}`,
  `compute.images.useReadOnly`, `compute.zones.get` and
  `compute.zoneOperations.get` in the project (a custom role), plus
  `iam.serviceAccounts.actAs` on the one account the template attaches, if
  it attaches one. The queen signs a JWT with it and calls the Compute API
  directly; no `gcloud` on the queen.
- `queen_url`: where drones reach this queen over the tailnet: the
  queen's `https://` MagicDNS name.
- `queen_urls`: optional complete ordered list installed in burst drones;
  when absent, drones use `queen_url`. The first configured list entry is the
  initial heartbeat endpoint and later entries are tried after the drone's
  `heartbeat_failures` threshold. `queen_url` remains the bootstrap download
  source.
- `tailscale_oauth_path`: a JSON file, `{"client_id", "client_secret"}`, owned
  by `borg` with mode 0600: the tailnet OAuth client (Secret Manager
  `tailscale-operator-client-id` and `-secret`). For each burst VM the queen
  mints a single-use, pre-authorized, one-hour, non-ephemeral key for
  `tailscale_tag` (default `tag:borg-drone`), puts it in that VM's metadata,
  and removes it once the drone heartbeats. No reusable key is ever put in
  metadata; an old `tailscale_authkey_path` is accepted and ignored. When the
  queen deletes a burst VM it also deletes the tailnet device of that name.
  The file is read on every create, so rotating it needs no restart.
- `toolchain_script_path`: the iac `install-owned-runner-toolchain.sh`. The
  queen serves it at `GET /bootstrap/toolchain.sh`, and its own executable at
  `GET /bootstrap/borg`, so every burst drone runs the queen's build. Build
  the queen on the lowest glibc the drone image has (CT 153, glibc 2.35, for
  Ubuntu 22.04 drones).
- `drone_max_vcpu` / `drone_max_mem_mib`: the owner caps passed to
  `borg drone install` (defaults fit c2d-highcpu-56; raise the memory cap
  for c2d-standard-56).

Create: the queen enrolls `gcp-burst-q<minute>` itself (one-time token), then
inserts `borg-burst-q<minute>` with the STANDARD, 12-hour delete-on-termination,
no-service-account shape documented above and three metadata items: the
rendered `startup-script`, `borg-ts-authkey` and `borg-enroll-token`. The
startup script joins the tailnet, fetches the binary and toolchain script
from the queen, runs `borg drone install --trust shared`, and shreds both
secrets. Once the drone heartbeats, the queen removes the two secret items
from the instance metadata (`burst_scrub`); until then they are readable on
the VM, which runs no job before it enrolls. The enrollment token is single
use. A VM that never heartbeats within `provision_grace_secs` is deleted
with its enrollment; read its serial console
(`gcloud compute instances get-serial-port-output borg-burst-...`) for the
`borg-burst:` lines. `borg-burst: toolchain ok (rc=1)` is the expected
`runner` sudo self-check; `toolchain FAILED` is followed by the tail of
`/var/log/borg-toolchain.log`.

The VM record is written as soon as the insert is accepted, before the
queen waits on the create operation. A wait that fails for any reason other
than a failed operation keeps the record and the enrollment (`burst_create`
with `create not confirmed`); only a failed operation (stockout, quota) is
`burst_create_failed`, which undoes the enrollment. Every live pass also
lists the project's VMs labeled `borg-burst=queen` (`instances.aggregatedList`,
so `compute.instances.list`): a VM with no record is recorded, so it counts
toward `max_drones`. If its drone is enrolled it is adopted; if not, it can
never serve and is deleted at once (`burst_delete`, `orphan ...`), with a
failed delete retried each pass. A failed listing is `burst_discover_failed`
and changes nothing else.

Drain quarantines the drone (`manual_quarantine`, reason `burst: idle`,
`burst: budget spent` or `burst: near its maximum run time`); undrain
releases it. Delete removes the VM (a 404 counts as done: a VM past its
maximum run time deletes itself) and then the drone record, so `drone_expiry` is not needed for
managed drones.

Turning it on: roll the binary and config together (the old binary rejects
the new keys), with the four files above in place. Confirm with
`/status` `burst.dry_run == false`, a `burst_create` health event when
demand holds, the VM in `gcloud compute instances list`, the drone appearing
in `/status` `drones` within about 12 minutes, then `burst_scrub`. The
metric `borg_burst_dry_run` reads 0.

#### Burst control API (`control`)

Operators and agents change burst at runtime through an authenticated API
instead of editing the queen config. Configure it with:

```json
"control": {"token_path": "/etc/borg/control.token"},
"burst": {"ceilings": {"max_drones": 5, "drone_hours_per_day": 48, "drone_hours_per_month": 300}, ...}
```

The token file holds one line of at least 32 characters, is owned by the
queen's user and mode 0600 (the queen refuses to start otherwise); make one
with `printf 'borg_%s\n' "$(openssl rand -hex 32)"`. `ceilings` bound what the
API may set; without them the configured values are the ceilings, so the API
can only lower `max_drones` and the budgets or restore them.

- `GET /v1/control/burst`: capacity per class, the last burst pass (outcome,
  drones, spend against budget) and, under `burst_control`, each of
  `enabled`, `max_drones`, `drone_hours_per_day` and `drone_hours_per_month`
  with its effective `value`, `source` (`config` or `override`), configured
  value, ceiling, and who set the override, when and why.
- `POST /v1/control/burst` with `{"actor", "reason", "enabled"?,
  "max_drones"?, "drone_hours_per_day"?, "drone_hours_per_month"?,
  "clear"?: [knob...]}`. `actor` and `reason` are required. A value above its
  ceiling, a day budget above the month budget or an unknown field is
  refused (400) and leaves nothing behind. Setting a value equal to the
  current one is accepted and audited; it pins the value as an override.
  `clear` drops overrides so the configured value applies again.
- `GET /v1/control/audit?limit=N`: every write, newest first, with actor,
  reason, key, and the old and new effective values with their sources.

All three need `Authorization: Bearer <token>` (401 otherwise) and answer 404
when `control` is not configured. Overrides and the audit log live in the
queen's SQLite store (`control_overrides`, `control_audit`), so they survive
a restart. An override beats the config, so editing `burst.enabled` in the
config does not change a value an override holds; `/status` `burst_control`
shows which one applies. The burst rule reads the overrides every pass, so a
write applies at the next pass (`poll_interval_secs`).

#### Enrollment circuit breaker

Each burst pool has its own enrollment breaker. After
`burst.breaker_failures` consecutive VMs (default 2) miss their first heartbeat
and are deleted, launches pause for that pool. After `burst.breaker_retry_secs`
(default 3600), one VM in the pool may probe if there is demand, budget, and
no VM still provisioning in that pool. The first heartbeat closes the breaker
and resets the count. A failed probe restarts the wait. The state survives a
Queen restart. Upgrading from a stored global breaker preserves its state for
each configured pool until that pool progresses.

Read `/status` at `burst_breaker.pools` for each pool's failures, reason and
`next_probe_at`. The same view appears in `borg queen-ctl status` and the
placement diagnostics. `burst.never_enrolled` and the never-enrolled metric
retain the last allowlisted bootstrap stage for 24 hours after deletion.
The Queen's GCP role needs `compute.instances.getSerialPortOutput` on its
burst VMs for that capture. For a VM that still exists, inspect
`gcloud compute instances get-serial-port-output <vm> --zone <zone> --project <project> | grep borg-burst`.
If a repaired pool needs an immediate retry, the existing audited
`borg queen-ctl burst reset-breaker --reason "..."` resets all pools.

Turning burst off creates nothing more; the drones the queen made are drained
(`burst: burst disabled`) and deleted once they hold no lease, and the pass
outcome is `disabled`. The same applies when the config sets
`enabled: false`. Metric: `borg_burst_enabled`.

The CLI wraps the API:

```sh
borg queen-ctl status
borg queen-ctl burst off --reason "GCP spend review"
borg queen-ctl burst on --reason "heavy CI starving"
borg queen-ctl burst set --max-drones 2 --drone-hours-per-day 24 --reason "..."
borg queen-ctl burst clear max-drones --reason "back to config"
borg queen-ctl audit --limit 20
```

On the queen host it reads the URL (`listen`) and `control.token_path` from
`/etc/borg/queen.json`; elsewhere give `--queen <url>` (or `BORG_QUEEN`) and
`--token-file` (or `BORG_CONTROL_TOKEN_FILE`, or the token in
`BORG_CONTROL_TOKEN`). The actor defaults to `$USER@<hostname>`; set
`--actor` (or `BORG_ACTOR`) to name an agent or a person. `--json` prints the
raw response. When a follower redirects to a different Queen, configure that
endpoint with `--queen-url` or `BORG_QUEEN_URLS`; bearer credentials are not sent
to other redirect targets.

### Deploy-trust drone

Deploy-scope jobs (labels ending `-deploy`) run only on a drone whose trust is
`deploy` or `deploy-only`. Without one they queue indefinitely
(`queued_deploy` in `/status`). A deploy-only drone is a separate, on-demand
VM that never takes pull-request or main work. Do not reuse a burst drone.

Create the VM. Standard provisioning, no max run duration, no service account,
the same dedicated network, and an ephemeral external IP:

```sh
gcloud compute networks subnets create borg-burst-usc1 --network=borg-burst \
  --region=us-central1 --range=192.0.2.0/24   # replace with your private subnet range
gcloud compute instances create borg-deploy-1 --zone=us-central1-c \
  --machine-type=n2d-standard-8 --provisioning-model=STANDARD \
  --no-service-account --no-scopes \
  --network=borg-burst --subnet=borg-burst-usc1 \
  --image-family=ubuntu-2204-lts --image-project=ubuntu-os-cloud \
  --boot-disk-size=200GB --boot-disk-type=pd-balanced
```

Use Ubuntu 22.04: iac `scripts/install-owned-runner-toolchain.sh` refuses
24.04. Zones can be out of capacity (`stockout`); try another zone in the
region. Reach the VM with `gcloud compute ssh --tunnel-through-iap`.

Install the toolchain and arm64 emulation:

```sh
sudo useradd -m -s /bin/bash runner          # the script checks as this user
sudo apt-get install -y shellcheck qemu-user-static binfmt-support
sudo bash install-owned-runner-toolchain.sh  # docker, gh, node 22, rust, kani
sudo docker run --rm --platform linux/arm64 alpine uname -m   # aarch64
```

The script ends with `sudo: a password is required` from its
`sudo -n true` check on the `runner` user. Every tool check before it has
passed; the failure is expected and the user stays without sudo.

Join the tailnet with an ephemeral, pre-approved auth key tagged
`tag:borg-deploy` (its ACL reaches the queen on 443 only; mint it with the
Tailscale OAuth client in 1Password). Do not use `tag:borg-drone`, which is for
drones that run pull requests:

```sh
sudo tailscale up --auth-key=file:/tmp/ts.key --hostname=borg-deploy-1 \
  --advertise-tags=tag:borg-deploy
shred -u /tmp/ts.key
```

Leave MagicDNS on: the queen is addressed by name. The queen's
`tailscale serve` publishes its HTTPS URL on port 443, proxying the LAN
listener. Use that URL in place of `https://queen.example.test` below; the drone needs no
`--allow-insecure` and no `--ca-cert`.

Enroll and install. Use the queen's own binary on the VM; it is a glibc 2.35
build and runs on 22.04 and 24.04:

```sh
# on the Proxmox node hosting the queen container (CT 102)
pct exec 102 -- /usr/local/bin/borg queen enroll --config /etc/borg/queen.json borg-deploy-1 > drone.token
# copy the binary and token to the VM, then
sudo ./borg drone install --queen https://queen.example.test \
  --token-file ./drone.token --trust deploy-only --max-vcpu 8 --max-mem-mib 24576
shred -u drone.token
```

Check `/status`: `borg-deploy-1` is `fresh`, `accepting`, `trust:
deploy-only`, and `queued_deploy` falls as leases start. Neither the queen
config nor the queen binary changes.

Size a deploy drone so a light deploy job (iac `delivery`, a promotion
apply) fits beside a heavy one (`publish`, a service build): at least
heavy + light + `reserve_mem_mib` of memory (20480 + 2048 + 2048 MiB with the
live classes) and heavy + light vCPUs. Do not set `max_leases` to 1, and cap
heavy instead in `/etc/borg/drone.json` (`borg drone install` keeps the key):

```json
"max_leases": 5,
"max_class_leases": {"heavy": 1}
```

With the heavy cap the queen does not hold the drone for a second heavy job
it could never run at once, so light deploy work keeps the spare room while a
heavy one runs. On 2026-11-30 `borg-deploy-pve50` (Proxmox VM 250 on
hephaestus) ran with 24 GiB and `max_leases: 1` as the only deploy drone:
twelve light deploy jobs waited over an hour behind heavy publishes while
`/status` showed five free vCPUs. It now has 32 GiB, 8 vCPU, `max_leases` 5
and a heavy cap of 1.

#### Lending a deploy drone to main CI

Lent main leases are interruptible: deployment demand can cancel them even
when their CI workflow is healthy. Use `deploy-only` on deployment hosts when
main CI must finish without deployment preemption, and place main CI on shared
drones. This preserves deployment priority and standby capacity. The deployed
fleet policy is recorded in `dx-corp/iac`, stack `45-promotion-runner`.

A deploy drone that sits mostly idle can carry main-scope CI without delaying
deploys by combining three existing settings; nothing new is configured per
job:

1. `--trust deploy` instead of `deploy-only` on the drone (`borg drone
   install` is idempotent; rerun it with the new flag). The queen then places
   main demand there too; pull-request demand still never is.
2. [Standby runners](#standby-runners-and-deploy-fail-open) are the deploy
   floor: with `"standby": {"classes": ["medium", "heavy"], "per_drone": 1}`
   every deploy drone keeps one warm medium and one warm heavy runner that
   hold their room, so the first deploy job of each class starts at once and
   main CI can only use what is left.
3. [Preemption](#preemption) limited to deploy demand, `"preemption":
   {"after_secs": 600, "max_per_pass": 1, "min_victim_age_secs": 60,
   "for_scopes": ["deploy"]}`, cancels one main lease on the deploy drone when
   a further deploy job has waited ten minutes and the standby is taken; the
   cancelled job is re-run by the requeuer. Main demand itself still never
   preempts pull requests.

Deploy demand is placed before main in every pass, and the
[starvation guard](#starvation-guard) holds the drone for aged deploy demand
so no smaller main lease refills it. Keep one drone `deploy-only` if a
dedicated promotion box is wanted; lend the larger one.

### Starvation guard

When demand for a class has waited longer than `starvation_after_secs`, the
allocator places it first. If it still does not fit, it holds back the drone
that can free up soonest (fewest in-flight leases, ties by name) and grants no
smaller lease there until the starving lease fits. Held drones are listed in
`/status` under `reserved_for`.

### Room for larger work

Larger classes are placed first, but that alone does not keep a large drone
for them: once it is full, every lease that ends frees room too small for the
larger class, and smaller work refills it before it adds up to a larger slot.
While larger work of a scope waits (the runner queue's unmet demand counts for
work units too), smaller work of that scope or a later one:

- goes first to drones that cannot host the larger work (too small, the wrong
  trust, or the class blocked there), whatever their scores, and spills onto
  one that can only when no other drone has room (`/explain` reason
  `spares_larger`);
- is refused (`held_for_larger`) on as many of the drones that can host it as
  cover the waiting count, fewest in-flight leases first: as their smaller
  leases end the room is kept until it makes a larger slot. Room that could
  never become one, what is left beside the larger leases a drone runs, still
  takes smaller work.

Smaller work whose oldest job has waited 600 seconds is no longer refused
(it still prefers the drones larger work cannot use), so a small queue waits
at most that long. Trust rules are unchanged.

The exception is a drone whose whole budget holds only one lease of the larger
class (for example a 23 GiB VM and a 20 GiB heavy class). It gets that slot back
only by emptying, and a steady stream of small leases never lets it empty. Such
a drone stays held for waiting larger work however long the small work has
waited, and the aged small work goes to every other drone. Small work that fits
beside a running larger lease still runs there.

### Pull-request turns

Main demand is placed before pull-request demand, and the starvation guard
keeps that order. When every merge refills the main queue, a freed heavy or
medium slot always goes to main and pull requests wait for hours (measured
10/23: oldest heavy pull-request job 11.7 h, oldest main job 47 min, with 48
heavy main jobs queued against 4 heavy slots). On by default:

```json
"pr_fairness": { "after_secs": 900, "main_grants_between": 2 }
```

The queen counts, per class, the main grants since the class last granted a
pull request. Once that reaches `main_grants_between`, the next grant of the
class goes to pull-request demand that has waited `after_secs`, before main's
demand of that class; main takes every other grant of the pass, and deploy
demand is unaffected (deploy drones never take pull-request work). A turn is
one grant, is skipped on a `pr_blocked` drone, and resets the count only when a
pull-request grant is actually made. With the defaults pull requests get at
least one of every three grants of a class while they starve. `false` (or JSON
`null`) turns turns off; `after_secs` must be positive;
`main_grants_between: 0` gives pull requests a grant every pass. The count is
in queen memory and starts at zero after a restart.

### Preemption

Off unless the queen config has a `preemption` block:

```json
"preemption": { "after_secs": 600, "max_per_pass": 1, "min_victim_age_secs": 60 }
```

`after_secs` is how long the oldest queued job of a `(class, scope)` must have
waited, `max_per_pass` caps cancellations in one queen pass, and
`min_victim_age_secs` is how long a job must have been running before it can be
cancelled. All three must be greater than 0. `for_scopes` (default every
scope) lists the starving scopes that may preempt; `["deploy"]` lets deploy
demand reclaim a `deploy`-trust drone from main CI while main demand keeps
waiting for pull-request jobs instead of cancelling them. It must not be empty.

When demand the allocator could not place has waited `after_secs`, the queen
cancels one running lease whose scope ranks strictly below the starving
demand's scope (a `pr` lease for `main` demand; the order is the `Scope`
order). It only picks a lease whose drone could then take the starving demand:
the drone is accepting, its trust admits the starving scope (a shared drone's
`pr` lease is never cancelled for `deploy` demand, which could not run there),
and the room left once that lease's resources are freed holds the starving
class. It only picks a lease whose in-progress job GitHub reports on its
runner, since the job's start time sets its age. Among the
candidates it takes the lowest-priority scope, then the smallest class, then the
most recently started lease. A lease that is already being cancelled counts as
covering the starving demand, so one starving job cancels one lease, not one per
pass.

The queen stamps `preempted_at` on the lease, records the job (repo, run id,
job id) in the `preemptions` table, and returns the lease id in `cancel_leases`
on every heartbeat response to its drone until the lease ends. The drone sends
SIGINT to the runner's process group, which makes the Actions runner report the
job as cancelled to GitHub, waits `preempt_grace_secs` (drone config, default
30, must be greater than 0), then kills the group as it does at `max_job_secs`.
The result is reported with `preempted: true`, and the lease ends normally.
Drones that predate `cancel_leases` ignore it, so update drones before turning
preemption on.

`/status` lists the last 20 preemptions under `preemptions` (lease, drone,
class, victim `scope`, starving `for_scope`, repo, run, job, `at`,
`requeued_at`) and the all-time counts under `preemption_counts`. The metric
`borg_preemptions_total{from_scope,to_scope}` counts them by victim scope and
starving scope.

A preempted job is re-run automatically when both `preemption` and
`supersede_janitor` are configured. After each janitor pass the queen reads the
runs of preemptions with `requeued_at` unset and, once a run has completed,
calls `POST /repos/{repo}/actions/jobs/{job_id}/rerun` with the janitor's token
and sets `requeued_at`. It does at most `max_cancels_per_pass` reruns per pass,
marks rows older than 24 hours without re-running them, treats a 403, 404 or 409
answer as final, retries other errors on the next pass, and in the janitor's
`dry_run` only logs `would rerun`. `/status` shows the counters under `requeue`
and `/metrics` as `borg_requeue_<field>_total` (`checked`, `rerun`, `waiting`,
`stale`, `terminal`, `errors`).

### Host-lost jobs

A host that dies under a job (a stopped or reclaimed VM, memory exhaustion, a
lost network) takes its runner with it. GitHub ends the job minutes later as an
ordinary `failure` whose running step never concluded. The queen classifies
such a lease `host_lost`, distinct from a job failure, and re-runs the job once
through the jobs rerun API. It is on by default and applies to every workflow
whose jobs run on a lease, in every repository the queen serves. It uses the
janitor's credential when one is configured, else the queen's own App token,
which then needs Actions: write.

**Classification.** A lease is `host_lost` when it was running a job, ended
without a result from its drone, was not preempted, and its drone was not
heard: silent for more than `drone_stale_secs` when the lease ended, back from
such a silence that began under the lease, or removed as expired. The queen
classifies nothing while it could not have heard the drone: for
`drone_stale_secs` after it starts, and while no other drone has been heard in
that window. Each classification is a `host_lost` health event. The drone gets
no new lease for `suspect_cooldown_secs`, so the rerun lands elsewhere; a
result the drone reports later withdraws the record and ends the cool-down.

**Rerun.** After `backoff_secs` (doubling per earlier rerun of the run, up to
`max_backoff_secs`) and once the run has completed, the job is re-run when it
is still the newest attempt of that job, GitHub concluded it `failure`, and no
step of it concluded `failure` or `timed_out`. These are left alone and the
reason is recorded:

| Reason | Meaning |
| --- | --- |
| `job_failed` | A step failed or the job timed out: the job's own verdict. |
| `job_cancelled` | Cancelled by a person, a concurrency group or the supersede janitor. |
| `job_not_failed` | The job succeeded or was skipped. |
| `already_rerun` | A newer attempt of the job exists. |
| `head_changed` | A `pull_request` run with no open pull request at its commit. |
| `superseded` | A `push` run with a newer run of the same workflow on its branch. |
| `run_cap` | The run had `max_reruns_per_run_per_hour` reruns this hour. |
| `drone_reported` | The drone reported the lease's result after all. |
| `stale`, `unbound`, `gone`, `refused`, `rerun_off` | Older than `max_age_secs`; the queen never saw the job; GitHub no longer has it; GitHub answered 403, 404 or 409; reruns are off. |

`max_reruns_per_hour` bounds reruns across the fleet; past it they wait. It
never updates a branch and never re-runs a job that failed on its own.

```json
"host_lost": {
  "rerun": true,
  "dry_run": false,
  "interval_secs": 30,
  "backoff_secs": 60,
  "max_backoff_secs": 900,
  "max_reruns_per_run_per_hour": 2,
  "max_reruns_per_hour": 30,
  "suspect_cooldown_secs": 900,
  "max_age_secs": 21600
}
```

Every key is optional; the values shown are the defaults. `rerun: false` still
classifies, holds the drone and reports. `/status` shows the pass counters
under `host_lost`, `/metrics` as `borg_host_lost_<field>_total` (`checked`,
`rerun`, `would_rerun`, `waiting`, `skipped`, `errors`), and `borg report` the
per-drone counts and the newest records.

Jobs on runners the queen does not lease (static runners, other runner
systems) are outside this.

### Admission by CPU pressure

Slots count memory, vCPUs and leases, not CPU load, so several drones sharing
one saturated host can all show free slots. Optional and off unless the queen
config has an `admission` block:

```json
"admission": { "psi_soft_pm": 300, "psi_light_only_pm": 500, "psi_hard_pm": 600, "facts_max_age_secs": 180 }
```

Each drone reports Linux PSI `cpu some avg10` in permille on every heartbeat
(the higher of `/proc/pressure/cpu` and the cgroup file
`/sys/fs/cgroup/cpu.pressure`). The queen keeps the readings of the last
`facts_max_age_secs` per drone and admits on their mean, so the state answers
whether the host has been loaded for minutes, not whether a 10 s window caught
a reclaim scan, a container teardown or a git fetch (10/23: with one reading
per 300 s tick, `gha-heavy-pve50-1` changed state at nearly every tick and
showed `light_only` at 559 permille with no lease running). When the mean
of the last minute is lower, that one counts instead, so a drone opens again
about a minute after a burst ends and not only once the burst has left the
window. The result is the `cpu_psi_pm` in `/status` and the metric. It compares
with three thresholds:

| Pressure | State | New grants |
| --- | --- | --- |
| below `psi_soft_pm` | `open` | all |
| at or above `psi_soft_pm` | `pr_blocked` | no pull-request work |
| at or above `psi_light_only_pm` | `light_only` | no pull-request work and no main medium or heavy work; main light and deploy work still placed |
| at or above `psi_hard_pm` | `closed` | none |

`psi_light_only_pm` is optional and must lie between the other two. Without
it a drone goes from `pr_blocked` straight to `closed`. Leases already granted
are not touched. A reading older than `facts_max_age_secs`, or no reading at
all, puts no restriction on the drone. The starvation guard obeys the same
rule: a starving pull-request lease is not placed on a soft-blocked drone, and
a starving main heavy lease is not placed on a `light_only` drone. Requires
`0 < psi_soft_pm <= psi_hard_pm <= 1000` and a positive age.

**Hosts without PSI.** A kernel without PSI (or booted with `psi=0`) reports
no pressure. Such a drone would never be blocked, however loaded. The drone
therefore also reports `load_per_cpu_pm`, the 1-minute load average divided by
its usable CPUs in permille, and `cpu_busy_pm`, the share of CPUs busy since the
previous heartbeat from the root cgroup's `cpu.stat`. When PSI is missing the
queen estimates pressure as `(load - cpus) / load`, the share of runnable tasks
that wait for a CPU (load 93 on 16 CPUs gives 828 permille). The estimate is 0
when the load is at or below one task per CPU, or when `cpu_busy_pm` is under
900. In that case the CPUs have idle time, so the run queue is I/O wait or an
lxcfs-computed load average, not CPU contention. PSI always wins when present.

**A null `cpu_psi_pm` usually means an old drone binary.** Drones built before
CPU-pressure admission send no pressure at all, so `/status` shows
`cpu_psi_pm: null` and the drone is never blocked. Before trusting admission,
check that every drone runs a current binary (see
[Updating a drone](#updating-a-drone)). Inside an LXC, `/proc/loadavg` is
lxcfs's estimate and over-reports badly, while the container's
`/sys/fs/cgroup/cpu.pressure` is kernel-computed. An LXC drone with a current
binary therefore admits on real pressure.

`/status` shows `admission: {state, cpu_psi_pm, cpu_load_pm}` per drone
(`state` is `open`, `pr_blocked`, `light_only` or `closed`; `cpu_load_pm` is the
load estimate, used only when `cpu_psi_pm` is null). Placement diagnostics name
the rejection `pr_pressure`, `light_only_pressure` or `admission_closed`.
Metrics: `borg_drone_cpu_psi_pm{drone}`, `borg_drone_cpu_load_pm{drone}` and
`borg_drone_admission{drone,state}`. The build environment contract's
`resources` check is separate and still works.

### Standby runners and deploy fail-open

Deploy jobs (image promotion) should not depend on one queen host. Optional and
off unless the queen config has a `standby` block:

```json
"standby": { "classes": ["medium"], "per_drone": 1 }
```

`classes` must not be empty and `per_drone` is 1 to 4. For every fresh drone
with trust `deploy` or `deploy-only`, the queen keeps `per_drone` leases of
each listed class in the state `standby`: a JIT runner minted with the deploy
labels only (plus the drone's extra labels). The queen sends the JIT config in
the heartbeat response (`standby`) and resends it until the drone lists the
lease id in `held_standby`. The drone does not start it. A standby holds
capacity like a pending deploy lease, is exempt from `lease_ttl_secs`, and is
rotated only when `lease_max_secs` passes; its registration is never reaped.

Promotion rule: when deploy jobs are queued for a class that pending deploy
runners do not cover, the queen does not mint another runner while a standby
exists. It lists the standby in `start_standby` and the drone starts it as an
ordinary lease. When the drone reports the lease in `active_leases` the queen
marks it `pending`, then `running` once GitHub shows the runner busy; the next
tick mints a replacement standby. A standby that ended on the queen's side is
listed in `drop_standby` and the drone forgets it.

Yield rule: a standby gives its room to deploy work of another class. When a
pass leaves deploy work of a class unmet and a deploy drone has no room for it
only because of idle standbys of other classes (classes with no queued deploy
work, whose runner GitHub shows neither online nor busy), the queen ends just
enough of those standbys, largest first, deletes their registrations, and the
drone drops them at its next heartbeat. The next pass places the waiting job.
Standbys whose removal would not make room are kept. While deploy work it
could run is unmet, a drone is not topped up with new standbys.

Fail-open rule: the drone config key `fail_open_after_secs` (default 120, `0`
disables it; `borg drone install --fail-open-after-secs N`) is how long the
queen may go without answering a heartbeat. After that the drone starts all
the standbys it holds, with no instruction from the queen, and keeps retrying
heartbeats. The drone keeps standbys in memory and, when `state_dir` is set, in
`<state_dir>/standby/<lease id>.json` (mode 0600), so a restart while the queen
is down still has them; the file is deleted when the standby starts. When the
queen returns, `held_standby` reports what is unstarted and `active_leases`
what runs, and the queen reconciles.

A standby is a single-use ephemeral runner, so after fail-open consumes it no
further deploy job runs until the queen returns and mints another. Pair it with
`--trust deploy-only` for a dedicated promotion box.

## Drone

```sh
sudo borg drone install --queen https://queen.example.test:8443 --token <token> --ca-cert queen-ca.pem
borg drone install ... --dry-run     # list changes without applying them
borg drone run --config /etc/borg/drone.json
```

`install` writes `drone.json`; a hand-written `drone.toml` with the same keys
works too.

`install` is idempotent. It prints one line per action (`created`, `updated`,
`unchanged`, `ran`, ...) and restarts the service only if something changed.
It sets up:

* **Linux and WSL:** a `borg` system user (added to the `docker` group when
  that group exists) and a systemd unit. The unit sends `SIGTERM` to the drone
  only (`KillMode=mixed`), so in-flight jobs finish while it drains. WSL needs
  systemd enabled: put `[boot]` and `systemd=true` in `/etc/wsl.conf`, run
  `wsl --shutdown` from Windows, and start the distribution again.
* **macOS:** a LaunchDaemon (`org.borg.drone`) that runs as `--run-as <user>`,
  which must already exist.
* The pinned actions-runner (version and SHA-256 are in `src/drone/pins.rs`),
  downloaded and checksum-verified before it is unpacked, a copy of this
  binary, `drone.json` and the token file (mode 0600).

The queen URL must be `https://`; `ca_cert_path` makes that CA the only trust
root. A plain `http://` URL is refused unless `allow_insecure` is set.

### Separate job user (Linux)

Leases run code from pull requests, so they must not run as the account that
holds the enrollment token. `borg drone install` creates two accounts: the
drone daemon (owns `/etc/borg`, mode 0700, with the config and token at 0600)
and an unprivileged job user (`job_user` in the config; default `borg-job`)
that runs every lease and owns the work and cache directories. The daemon
becomes the job user with `setpriv --reuid ... --init-groups`, which drops every
capability before the job starts; the systemd unit grants the daemon only
`CAP_SETUID`, `CAP_SETGID` and `CAP_SETPCAP` for that. File operations on
job-owned directories (cloning the runner, cleanup, cache collection) also run
as the job user. `tests/job_user.rs` checks, as root, that a lease's uid differs
from the drone's, that the token and config directory are unreadable to it, and
that it holds no capability. Without `job_user` (macOS, or `--no-job-user`)
jobs run as the drone's own account and the drone logs a warning.

### Labels, environment, hooks

* `extra_labels` are added to every runner the drone registers (for lanes that
  still route by label). The queen drops any that equal a job class label, so
  they can never change whether a runner serves main or pull-request jobs.
* `runner_env` is a map injected into every lease's environment (keys starting
  `BORG_` or `ACTIONS_RUNNER_`, and a few others, are reserved).
* `job_started_hook` and `job_completed_hook` are absolute paths ending in `.sh`,
  exported as `ACTIONS_RUNNER_HOOK_JOB_STARTED` and `ACTIONS_RUNNER_HOOK_JOB_COMPLETED`.
* `borg drone run --token-file F` and `borg drone install --token-file F` read
  the token from a file instead of the command line.

### Drone trust

`trust` in the drone config is `"shared"` (default), `"deploy"`,
`"deploy-only"` or `"pr-only"`. A `deploy-only` drone serves deploy-scope
leases and nothing else: no main, no pull-request work, no work units. A
`pr-only` drone is the mirror image: it serves pull-request leases and
nothing else, so main, merge-group and deploy demand can never take its
slots, and it runs no work units. The drone
reports it in every heartbeat and `/status` shows it per drone. The queen
places deploy demand on `deploy` and `deploy-only` drones, places
pull-request demand on `shared` and `pr-only` drones, places main demand on
`shared` or `deploy` drones. Work units follow the same scope rules, except
that a `pr-only` drone runs none.

A pull-request runner minted on a `shared` drone carries both the `-pr` and
the bare class label, so GitHub may hand it a queued main job. A runner minted
on a `pr-only` drone carries only `<prefix><class>-pr` (and no main alias), so
GitHub can hand it nothing but pull-request jobs. That is what makes a
`pr-only` drone a reservation: when main batches keep every shared slot busy,
pull-request checks still have somewhere to run. Set it on the
host, for example `"trust": "deploy"` in `drone.json` or
`borg drone install --trust deploy`; nothing is set on the queen. A deploy
drone should be a host that no pull-request job has touched, since the
invariant only covers what the queen schedules.

### Owner caps

`--max-vcpu`, `--max-mem-mib` and `--max-leases` (config keys of the same
names) are sent with every heartbeat. The queen allocates within the capped
budget, so an owner can say "this PC gives at most 8 vCPUs and 24 GiB".

### What a lease does

1. The pinned runner install is cloned into `<work_root>/slot-<N>` (hard
   links where possible) and `run.sh` starts in its own process group. The JIT
   config is passed in `ACTIONS_RUNNER_INPUT_JITCONFIG`, never on the command
   line, so it is not visible in `ps`; the runner masks it and removes it from its
   environment. Jobs see `BORG_LEASE_ID`, `BORG_DOCKER_PREFIX`,
   `COMPOSE_PROJECT_NAME` (both `borg-<lease_id>`) and `BORG_CACHE_ROOT`.
2. When the runner exits, or `max_job_secs` passes, the process group is
   killed, and the work directory (including `_diag`) is deleted. If the queen
   preempts the lease (see [Preemption](#preemption)), the group gets SIGINT
   first and is killed after `preempt_grace_secs` (default 30).
3. Docker containers, networks and volumes are removed only if `docker
   inspect` shows they carry the label `borg.lease=<lease_id>`, the compose
   project `borg-<lease_id>`, or a name that is exactly that prefix or starts
   with it plus `-` or `_`. There is no global prune. Jobs that start their own
   containers should name them with `$BORG_DOCKER_PREFIX` (docker compose does
   this through `COMPOSE_PROJECT_NAME`).
4. Per-job cleanup leaves tool caches under `cache_root` intact.
   With a job user, each lease runs with `HOME` set to `<lease dir>/_home`,
   which starts with only the drone-managed `.bazelrc`. Anything a job writes
   to its home (`~/.netrc`, `~/.docker/config.json`, `~/.kube`, `~/.config/gh`,
   gcloud or git credential files) is deleted with the lease directory, so it
   never reaches a later job or a concurrent lease's `HOME`.
5. The exit code, duration and peak memory of the job are reported to the
   queen. A lease with a cgroup reports two peaks: `peak_rss_mib`, its working
   set, which counts the active page cache, and `peak_held_mib`, which leaves
   out cached files no process maps. Before any held reading, an RSS-only
   reading does not raise a job above the heavy class except for an OOM kill.
   Earlier RSS-only observations lose influence once held readings arrive;
   RSS-only observations that finish at or after the first held reading still
   contribute to reservations, including after `job_memory.min_samples` held
   readings. A mixed rollout cannot silently discard a newer, larger peak.

### Host caches

The drone owns one stable directory per cache kind under `cache_root`. The
path is identical for every lease on the host, is exported to every job, is
never touched by per-job cleanup, and is size-capped by least-recently-used
garbage collection that runs only while no lease is running. `cache_root` and
`work_root` must not contain one another. Everything is configured in the
`caches` section of the drone config; every kind except `git` is on by default.

| Kind | Environment for jobs | Default cap | Collected |
| --- | --- | --- | --- |
| `sccache` | `SCCACHE_DIR`, `SCCACHE_CACHE_SIZE` (and `SCCACHE_SERVER_PORT` with the optional host server) | 25% of free disk at start, at most 100G | never by the drone; sccache enforces its own size |
| `cargo` | `CARGO_HOME` (registry and git), `CARGO_INSTALL_ROOT` per lease, `BORG_RUSTFLAGS` and `RUSTFLAGS` | 20G | crates, unpacked sources, git db and checkouts |
| `bazel` | `BAZELISK_HOME`; `--disk_cache` and `--repository_cache` via a managed block in `~/.bazelrc` | 50G | `disk/cas`, `disk/ac`, repository cache entries |
| `pnpm` | `PNPM_STORE_DIR`, `npm_config_store_dir` | 20G | store files (the index is kept) |
| `go` | `GOMODCACHE`, `GOCACHE` | 20G | build cache only; the module cache is read-only trees and is left alone |
| `uv` | `UV_CACHE_DIR` | 10G | entries of each versioned bucket |
| `mise` | `MISE_DATA_DIR` | 20G | installed tool versions and downloads; shims are kept |
| `git` | `BORG_GIT_MIRROR_<OWNER>_<NAME>` per mirror | none | never (objects only accumulate) |

```json
{
  "caches": {
    "git": { "mirrors": ["example-org/app"], "remote_base": "https://github.com" },
    "sccache": { "max_size": "50G" },
    "bazel": { "max_size": "40G", "bazelrc": "/var/lib/borg/.bazelrc" },
    "uv": { "enabled": false }
  }
}
```

Notes on each kind:

* **Garbage collection** removes whole entries (a crate, a content-addressed
  blob, an installed tool version), oldest use first, until the collectable data
  is at most 90% of the cap. It takes a lock that every lease holds for its whole
  life, so it never overlaps a job; under constant load it simply waits for an
  idle moment, and caps are soft in the meantime.
* **cargo** shares only the registry and git data. `cargo install` is pointed at
  a per-lease root so no installed binary ever leaks between leases.
* **bazel**: the drone writes a marked block into the service user's `~/.bazelrc`
  (or `caches.bazel.bazelrc`) and leaves the rest of the file alone. The user rc
  is read after the workspace rc, so these two flags win. Bazel's disk cache is
  safe for concurrent builds: entries are written to a temporary file and renamed
  into place, and a collision between processes is harmless. A collected entry is
  a cache miss.
* **go**: the module cache is never collected; the build cache is.
* **uv** and **mise** collection is coarse: it removes entries those tools
  re-create on demand. mise serializes installs of one tool version with a lock
  file.
* **git mirrors**: for each `caches.git.mirrors` entry (`owner/name`) the drone
  keeps a bare mirror of the branches and tags at
  `<cache_root>/git/<owner>/<name>.git`, refreshed every
  `caches.git.interval_secs` (default 600). A lease waits for initial population
  of a missing mirror and requests a background refresh of existing mirrors
  (at most once per 15 seconds after success). The variable name is upper-cased with every other
  character replaced by `_`, and it is set only while the mirror exists, so a job
  can test it and fall back to a normal clone:

  ```
  if [ -n "${BORG_GIT_MIRROR_EXAMPLE_ORG_APP:-}" ]; then
    git clone --reference "$BORG_GIT_MIRROR_EXAMPLE_ORG_APP" <url> src
  else
    git clone <url> src
  fi
  ```

  Mirrors fetch from `remote_base` (default `https://github.com`) plus
  `<owner>/<name>.git`. The drone holds no long-lived GitHub credentials and no
  App key. For a private repository either let the queen hand it a short-lived
  read-only token (see Mirror credentials below), give the service user a
  credential helper, or set `remote_base` to an ssh base such as `git@host:`
  with a read-only deploy key. A failed refresh keeps the previous mirror and
  never blocks a job.

  **Mirror credentials.** When deploy keys are disabled, a second GitHub App
  (installed on the organization with repository permission Contents: read)
  can refresh private mirrors. Its key stays on the queen. Add to `queen.toml`:

  ```toml
  [mirror_auth]
  app_id = "12345"
  private_key_path = "/etc/borg/mirror-app.pem"
  repositories = ["app"]
  ```

  `repositories` are bare names in `github.org` (no slashes). Set
  `BORG_MIRROR_APP_PRIVATE_KEY` to the PEM text instead of `private_key_path`
  to pass the key in the environment. Without a `mirror_auth` block nothing
  changes. The queen mints an installation token limited to `contents: read` on
  those repositories, which GitHub expires after one hour, keeps it, and mints a
  new one when under ten minutes of life remain. Every heartbeat response then
  carries `mirror_credential` (`token`, `expires_at`, and the `owner/name`
  repositories it covers), so resending is the refresh. The drone keeps it in
  memory only, replaces it on each heartbeat and drops it at `expires_at`. For a
  repository in the credential, and only when `caches.git.remote_base` is an
  `https://` base, the drone fetches with `git -c http.extraheader=...`: the
  token is never written to the mirror's config, the stored remote URL stays
  credential-free, and an ssh base ignores the credential. While a fetch runs
  the header is visible in that drone's process list. The queen speaks plain
  HTTP, so run the drone-to-queen channel over TLS or a trusted LAN. `GET
  /status` shows `mirror_auth` as `{"configured": true, "expires_at": <unix
  seconds>}` and never the token; the queen never logs it. The first
  credential after a drone starts refreshes its mirrors at once. Drones need a
  borg build that understands `mirror_credential`; older drones ignore it.

#### Slots, path remapping and compile-cache keys

A lease runs in `<work_root>/slot-<N>`: a heavy lease takes the lowest free
slot and any other lease the highest (`slots` in the drone config, default
`max_leases`, else 16; it is also the most leases that run at once). Jobs keep
a cargo target and a tool home per slot, so a drone's heavy leases reuse as
many low slots as it runs heavy leases at once and do not leave a target in
every slot a smaller lease left free. This is an order, not a reservation:
when smaller leases have filled the drone down into the low slots, a heavy
lease takes the lowest slot still free and leaves a target there, which
reclaim later evicts as the least recently used cache slot. The path never contains the lease id, concurrent
leases always get distinct slots, and a slot is fully cleaned before it is
reused, so the next lease in a slot sees exactly the same absolute paths. The
lease-to-slot mapping is logged (`lease X -> slot N`) and kept in drone state.
Jobs see `BORG_SLOT`.

Container jobs leave root-owned files in a slot (`_work/_tool/node`,
`_work/_temp/<uuid>`, `_work/.pnpm-store`) that the job user cannot delete.
A slot the job user cannot remove after a lease, or at startup, is fouled: no
lease takes it. A retry that runs beside the heartbeats, one at a time and
never before the first heartbeat, then empties each fouled slot as root in a
container and lets the job user remove it:
`docker run --rm --pull=never --network=none --user=0:0 --read-only --cap-drop=ALL --cap-add=DAC_OVERRIDE --cap-add=FOWNER --security-opt=no-new-privileges --mount type=bind,source=<work_root>,target=/work,bind-recursive=disabled --entrypoint=sh <image id> -c '<script>' borg-slot-rm <device:inode> slot-<N>`.
A lease's own cleanup and the startup sweep never start that container, so a
unit's result and an updated drone's first heartbeat do not wait for it.

| Guard | What it does |
|---|---|
| Which directory | The job user owns the work root and its parent, so it could swap either for a symlink to any host directory. The drone opens the work root one component at a time and follows no symlink, except one in a directory only root can change all the way down from `/` (an operator's `/var/lib/borg-job -> /mnt/disk/borg-job`). It passes that directory's device and inode to the container, whose script deletes nothing unless the directory mounted at `/work` is that one. `find` follows no symlink. |
| Which image | Jobs share the Docker image store and can retag, load and delete images, so a tag is never trusted. The image is the repository of `host_invariants.probe_image` at a digest pinned in the drone (`busybox:1.37`'s index), or the operator's own digest when `probe_image` has one. It is pulled by that digest when missing (one attempt per ten minutes), accepted only when Docker reports that digest for it, and run by its image id. A drone that has run one id refuses another until it restarts. |
| Other filesystems | Neither pass deletes across a mount. The job user's pass is `rm -rf --one-file-system`; without a job user the drone refuses a tree that `/proc/self/mountinfo` shows a mount inside (Linux). The container's mount is not recursive (Docker 25 or newer), so a filesystem mounted inside a slot is never in the container: its contents are left alone and the stale mount is detached when its mount point is removed. |
| The container | It is killed after five minutes. `docker rm -f` is bounded (60 s) and a listing must then show no removal container for the slot; until it does, nothing removes the directory and the slot stays fouled, at startup too. |

A slot that still cannot be removed (no Docker or one older than 25, the image
neither on the host nor pullable, a rootless daemon, a swapped work root) stays
fouled, and the drone logs `slot N is still fouled, no lease takes it: <why>`
once per reason. When every slot of a drone is fouled it reports the `slots`
host invariant (`borg_drone_host_invariant_failing{check="slots"}`), stops
accepting, and logs `host invariant slots failed, taking no leases`. Removing
the directories as root frees the slots within a heartbeat (`slot N removed;
leases may use it again`).

`BORG_DOCKER_IT=1 cargo test -p borg --lib against_a_real_dockerd` runs the
removal against a real daemon and real ownership on a Linux host, as a user
that is not root.

Jobs also get `BORG_RUSTFLAGS` and `RUSTFLAGS`: `--remap-path-prefix` flags that
map **every** slot directory onto `/borg/work`, and `CARGO_HOME`, its registry
and its git data onto fixed virtual prefixes. The string lists all slots, so it
is byte-identical for every lease (a per-slot flag would itself differ between
slots and change the cache key). The same flags are written to
`$CARGO_HOME/config.toml` as `[build] rustflags`, as a fallback. Two cautions:

* Cargo ignores `build.rustflags` and `target.*.rustflags` from config files
  whenever `RUSTFLAGS` is set. A workflow that sets its own `RUSTFLAGS` replaces
  ours; it should append the remap instead, e.g.
  `RUSTFLAGS: "-D warnings ${BORG_RUSTFLAGS}"`. Repositories that depend on
  config-file rustflags can turn the export off with
  `caches.cargo.export_rustflags: false`.
* The remap does **not** make workspace crates hit the compile cache across
  different slots. sccache hashes the compile's working directory and every
  `CARGO_*` variable, including `CARGO_MANIFEST_DIR` (read from sccache's
  `generate_hash_key`, v0.16), and no rustc flag changes those. What slots buy is
  that a *reused* slot recompiles at identical paths and hits, and that
  registry dependencies, whose paths are in the shared `CARGO_HOME`, hit from any
  slot. `tests/sccache_slots.rs` compiles one crate in slot 0, again in a cleaned
  slot 0, and in slot 1, and prints the hit counts for each.

sccache keeps hit and miss counters only in the server's memory, so after a
lease's own server exits there is nothing on disk to read. Set
`caches.sccache.server: {"port": 4226}` to have the drone run one long-lived
sccache server per host (its configuration then applies to all jobs, and a job
whose sccache version differs from the host binary's restarts it); the drone
reads its totals with `sccache --show-stats --stats-format json` and reports
hits and misses for `sccache` in heartbeats, `/status` and `borg_cache_hits`.
Without it, `hits` and `misses` are null and each cache's `counters` says
`unknown`. mono's `setup-sccache` action starts one server per job on its own
socket, so the real counts for those builds are in each job's log, in the
`sccache --show-stats` step. `counters` is `reported` when the numbers are
real, and `not_tracked` for kinds that have no hit counters.

`size_status` says whether `size_bytes` covers the whole cache. `measured`
means every directory was listed. `partial` means some directories could not
be listed by the drone's user, so the size is a lower bound and the drone logs
a warning. With a separate job user, sccache creates its directories `0750`
and owned by the job user. `borg drone install` therefore adds the drone's
user to the job user's group. On a drone installed before that change, run
`usermod -aG borg-job borg` and restart the drone between jobs (a self-update
restarts it too). Until then, `/status` shows `partial` and a size far below
the real one. On a GCP burst drone on Oct 16, `du` as root measured 4.3G in
`sccache` while the drone reported 852K. `unknown` means the drone is older
than these fields.

Every heartbeat carries each cache's size, cap, evicted bytes and last
collection time (and, for git, how many leases were given a mirror and how many
ran without one). The queen shows them under each drone in `/status` and as
`borg_cache_*` metrics. Sizes are re-measured every
`caches.maintenance_interval_secs` (default 600) and after leases.

`borg drone install` takes `--git-mirror owner/name` (repeatable) and
`--git-remote-base`; edit `/etc/borg/drone.json` for the rest.

On start the drone deletes leftover lease directories and borg-labelled docker
resources from a previous run. On `SIGTERM` it stops accepting leases and waits
up to `drain_timeout_secs` for running jobs before stopping them.

## Updating a drone

A drone follows the queen's `desired_version` (see [Quorum rollout](#quorum-rollout)) between
jobs, in either direction. When the version differs it stops accepting leases,
finishes the jobs it holds, and then asks the updater: it writes `update-request`
into its state directory (`state_dir` in `drone.json`). The drone itself cannot
replace its binary, because it runs unprivileged and stopping it is what drains
it. A root-owned path unit (`borg-update.path` on Linux, the `org.borg.update`
launchd daemon on macOS) starts `borg update --from-request`, which:

1. fetches the release manifest and downloads every artifact it needs, checking
   each SHA-256 against the manifest **before** anything is stopped;
2. stops the drone service (which drains running jobs), swaps the binary
   atomically and keeps the previous one as `borg.prev`;
3. starts the service and waits for a fresh `health.json`, which the new drone
   writes after each heartbeat the queen answered;
4. rolls back to `borg.prev` if the service does not start or does not report
   healthy within `health_timeout_secs`.

The outcome is left in `update-result.json` and sent to the queen in the next
heartbeat as `update_report`. The queen retains the latest validated report
per enrolled drone in its existing SQLite drone row, before acknowledging the
heartbeat. The `/status` drone field `last_update_outcome` includes the
reported target, known outcome state, running version, source and queen
receive time; it excludes free-text updater detail and is diagnostic only,
never a successful-job receipt for rollout. An omitted or invalid report
does not clear the previous observation. A target that failed or rolled back on a host is
not retried there until the queen asks for a different version. A queen that is
down is retried with growing delays, and job results are retried for several
minutes after a queen outage.

The updater reads `/etc/borg-update/update.json`, which only root can write, so
a compromised drone cannot point it at another release. The manifest is a JSON
document (`schema`, `version`, per-platform `url` and `sha256` for
`linux-x64-musl`, `linux-arm64-musl` and `darwin-arm64`, and an optional pinned
actions-runner). `https://` is required unless the config sets `allow_insecure`.
There are no signatures: the trust anchor is HTTPS to the configured manifest
URL plus the pinned digests.

The `runner` block is the only source an enrolled drone has for its
actions-runner; the pins compiled into the binary (`src/drone/pins.rs`) are what
`borg drone install` uses. The release workflow fills the block from those pins
with `borg drone runner-pins`, so a pin bump reaches the fleet in the same
rollout as the binary that carries it. The updater replaces the runner before it
stops the drone, and a failed download or checksum leaves the binary, the runner
and the service as they were. A rollback restores `borg.prev` and not the
earlier runner, and a downgrade to a release whose manifest has no `runner` block
leaves the runner alone: to go back to an older runner, release a build that
pins it.

The installed version is the build version of the binary at `bin`
(`0.1.0+` and its first 12 SHA-256 hex digits), so a manifest naming the same
build is up to date and a periodic `borg update` changes nothing. With
`config_check` set (the queen's `/etc/borg/queen.json`), the downloaded binary
must pass `borg config check` on that file before the service is stopped; a
rejection leaves everything as it was.
A drone's updater does the same with the drone's own config
(`drone_config`, written by `borg drone install`; for a drone-requested update
on an older `update.json`, `/etc/borg/drone.json` when it exists), using
`borg config check --drone`. A binary that cannot read the drone's config,
for example a rollout's downgrade to a build that predates trust `pr-only`, is
refused and the drone keeps running the version it has.

```text
borg update --check          # what would change
borg update --version 0.5.0  # install exactly this version
borg update --runner-only    # replace just the pinned actions-runner, no restart
```

`borg drone install` writes the updater configuration and units;
`--update-manifest-url` points them at another manifest and `--no-self-update`
skips them. Drones installed before this feature have to be updated once by
rerunning `borg drone install` with the new binary.
