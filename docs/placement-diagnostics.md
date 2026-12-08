# Explaining placement

## GitHub job queue timing

`borg explain --config /path/to/queen.json --job 123 owner/repo` shows the
retained queue timings for a GitHub Actions job on the Queen host. The job ID
is the number after `/job/` in the Actions URL. `borg report` includes p50
and p95 for each observed stage by the job's requested class and scope.

- Discovery spans GitHub's queue timestamp to the first poll that saw the job queued.
- Placement spans discovery to the mint of the runner GitHub assigned to the job.
- Runner pickup spans that mint to GitHub's start time.
- Burst enrollment measures the assigned burst VM's creation to its first
  Queen heartbeat when both occurred during the job's wait. This can overlap
  placement. A burst VM may have been launched for demand from several jobs.

Missing or out-of-order timestamps leave the corresponding stage unavailable.
Sample counts can differ by stage. The report summarizes jobs with completed
telemetry, and a job can start between polls or pick up a runner minted before
it queued. Per-job timings use the Queen's telemetry retention period.

## Placement decisions

`borg explain` reads decisions captured by the allocator at placement time.
These records retain the considered hosts, remaining owner-capped resources,
admission rejections, reservations, bid and profile scores, and selected host.
A current `/status` snapshot cannot reconstruct that earlier capacity state.

```sh
borg explain borg-ci-medium-pr --queen https://queen.example.com
borg explain unit-id --queen https://queen.example.com --json
borg explain unit-id --config /etc/borg/queen.toml
```

Remote unit queries use the existing client token from `BORG_CLIENT_TOKEN`,
`BORG_CLIENT_TOKEN_FILE`, or the default client-token file. They return only
that client's diagnostic records. Runner-label queries expose runner decisions.
Local `--config` access reads the queen database as an operator.

A selected host is an allocator decision. The record's outcome separately
reports whether the queen successfully minted a runner or persisted the unit
lease. A failed owning operation must not appear as a completed placement.

The existing queen SQLite database retains at most 1,000 decision records and
returns the newest 20 for a query. Each allocator call captures at most 128
decisions and 128 candidates per decision, retaining the selected host when
candidates are truncated. Each stored decision is limited to 128 KiB.
Truncated candidate lists carry the original count. No command
arguments, environment values or tokens enter placement history. Queries with
no retained decision report that state explicitly.

History is diagnostic: insertion failure is logged without changing scheduling.
Old rows are pruned during insertion, and database startup creates the table
for an existing installation. A queen database backup preserves this history.
