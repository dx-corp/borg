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
admission rejections, reservations, placement scores, and selected host.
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

## Run-history placement evidence

`borg history --queen https://queen.internal --run-id 123` and
`GET /runs/{run_id}` include two different evidence sets. `placement_evidence`
is bounded class/scope history for retained queue windows. Each group uses the
class/scope captured from queued job labels when available; labels can differ
from the lease coordinates that later ran the job. Without queue labels, only
unknown evidence is reported under the lease coordinates. Decisions are
selected only within the GitHub queue-created-to-runner-minted windows; gaps
between separated windows are excluded, and the reported bounds are outer
bounds rather than one continuous interval. This evidence is not assigned to
individual jobs. `job_fit_evidence` is captured separately by exact repository,
run ID, and job ID.

Within each retained decision, `at`, `outcome`, `total_candidates`,
`requested`, `retained_candidates`, `candidate_search_complete`, and `winner`
are captured or derived directly from the allocator record. `requested` is
the allocator's class specification (memory, vCPU and Docker requirement),
not a link to a job. `compatible_runner` is
`winner_selected` when the allocator recorded a winner,
`no_eligible_candidate_in_complete_set` only when the complete evaluated
candidate set has no eligible candidate, and `unknown` otherwise. A selected
winner means the allocator found a candidate; `outcome` separately records
whether the owning mint operation succeeded.

After normal placement and mint work, Borg evaluates at most one rotating
queued job per queen tick against a clone of the allocator input. It runs one
shadow allocation after real grants, so diagnostic work does not delay or
change the real allocation. Requested memory is the maximum of the class
memory size, the active learned reservation, and an explicit
`borg-mem-<N>g` label. An explicit `borg-disk-<N>g` request is also tested
against the same disk ledger. The existing 32 GiB heavy disk floor remains in
force and is never lowered.

Each retained row is keyed by `(repo, run_id, job_id)`, records the direct
request and observation time, and replaces that job's previous snapshot. A
compatible result means the allocator found a runner that could fit that job
at the recorded input snapshot; it does not mean GitHub assigned the job to
that runner. An incompatible result requires a complete candidate search.
Rows follow queue-history retention and the table is capped at 20,000 jobs.
Only the selected job produces a direct row; the latest pass marker records its
timestamp and whether queued jobs were omitted by the one-probe budget.
Incomplete candidate searches, a job covered by an existing runner, absent
direct rows, and unmapped coordinates remain distinct unknown reasons; omitted
jobs are not written as per-job overflow rows.

The run endpoint matches these rows by exact repository and job ID. It never
uses class/scope windows or time overlap to attach a fit result. A queue job
without a direct row is unknown; missing coordinates and identity have explicit
reasons. A prior fit for a job that is still unstarted becomes
`stale_snapshot` after a newer allocator pass, while a fit captured before the
job started remains a historical fact. `job_fit_evidence_truncated` marks a
run query that hit its row cap; `job_fit_pass_truncated` says the latest pass
did not probe every queued job. The class/scope `placement_evidence` above
remains useful context but is not used to fill a missing job fit.

Controlled class/scope fixture example (not production data):

```json
{
  "class": "light",
  "scope": "pr",
  "association": "class_scope_window_only",
  "history_status": "retained",
  "history_unknown_reason": null,
  "job_specific_attribution": "unavailable_at_decision",
  "window_start_at": 100,
  "window_end_at": 110,
  "decisions_truncated": false,
  "decisions": [{
    "history_id": 7,
    "at": 105,
    "outcome": "granted",
    "compatible_runner": "winner_selected",
    "requested": {"mem_mib": 4096, "vcpu": 2, "docker": true},
    "candidate_search_complete": true,
    "total_candidates": 1,
    "retained_candidates": 1,
    "winner": "runner-1"
  }]
}
```

`history_status` is only the bounded query's evidence state: `retained` means
at least one decision row was returned, while `unknown` means no row was
returned or the query was truncated. It is not a completeness or per-job
runner-availability verdict.
Simultaneous small and large jobs in one class/scope stay unassigned to any
decision: `requested` remains a direct scheduler fact, but no job ID is
inferred from its size or time. Missing queue timing, no retained decision, a
truncated history query, or pruned history is unknown, never proof that no
compatible runner existed. When a history query is truncated, the response
keeps its retained direct facts but sets `history_status` to `unknown` and
reports `decision_history_truncated`.
A query returns at most 20 decisions per class/scope group across all queue
windows and marks omitted retained rows with `decisions_truncated`. The queen
keeps 1,000 placement rows globally, so old decisions may have been pruned
without a per-run tombstone. The queue table retains observed GitHub jobs
within telemetry retention, including jobs that have not received a runner;
direct fit rows remain limited to the rotating probe budget.
