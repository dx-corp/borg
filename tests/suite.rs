//! Single integration-test binary for `borg`: scheduling, service-state, host
//! execution, update, and protocol tests share one executable and one fixture
//! module. Filter a module with `cargo test --test suite units::` in the
//! standalone crate, or add `-p borg` from the Mono Rust workspace.
//! `sccache_slots` stays a separate binary because it drives real `cargo` and
//! `sccache` processes.

mod support;

mod admin_cli;
mod board;
mod breaker;
mod burst;
mod capacity;
mod checks;
mod config_fetch;
mod contract;
mod control;
mod drone;
mod explain;
mod explain_cli;
mod git_copy;
mod github_quota;
mod github_quota_cli;
mod heads;
mod health;
mod hostdiag_wire;
mod hostlost;
mod janitor;
mod janitor_conflicts;
mod janitor_postmerge_reruns;
mod job_memory;
mod job_user;
mod placement_batch;
mod placement_cost;
mod queen;
mod requeue;
mod rollout;
mod run;
mod units;
mod update;
