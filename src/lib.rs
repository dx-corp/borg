//! borg: a self-organizing CI fleet on commodity hardware.
//!
//! * [`probe`], [`classes`] and [`allocator`] are the pure core shared by the
//!   drone and the queen.
//! * The drone ([`drone`]) runs on every machine: it heartbeats to the queen,
//!   runs each lease as an ephemeral runner and cleans up after it.
//! * The queen ([`queen`], [`github`], [`store`], [`api`], [`config`]) polls
//!   the GitHub Actions queue, decides what to lease where, mints single-use
//!   JIT runner configs and serves the drone API.

pub mod admin;
pub mod admin_socket;
pub mod allocator;
pub mod api;
pub mod authority;
pub mod bid;
pub mod board;
pub mod burst;
pub mod cargo_shim;
pub mod checks;
pub mod classes;
pub mod client_registration;
pub mod config;
pub mod configfetch;
pub mod configfile;
pub mod control;
pub mod drone;
pub mod enroll;
pub mod envcontract;
pub mod explain;
pub mod gce;
pub mod gcp_secret_manager;
pub mod gcs_store;
pub mod git_copy;
pub mod github;
pub mod heads;
pub mod health;
pub mod hostdiag;
pub mod hostlost;
pub mod janitor;
pub mod jobmem;
pub mod lead;
pub mod leadership;
pub mod local_lead;
pub mod mirror_auth;
pub mod placement;
pub mod preempt;
pub mod probe;
pub mod profile;
pub mod queen;
pub mod queen_redirect;
pub mod reclaim;
pub mod requeue;
pub mod rollout;
pub mod run;
pub mod secret;
pub mod store;
pub mod telemetry;
pub mod tskey;
pub mod unit_peaks;
pub mod unit_status;
pub mod units;
pub mod units_api;
pub mod update;

/// A boxed future, for traits used as `dyn`.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
