use super::*;

fn args(line: &str) -> Vec<String> {
    line.split_whitespace().map(str::to_owned).collect()
}

fn planned(line: &str) -> Plan {
    plan(&parse(&args(line)), &Policy::default(), |_| false)
}

fn gated(route: Route, class: Class) -> Plan {
    Plan::Gated { route, class }
}

#[test]
fn anything_that_does_not_compile_passes_straight_through() {
    for line in [
        "fmt --all",
        "metadata --format-version 1",
        "tree -p borg",
        "--version",
        "-V",
        "--list",
        "help build",
        "build --help",
        "clippy -h",
        "+nightly fmt",
        "update -p serde",
        "generate-lockfile",
        "",
    ] {
        assert_eq!(planned(line), Plan::Passthrough, "cargo {line}");
    }
}

#[test]
fn checks_and_lints_go_to_the_fleet_and_everything_else_that_compiles_stays_here() {
    for line in [
        "check -p borg",
        "c -p borg",
        "clippy -p borg --all-targets -- -D warnings",
    ] {
        assert_eq!(
            planned(line),
            gated(Route::Fleet, Class::Medium),
            "cargo {line}"
        );
    }
    for line in [
        "build -p borg",
        "b --release -p borg",
        "test -p borg --lib probe::",
        "t -p borg",
        "nextest run -p borg",
        "doc -p borg",
        "bench -p borg",
        "install --path .",
        "rustc -p borg",
        "fix -p borg",
        "llvm-cov -p borg",
    ] {
        assert_eq!(
            planned(line),
            gated(Route::Local, Class::Medium),
            "cargo {line}"
        );
    }
    assert_eq!(
        planned("run -p borg -- status --units"),
        gated(Route::BuildThenRun, Class::Medium)
    );
}

#[test]
fn a_check_that_writes_here_or_feeds_a_tool_is_not_sent_to_another_checkout() {
    for line in [
        "clippy -p borg --fix",
        "check -p borg --message-format=json",
        "check -p borg --message-format json",
        "check -p borg --target-dir /tmp/t",
        "check -p borg --target-dir=/tmp/t",
        "check -p borg --timings",
    ] {
        assert_eq!(
            planned(line),
            gated(Route::Local, Class::Medium),
            "cargo {line}"
        );
    }
    // The same words after `--` belong to clippy or the program, not cargo.
    assert_eq!(
        planned("clippy -p borg -- --fix"),
        gated(Route::Fleet, Class::Medium)
    );
}

#[test]
fn global_options_and_a_toolchain_do_not_hide_the_subcommand() {
    let inv = parse(&args(
        "+nightly --color always --config build.jobs=2 -Z unstable-options clippy -p a",
    ));
    assert_eq!(inv.subcommand, Some((7, "clippy".to_owned())));
    assert_eq!(inv.packages, ["a"]);
    // `always` is the value of --color, not a subcommand.
    assert_eq!(parse(&args("--color always")).subcommand, None);
}

#[test]
fn the_class_comes_from_the_packages_named() {
    let policy = Policy::default();
    let class = |line: &str| policy.class_for(&parse(&args(line)));
    assert_eq!(
        class("clippy -p platform-api-legacy --all-targets"),
        Class::Heavy
    );
    assert_eq!(class("test --package=platform-api --lib"), Class::Heavy);
    assert_eq!(class("check -pplatform-api-legacy"), Class::Heavy);
    assert_eq!(class("check -p borg -p platform-api"), Class::Heavy);
    assert_eq!(class("check -p borg"), Class::Medium);
    assert_eq!(class("check"), Class::Medium);
    // A package named after `--` is a test filter, not a cargo package.
    assert_eq!(class("test -p borg -- -p platform-api"), Class::Medium);

    let env = |pairs: &'static [(&'static str, &'static str)]| {
        Policy::from_env(move |name| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_owned())
        })
    };
    let sized = env(&[("BORG_CARGO_CLASS", "light")]).unwrap();
    assert_eq!(
        sized.class_for(&parse(&args("check -p platform-api"))),
        Class::Light
    );
    let custom = env(&[("BORG_CARGO_HEAVY_PACKAGES", "borg, dex-loop")]).unwrap();
    assert_eq!(
        custom.class_for(&parse(&args("check -p borg"))),
        Class::Heavy
    );
    assert_eq!(
        custom.class_for(&parse(&args("check -p platform-api"))),
        Class::Medium
    );
    assert!(env(&[("BORG_CARGO_CLASS", "huge")]).is_err());
}

#[test]
fn whole_workspace_builds_are_refused_unless_allowed() {
    for line in [
        "check --workspace",
        "clippy --all",
        "test --workspace --lib",
        "build --workspace",
    ] {
        assert!(matches!(planned(line), Plan::Refuse(_)), "cargo {line}");
    }
    // `--workspace` handed to the test binary is not cargo's.
    assert_eq!(
        planned("test -p borg -- --workspace"),
        gated(Route::Local, Class::Medium)
    );
    let allowed = Policy {
        allow_workspace: true,
        ..Policy::default()
    };
    assert_eq!(
        plan(&parse(&args("check --workspace")), &allowed, |_| true),
        gated(Route::Fleet, Class::Heavy)
    );
}

#[test]
fn a_bare_test_on_a_virtual_workspace_is_refused_and_a_named_or_member_one_is_not() {
    let on_virtual = |line: &str| plan(&parse(&args(line)), &Policy::default(), |_| true);
    assert!(matches!(on_virtual("test"), Plan::Refuse(_)));
    assert!(matches!(on_virtual("nextest run"), Plan::Refuse(_)));
    assert_eq!(
        on_virtual("test -p borg"),
        gated(Route::Local, Class::Medium)
    );
    // The refusal is cargo-slot's: only a bare test or nextest, whose
    // harnesses for every member are the cost.
    assert_eq!(on_virtual("check"), gated(Route::Fleet, Class::Medium));
    // In a member crate's own directory a bare test is that crate's.
    assert_eq!(planned("test"), gated(Route::Local, Class::Medium));

    // The manifest asked about is the one named, else the caller's own.
    let mut asked = None;
    plan(
        &parse(&args("test --manifest-path rust/Cargo.toml")),
        &Policy::default(),
        |m| {
            asked = m.map(Path::to_path_buf);
            false
        },
    );
    assert_eq!(asked.as_deref(), Some(Path::new("rust/Cargo.toml")));
}

#[test]
fn virtual_workspaces_are_told_from_packages_by_their_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("Cargo.toml");
    std::fs::write(&manifest, "[workspace]\nmembers = [\"a\"]\n").unwrap();
    assert!(is_virtual_workspace(&manifest));
    std::fs::write(&manifest, "[package]\nname = \"a\"\n\n[workspace]\n").unwrap();
    assert!(!is_virtual_workspace(&manifest));
    std::fs::write(&manifest, "[package]\nname = \"a\"\n").unwrap();
    assert!(!is_virtual_workspace(&manifest));
    assert!(!is_virtual_workspace(&dir.path().join("absent.toml")));
}

#[test]
fn exported_compiler_settings_and_the_local_switch_keep_a_check_here() {
    let with = |name: &'static str| {
        Policy::from_env(move |asked| (asked == name).then(|| "1".to_owned())).unwrap()
    };
    let check = parse(&args("check -p borg"));
    for name in [
        "BORG_CARGO_LOCAL",
        "RUSTFLAGS",
        "CARGO_BUILD_TARGET",
        "SQLX_OFFLINE",
    ] {
        assert_eq!(
            plan(&check, &with(name), |_| false),
            gated(Route::Local, Class::Medium),
            "{name}"
        );
    }
    // An unrelated variable changes nothing.
    assert_eq!(
        plan(&check, &with("EDITOR"), |_| false),
        gated(Route::Fleet, Class::Medium)
    );
    // The fleet list is the caller's to widen.
    let wide =
        Policy::from_env(|name| (name == "BORG_CARGO_FLEET").then(|| "check,clippy,t".to_owned()))
            .unwrap();
    assert_eq!(
        plan(&parse(&args("test -p borg")), &wide, |_| false),
        gated(Route::Fleet, Class::Medium)
    );
}

#[test]
fn the_unit_command_carries_the_profile_the_directory_and_the_real_cargo() {
    let profile = profile_env(|name| (name == "CARGO_INCREMENTAL").then(|| "1".to_owned()));
    assert_eq!(
        profile,
        [
            ("CARGO_INCREMENTAL".to_owned(), "1".to_owned()),
            ("CARGO_PROFILE_DEV_DEBUG".to_owned(), "0".to_owned()),
            ("CARGO_PROFILE_TEST_DEBUG".to_owned(), "0".to_owned()),
        ]
    );
    let argv = unit_argv(
        Path::new("/nix/bin/cargo"),
        "rust/",
        &profile_env(|_| None),
        &args("clippy -p borg -- -D warnings"),
    );
    assert_eq!(
        argv,
        [
            "/usr/bin/env",
            "CARGO_INCREMENTAL=0",
            "CARGO_PROFILE_DEV_DEBUG=0",
            "CARGO_PROFILE_TEST_DEBUG=0",
            "/bin/sh",
            "-c",
            "cd \"$1\" && shift && exec \"$@\"",
            "borg-cargo",
            "rust",
            "/nix/bin/cargo",
            "clippy",
            "-p",
            "borg",
            "--",
            "-D",
            "warnings",
        ]
    );
    // From the repository root the unit stays at the root.
    assert_eq!(unit_argv(Path::new("cargo"), "", &[], &[])[5], ".");
    // Two callers with the same tree, directory and words submit the same
    // unit; a different profile is a different unit.
    assert_ne!(
        unit_argv(Path::new("cargo"), "rust/", &profile, &args("check")),
        unit_argv(
            Path::new("cargo"),
            "rust/",
            &profile_env(|_| None),
            &args("check")
        )
    );
}

#[test]
fn fleet_nextest_wraps_postgres_and_fleet_tests_fail_closed_without_a_url() {
    let nextest_args = args("--config=env.RUST_MIN_STACK=8388608 nextest run -p borg");
    let argv = unit_argv(Path::new("/nix/bin/cargo"), "rust/", &[], &nextest_args);
    assert!(argv.contains(&"BORG_FLEET_TESTS_REQUIRE_DATABASE=1".to_owned()));
    assert!(argv.contains(&"PLATFORM_WORKER_TESTS_REQUIRE_POSTGRES=1".to_owned()));
    let wrapper = argv
        .iter()
        .position(|argument| argument == "../scripts/ci/run-with-postgres")
        .unwrap();
    assert_eq!(
        &argv[wrapper..],
        [
            "../scripts/ci/run-with-postgres",
            "--prefer-native",
            "/nix/bin/cargo",
            "--config=env.RUST_MIN_STACK=8388608",
            "nextest",
            "run",
            "-p",
            "borg",
        ]
    );

    let cargo_test = unit_argv(
        Path::new("/nix/bin/cargo"),
        "rust/",
        &[],
        &args("test -p borg"),
    );
    assert!(cargo_test.contains(&"BORG_FLEET_TESTS_REQUIRE_DATABASE=1".to_owned()));
    assert!(cargo_test.contains(&"PLATFORM_WORKER_TESTS_REQUIRE_POSTGRES=1".to_owned()));
    assert!(
        !cargo_test
            .iter()
            .any(|argument| argument == "../scripts/ci/run-with-postgres")
    );

    let root_nextest = unit_argv(Path::new("cargo"), "", &[], &args("nextest run"));
    assert!(
        root_nextest
            .iter()
            .any(|argument| argument == "scripts/ci/run-with-postgres")
    );
}

fn run_build(line: &str) -> Option<Vec<String>> {
    let line = args(line);
    let (index, _) = parse(&line).subcommand.unwrap();
    build_args_for_run(&line, index)
}

#[test]
fn cargo_run_builds_what_it_would_run_without_the_programs_arguments() {
    assert_eq!(
        run_build("--color always run -p borg --release -- status --units"),
        Some(args("--color always build -p borg --release"))
    );
    assert_eq!(run_build("r"), Some(args("build")));
    assert_eq!(
        run_build("run -rq -p borg -- status --units"),
        Some(args("build -rq -p borg"))
    );
    // Cargo also takes the program's arguments as bare words, with no `--`:
    // `status` is borg's argument, and `cargo build -p borg status` is an error.
    assert_eq!(
        run_build("run -p borg status --units"),
        Some(args("build -p borg"))
    );
    assert_eq!(
        run_build("run --bin borg --features a,b -j 4 probe --compact"),
        Some(args("build --bin borg --features a,b -j 4"))
    );
    // Joined forms carry their value with them.
    assert_eq!(
        run_build("run --package=borg -Fa -j4 --profile=dev --quiet out.txt"),
        Some(args("build --package=borg -Fa -j4 --profile=dev --quiet"))
    );
    // One-letter switches may be grouped.
    assert_eq!(run_build("run -rq"), Some(args("build -rq")));
    assert_eq!(
        run_build("run -qv -p borg serve"),
        Some(args("build -qv -p borg"))
    );
    // A value that looks like a word is still the option's value.
    assert_eq!(
        run_build("run --example status status"),
        Some(args("build --example status"))
    );
}

#[test]
fn a_cargo_run_this_cannot_split_is_run_whole_rather_than_guessed() {
    // An option this does not know may or may not take the next word.
    assert_eq!(run_build("run --some-new-flag value -p borg"), None);
    // An option whose value is missing is cargo's error to report.
    assert_eq!(run_build("run -p"), None);
    // A group with a letter that is not a known switch is not guessed at.
    assert_eq!(run_build("run -rx"), None);
}

#[test]
fn locked_and_offline_are_read_from_the_command_line() {
    let plain = parse(&args("clippy -p borg"));
    assert!(!plain.locked && !plain.offline);
    let locked = parse(&args("clippy --locked -p borg"));
    assert!(locked.locked && !locked.offline);
    let frozen = parse(&args("check --frozen"));
    assert!(frozen.locked && frozen.offline);
    let offline = parse(&args("--offline check -p borg"));
    assert!(!offline.locked && offline.offline);
    let frozen = parse(&args("+stable --frozen check"));
    assert!(frozen.locked && frozen.offline);
    assert!(parse(&args("--locked check")).locked);
    // After `--` the word is clippy's, not cargo's.
    assert!(!parse(&args("clippy -p borg -- --locked")).locked);
    // Cargo takes them before the subcommand too; an offline caller's
    // lockfile question must stay offline.
    let global = parse(&args("--offline check -p borg"));
    assert!(global.offline && !global.locked);
    assert_eq!(global.subcommand, Some((1, "check".to_owned())));
    let both = parse(&args("--frozen --color always clippy"));
    assert!(both.locked && both.offline);
    assert!(parse(&args("--locked check")).locked);
}

/// A package with no dependencies, in its own workspace, built offline.
fn tiny_package() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("src")).unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"tiny\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("src/lib.rs"), "").unwrap();
    dir
}

#[test]
fn a_check_that_would_rewrite_the_lockfile_is_known_before_it_is_sent_away() {
    // The cargo running this test; the shim asks the same of the real one.
    let cargo = PathBuf::from(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    let dir = tiny_package();
    let inv = parse(&args("check --offline"));
    // No lockfile yet: an unlocked check would write one here.
    assert!(!lockfile_is_current(&cargo, dir.path(), &inv));
    assert!(
        !dir.path().join("Cargo.lock").exists(),
        "asking writes nothing"
    );

    std::fs::write(
        dir.path().join("Cargo.lock"),
        "# This file is automatically @generated by Cargo.\n# It is not intended for manual editing.\nversion = 4\n\n[[package]]\nname = \"tiny\"\nversion = \"0.1.0\"\n",
    )
    .unwrap();
    assert!(lockfile_is_current(&cargo, dir.path(), &inv));

    // A manifest edit the lockfile does not have yet (here, the version).
    let manifest = std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        manifest.replace("0.1.0", "0.2.0"),
    )
    .unwrap();
    assert!(!lockfile_is_current(&cargo, dir.path(), &inv));
    // The named manifest is the one asked about.
    let elsewhere = parse(&args("check --offline --manifest-path Cargo.toml"));
    assert!(!lockfile_is_current(&cargo, dir.path(), &elsewhere));
    // A cargo that cannot run is not taken as "current".
    assert!(!lockfile_is_current(
        Path::new("/nonexistent/cargo"),
        dir.path(),
        &inv
    ));
}

#[cfg(unix)]
#[test]
fn the_real_cargo_is_the_first_on_path_that_is_not_the_shim_itself() {
    let dir = tempfile::tempdir().unwrap();
    let (shim_dir, real_dir) = (dir.path().join("shim"), dir.path().join("real"));
    std::fs::create_dir_all(&shim_dir).unwrap();
    std::fs::create_dir_all(&real_dir).unwrap();
    let borg = dir.path().join("borg");
    std::fs::write(&borg, "").unwrap();
    std::os::unix::fs::symlink(&borg, shim_dir.join("cargo")).unwrap();
    std::fs::write(real_dir.join("cargo"), "").unwrap();
    let path = std::env::join_paths([&shim_dir, &dir.path().join("empty"), &real_dir]).unwrap();
    let own = borg.canonicalize().unwrap();
    assert_eq!(
        real_cargo(Some(path.clone()), Some(&own), None),
        Some(real_dir.join("cargo"))
    );
    // Only the shim on PATH: there is no real cargo, and it never picks itself.
    let only_shim = std::env::join_paths([&shim_dir]).unwrap();
    assert_eq!(real_cargo(Some(only_shim), Some(&own), None), None);
    assert_eq!(
        real_cargo(Some(path), Some(&own), Some("/opt/cargo".to_owned())),
        Some(PathBuf::from("/opt/cargo"))
    );
    assert_eq!(real_cargo(None, Some(&own), None), None);
}

fn git_in(dir: &Path, words: &[&str]) -> String {
    git(dir, words, None).unwrap()
}

fn repo() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    git_in(d, &["init", "-q", "-b", "main"]);
    git_in(d, &["config", "user.email", "borg@example.invalid"]);
    git_in(d, &["config", "user.name", "borg"]);
    std::fs::create_dir_all(d.join("rust/src")).unwrap();
    std::fs::write(d.join("rust/src/lib.rs"), "pub fn a() {}\n").unwrap();
    std::fs::write(d.join(".gitignore"), "target/\n").unwrap();
    git_in(d, &["add", "--all"]);
    git_in(d, &["commit", "-q", "-m", "first"]);
    dir
}

#[test]
fn a_clean_checkout_snapshots_to_its_commit_tree_so_agents_at_one_commit_match() {
    let dir = repo();
    let head = git_in(dir.path(), &["rev-parse", "HEAD^{tree}"]);
    let snap = snapshot(&dir.path().join("rust")).unwrap();
    assert_eq!(snap.tree, head);
    assert_eq!(snap.untracked, None);
    assert_eq!(snap.prefix, "rust/");
    assert_eq!(
        snap.root.canonicalize().unwrap(),
        dir.path().canonicalize().unwrap()
    );
    assert_eq!(snapshot(dir.path()).unwrap().prefix, "");
}

#[test]
fn the_snapshot_holds_tracked_edits_reports_untracked_files_and_leaves_staging_alone() {
    let dir = repo();
    let d = dir.path();
    let head = git_in(d, &["rev-parse", "HEAD^{tree}"]);
    // An unstaged edit to a tracked file and an ignored build output.
    std::fs::write(d.join("rust/src/lib.rs"), "pub fn a() {}\npub fn b() {}\n").unwrap();
    std::fs::create_dir_all(d.join("target")).unwrap();
    std::fs::write(d.join("target/junk"), "x").unwrap();
    let snap = snapshot(d).unwrap();
    assert_ne!(snap.tree, head);
    assert_eq!(snap.untracked, None);
    assert_eq!(
        git_in(d, &["show", &format!("{}:rust/src/lib.rs", snap.tree)]),
        "pub fn a() {}\npub fn b() {}"
    );
    // The same working directory again is the same tree.
    assert_eq!(snapshot(d).unwrap().tree, snap.tree);

    // A file git was never given is named, and is not in the tree that
    // would be uploaded.
    std::fs::write(d.join("rust/src/new_module.rs"), "pub fn c() {}\n").unwrap();
    let with_untracked = snapshot(d).unwrap();
    assert_eq!(
        with_untracked.untracked.as_deref(),
        Some("rust/src/new_module.rs")
    );
    assert_eq!(with_untracked.tree, snap.tree);
    assert_eq!(
        git_in(d, &["ls-tree", "-r", "--name-only", &with_untracked.tree]),
        ".gitignore\nrust/src/lib.rs"
    );

    // Nothing was staged for the caller, and no scratch index is left.
    assert_eq!(git_in(d, &["diff", "--cached", "--name-only"]), "");
    assert_eq!(
        git_in(d, &["status", "--porcelain"]),
        " M rust/src/lib.rs\n?? rust/src/new_module.rs"
    );
    let leftovers: Vec<_> = std::fs::read_dir(d.join(".git"))
        .unwrap()
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("index.borg-cargo")
        })
        .collect();
    assert!(leftovers.is_empty());
    assert!(snapshot(Path::new("/")).is_err());
}

/// Both the shell (cargo) and its background compiler inherit the pipe's
/// write end. EOF proves both have exited, even if init has yet to reap them.
#[cfg(unix)]
async fn assert_build_and_compiler_stop(prelude: &str, grace: Duration) {
    use tokio::io::AsyncReadExt;

    let script = format!("{prelude} sleep 300 & printf R; wait");
    #[allow(
        clippy::disallowed_methods,
        reason = "a fixed shell script standing in for cargo and a compiler in this test"
    )]
    let mut command = tokio::process::Command::new("/bin/sh");
    command
        .args(["-c", &script])
        .stdout(std::process::Stdio::piped())
        .process_group(0);
    let mut child = command.spawn().unwrap();
    let pgid = child.id();
    let mut pipe = child.stdout.take().unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(20), pipe.read_u8())
        .await
        .expect("the compiler never started")
        .unwrap();
    assert_eq!(ready, b'R');

    stop_group(&mut child, pgid, StopSignal::Terminate, grace).await;
    // Read the nonblocking pipe immediately: waiting here could hide a
    // compiler that outlives the token and exits later.
    assert_eq!(
        rustix::io::read(&pipe, &mut [0_u8; 1]),
        Ok(0),
        "the build or compiler still holds the pipe after stop_group returned"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_a_build_stops_its_compilers_before_the_token_can_be_released() {
    assert_build_and_compiler_stop("", Duration::from_secs(10)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_build_that_ignores_the_request_is_killed_after_the_grace() {
    // The shell and what it starts ignore SIGTERM, as a wedged linker would.
    assert_build_and_compiler_stop("trap '' TERM;", Duration::from_millis(300)).await;
}

#[test]
fn a_drone_that_does_not_answer_gets_a_fix_for_why() {
    let error = |kind| AcquireError::Unavailable {
        path: PathBuf::from("/var/lib/borg/admission.sock"),
        source: std::io::Error::from(kind),
    };
    let denied = unavailable_fix(&error(std::io::ErrorKind::PermissionDenied));
    assert!(denied.contains("usermod -aG borg"), "{denied}");
    assert!(denied.contains("new login session"), "{denied}");
    let missing = unavailable_fix(&error(std::io::ErrorKind::NotFound));
    let start = if cfg!(target_os = "macos") {
        "launchctl kickstart"
    } else {
        "systemctl restart borg-drone"
    };
    assert!(missing.contains(start), "{missing}");
    for fix in [denied, missing] {
        assert!(fix.contains("BORG_CARGO_BYPASS=1"), "{fix}");
    }
}

#[test]
fn the_shim_answers_as_cargo_and_as_bargo() {
    for name in [
        "cargo",
        "bargo",
        "/home/u/.local/bin/cargo",
        "/opt/bin/bargo",
        "cargo.exe",
    ] {
        assert!(answers_as_cargo(Path::new(name)), "{name}");
    }
    for name in [
        "borg",
        "/usr/local/bin/borg",
        "cargo-slot",
        "bargo2",
        "rustc",
    ] {
        assert!(!answers_as_cargo(Path::new(name)), "{name}");
    }
}
