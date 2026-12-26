use super::*;

mod pacing;
#[cfg(borg_mono)]
mod replay;
mod reserve;
mod unit_demand;

const BLOCK: &str = r#"{
  "enabled": true, "max_drones": 3,
  "allowance": {"approved_by": "founder", "approval": "test", "expires_at": "2030-01-01T00:00:00Z"},
  "budget": {"drone_hours_per_day": 24, "drone_hours_per_month": 150},
  "scale_up": {"classes": ["heavy", "medium"], "weights": {"main": 3, "pr": 1},
               "min_weighted_unmet": 6, "sustained_secs": 600},
  "scale_down": {"idle_secs": 900},
  "gce": {"project": "p", "network": "borg-burst", "subnet": "borg-burst-usc1",
          "zones": ["us-central1-b", "us-central1-a"], "machine_type": "c2d-highcpu-56"}
}"#;

fn cfg() -> BurstSettings {
    serde_json::from_str(BLOCK).unwrap()
}

fn unmet(class: Class, scope: Scope, count: u32) -> Unmet {
    Unmet {
        class,
        scope,
        count,
    }
}

fn vm(drone: &str, zone: &str, created_at: i64) -> BurstVm {
    new_vm(
        drone.to_owned(),
        drone.replace("gcp", "borg"),
        zone.to_owned(),
        created_at,
    )
}

const TEMPLATE: &str = "projects/p/global/instanceTemplates/borg-burst-v1";

/// A live configuration: dry-run off with every provisioning input.
fn live_cfg() -> BurstSettings {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["dry_run"] = serde_json::json!(false);
    block["gce"]["credentials_path"] = serde_json::json!("/etc/borg/gce-sa.json");
    block["gce"]["queen_url"] = serde_json::json!("https://queen.example.test");
    block["gce"]["tailscale_oauth_path"] = serde_json::json!("/etc/borg/tailscale-oauth.json");
    block["gce"]["toolchain_script_path"] = serde_json::json!("/etc/borg/toolchain.sh");
    block["gce"]["instance_template"] = serde_json::json!(TEMPLATE);
    serde_json::from_value(block).unwrap()
}

fn drone(name: &str, alive: bool, leases: u32) -> ObservedDrone {
    ObservedDrone::new(name, alive, leases)
}

fn run(
    cfg: &BurstSettings,
    st: &mut BurstState,
    now: i64,
    unmet: &[Unmet],
    drones: &[ObservedDrone],
    vms: &[BurstVm],
) -> Plan {
    plan(
        cfg,
        st,
        &Observed {
            now,
            unmet,
            units: UnitBurstDemand::empty(),
            pinned: &[],
            idle: &[],
            scope_idle: &[],
            drones,
            vms,
            breakers: None,
        },
    )
}

/// Seconds within a day as a float, exactly.
fn secs_f64(s: i64) -> f64 {
    f64::from(i32::try_from(s).unwrap())
}

const T0: i64 = 1_800_000_000; // 2027-01-15, mid-day not required

fn sustained_heavy_demand(c: &BurstSettings) -> Plan {
    let mut st = BurstState::default();
    let need = [unmet(Class::Heavy, Scope::Main, 9)];
    run(c, &mut st, T0, &need, &[], &[]);
    run(c, &mut st, T0 + 600, &need, &[], &[])
}

#[test]
fn nothing_is_created_without_an_unexpired_allowance() {
    assert_eq!(sustained_heavy_demand(&live_cfg()).outcome, "create");

    let mut none = live_cfg();
    none.allowance = None;
    let p = sustained_heavy_demand(&none);
    assert_eq!(p.outcome, "no_allowance");
    assert!(p.reason.contains("no founder-approved"), "{}", p.reason);
    assert!(!p.actions.iter().any(|a| matches!(a, Action::Create { .. })));

    let mut expired = live_cfg();
    if let Some(a) = expired.allowance.as_mut() {
        a.expires_at = "2027-01-15T00:00:00Z".to_owned();
    }
    let p = sustained_heavy_demand(&expired);
    assert_eq!(p.outcome, "no_allowance");
    assert!(p.reason.contains("expired"), "{}", p.reason);
    assert!(!p.actions.iter().any(|a| matches!(a, Action::Create { .. })));
}

#[test]
fn an_expired_allowance_drains_the_drones_it_made() {
    let mut c = live_cfg();
    c.allowance = None;
    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-a", "us-central1-a", T0 - 60)];
    let p = run(&c, &mut st, T0, &[], &[drone("gcp-burst-a", true, 0)], &vms);
    assert!(p.actions.iter().any(|a| matches!(a, Action::Drain { .. })));
}

#[test]
fn a_malformed_allowance_is_rejected() {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["allowance"]["expires_at"] = serde_json::json!("tomorrow");
    let c: BurstSettings = serde_json::from_value(block.clone()).unwrap();
    assert!(c.validate().is_err());
    block["allowance"]["expires_at"] = serde_json::json!("2030-01-01T00:00:00Z");
    block["allowance"]["approval"] = serde_json::json!(" ");
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    assert!(c.validate().is_err());
}

#[test]
fn defaults_are_off_and_dry_run_and_validation_rejects_nonsense() {
    let c = cfg();
    assert!(c.dry_run && c.enabled);
    let off: BurstSettings =
        serde_json::from_str(&BLOCK.replace("\"enabled\": true,", "")).unwrap();
    assert!(!off.enabled);
    assert!(c.validate().is_ok());
    for (from, to) in [
        ("\"max_drones\": 3", "\"max_drones\": 0"),
        (
            "\"drone_hours_per_day\": 24",
            "\"drone_hours_per_day\": 200",
        ),
        ("\"min_weighted_unmet\": 6", "\"min_weighted_unmet\": 0"),
        ("\"idle_secs\": 900", "\"idle_secs\": 0"),
        (
            "\"zones\": [\"us-central1-b\", \"us-central1-a\"]",
            "\"zones\": []",
        ),
        ("\"pr\": 1", "\"pr\": 0, \"extra\": 1"),
        ("\"main\": 3", "\"deploy\": 3, \"main\": 3"),
    ] {
        let parsed = serde_json::from_str::<BurstSettings>(&BLOCK.replace(from, to));
        assert!(
            parsed.is_err() || parsed.unwrap().validate().is_err(),
            "{to}"
        );
    }
}

#[test]
fn spot_is_rejected_and_false_is_still_accepted() {
    let spot = |v: bool| {
        let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
        block["gce"]["spot"] = serde_json::json!(v);
        serde_json::from_value::<BurstSettings>(block).unwrap()
    };
    let err = spot(true).validate().unwrap_err();
    assert!(err.contains("gce.spot is not supported"), "{err}");
    assert!(spot(false).validate().is_ok());
    assert!(!cfg().gce.spot, "Spot is off when the key is absent");
}

#[test]
fn zones_must_be_in_the_data_region() {
    let zones = |z: &str| {
        serde_json::from_str::<BurstSettings>(&BLOCK.replace(
            "\"zones\": [\"us-central1-b\", \"us-central1-a\"]",
            &format!("\"zones\": {z}"),
        ))
        .unwrap()
        .validate()
    };
    assert!(
        zones(r#"["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]"#).is_ok()
    );
    for bad in [
        r#"["us-west1-b", "us-west1-a"]"#,
        r#"["us-central1-a", "us-west1-a"]"#,
        r#"["us-central1"]"#,
        r#"["us-central1-ab"]"#,
        r#"["central1-a"]"#,
    ] {
        let err = zones(bad).unwrap_err();
        assert!(err.contains("us-central1 zones"), "{bad}: {err}");
    }
    assert_eq!(zone_region("us-central1-f"), Some(DATA_REGION));
}

#[test]
fn live_burst_needs_the_instance_template() {
    let with = |enabled: bool, dry_run: bool, template: Option<&str>| {
        let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
        block["enabled"] = serde_json::json!(enabled);
        block["dry_run"] = serde_json::json!(dry_run);
        for (k, v) in [
            ("credentials_path", "/k.json"),
            ("queen_url", "https://q"),
            ("tailscale_oauth_path", "/ts.json"),
            ("toolchain_script_path", "/t.sh"),
        ] {
            block["gce"][k] = serde_json::json!(v);
        }
        if let Some(t) = template {
            block["gce"]["instance_template"] = serde_json::json!(t);
        }
        serde_json::from_value::<BurstSettings>(block)
            .unwrap()
            .validate()
    };
    let missing = with(true, false, None).unwrap_err();
    assert!(
        missing.contains("gce.instance_template is required"),
        "{missing}"
    );
    assert!(with(true, false, Some(TEMPLATE)).is_ok());
    // A queen with burst off, or simulating, still starts without one.
    assert!(with(false, false, None).is_ok());
    assert!(with(true, true, None).is_ok());
    // A malformed name or a template in another region is refused wherever it appears.
    for bad in [
        "borg-burst-v1",
        "projects/p/zones/us-central1-a/instances/vm",
        "projects/p/regions/us-west1/instanceTemplates/borg-burst-v1",
    ] {
        let e = with(false, true, Some(bad)).unwrap_err();
        assert!(e.contains("gce.instance_template"), "{bad}: {e}");
    }
    assert!(
        with(
            true,
            false,
            Some("projects/p/regions/us-central1/instanceTemplates/t")
        )
        .is_ok()
    );
}

#[test]
fn a_reusable_key_file_is_ignored_and_never_enough() {
    // An old config naming the shared key file still parses, but a live
    // queen needs the OAuth client: no reusable key goes into metadata.
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["dry_run"] = serde_json::json!(false);
    for (k, v) in [
        ("credentials_path", "/k.json"),
        ("queen_url", "https://q"),
        ("tailscale_authkey_path", "/ts.key"),
        ("toolchain_script_path", "/t.sh"),
    ] {
        block["gce"][k] = serde_json::json!(v);
    }
    let parsed: BurstSettings = serde_json::from_value(block).unwrap();
    let err = parsed.validate().unwrap_err();
    assert!(err.contains("tailscale_oauth_path"), "{err}");
}

#[test]
fn a_disabled_burst_needs_no_tailnet_oauth_client() {
    // The config a queen ran before the OAuth client existed: burst off,
    // not dry-run, the old shared key file. A newer binary must accept it,
    // or it can never install over that queen.
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["enabled"] = serde_json::json!(false);
    block["dry_run"] = serde_json::json!(false);
    for (k, v) in [
        ("credentials_path", "/k.json"),
        ("queen_url", "https://q"),
        ("tailscale_authkey_path", "/ts.key"),
        ("toolchain_script_path", "/t.sh"),
    ] {
        block["gce"][k] = serde_json::json!(v);
    }
    let parsed: BurstSettings = serde_json::from_value(block.clone()).unwrap();
    assert_eq!(parsed.validate(), Ok(()));
    // Turned on in the file, the same config needs the OAuth client again.
    block["enabled"] = serde_json::json!(true);
    block["gce"]["instance_template"] = serde_json::json!(TEMPLATE);
    let enabled: BurstSettings = serde_json::from_value(block).unwrap();
    let err = enabled.validate().unwrap_err();
    assert!(err.contains("tailscale_oauth_path"), "{err}");
    // Turned on at runtime instead, a create is refused before any VM exists.
    let refused = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(crate::tskey::mint_for_vm(parsed.gce(), "borg-burst-x"))
        .unwrap_err();
    assert!(
        refused.contains("tailscale_oauth_path is not set"),
        "{refused}"
    );
}

#[test]
fn live_mode_needs_every_provisioning_input() {
    let live = live_cfg();
    assert!(live.validate().is_ok() && live.live());
    assert!(!cfg().live(), "dry-run is never live");
    for missing in [
        "credentials_path",
        "queen_url",
        "tailscale_oauth_path",
        "toolchain_script_path",
    ] {
        let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
        block["dry_run"] = serde_json::json!(false);
        for (k, v) in [
            ("credentials_path", "/k.json"),
            ("queen_url", "https://q"),
            ("tailscale_oauth_path", "/ts.json"),
            ("toolchain_script_path", "/t.sh"),
        ] {
            if k != missing {
                block["gce"][k] = serde_json::json!(v);
            }
        }
        let parsed: BurstSettings = serde_json::from_value(block).unwrap();
        let err = parsed.validate().unwrap_err();
        assert!(err.contains(missing), "{missing}: {err}");
    }
    let mut bad_url = live_cfg();
    bad_url.gce.queen_url = Some("queen.example.test".to_owned());
    assert!(bad_url.validate().unwrap_err().contains("queen_url"));
    let mut bad_tag = live_cfg();
    bad_tag.gce.tailscale_tag = "borg-drone".to_owned();
    assert!(bad_tag.validate().unwrap_err().contains("tailscale_tag"));
}

#[test]
fn provisioning_inputs_parse_with_defaults_and_reject_unknown_keys() {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    let gce = block["gce"].as_object_mut().unwrap();
    gce.extend([
        ("spot".to_owned(), serde_json::json!(false)),
        ("boot_disk_gb".to_owned(), serde_json::json!(250)),
        ("boot_disk_type".to_owned(), serde_json::json!("pd-ssd")),
        (
            "image_family".to_owned(),
            serde_json::json!("custom-family"),
        ),
        (
            "image_project".to_owned(),
            serde_json::json!("custom-project"),
        ),
        (
            "credentials_path".to_owned(),
            serde_json::json!("/nonexistent/borg/credentials.json"),
        ),
    ]);
    let parsed: BurstSettings = serde_json::from_value(block.clone()).unwrap();
    parsed.validate().unwrap();
    assert!(!parsed.gce.spot);
    // The disk and image keys of older configs still load; the instance
    // template decides both.
    assert_eq!(
        parsed.gce.credentials_path,
        Some(PathBuf::from("/nonexistent/borg/credentials.json"))
    );

    let defaults = cfg();
    assert!(!defaults.gce.spot);
    assert_eq!(defaults.gce.credentials_path, None);
    assert_eq!(defaults.gce.tailscale_tag, "tag:borg-drone");
    assert_eq!(
        (defaults.gce.drone_max_vcpu, defaults.gce.drone_max_mem_mib),
        (52, 104_448)
    );
    assert!(
        defaults
            .gce
            .api_base
            .starts_with("https://compute.googleapis.com/")
    );

    block["gce"]["unknown_provisioning_input"] = serde_json::json!(true);
    let error = serde_json::from_value::<BurstSettings>(block.clone()).unwrap_err();
    assert!(error.to_string().contains("unknown field"), "{error}");
}

#[test]
fn live_drones_are_scrubbed_once_after_they_enroll_and_never_in_dry_run() {
    let live = live_cfg();
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 - 600)];
    let mut st = BurstState::default();
    assert!(
        run(
            &live,
            &mut st,
            T0,
            &[],
            &[drone("gcp-burst-qa", false, 0)],
            &vms
        )
        .actions
        .is_empty(),
        "not until it heartbeats"
    );
    let up = [drone("gcp-burst-qa", true, 0)];
    let p = run(&live, &mut st, T0, &[], &up, &vms);
    assert_eq!(
        p.actions,
        [Action::Scrub {
            drone: "gcp-burst-qa".to_owned()
        }]
    );
    let scrubbed = [BurstVm {
        scrubbed_at: Some(T0),
        ..vm("gcp-burst-qa", "us-central1-b", T0 - 600)
    }];
    assert!(
        run(&live, &mut st, T0 + 60, &[], &up, &scrubbed)
            .actions
            .is_empty()
    );
    let mut st = BurstState::default();
    assert!(
        run(&cfg(), &mut st, T0, &[], &up, &vms).actions.is_empty(),
        "simulated drones carry no secrets"
    );
}

#[test]
fn a_zone_whose_create_failed_is_skipped_while_another_is_open() {
    let c = cfg();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut st = BurstState::default();
    st.cool_zone(DEFAULT_POOL, "us-central1-b", T0 + ZONE_COOLDOWN_SECS);
    run(&c, &mut st, T0, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 600, &heavy, &[], &[]);
    assert_eq!(
        p.actions,
        [Action::Create {
            pool: DEFAULT_POOL.to_owned(),
            zone: "us-central1-a".to_owned()
        }]
    );
    // Every zone cooling down: the least loaded one is still tried.
    st.cool_zone(DEFAULT_POOL, "us-central1-a", T0 + ZONE_COOLDOWN_SECS);
    run(&c, &mut st, T0 + 700, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 1300, &heavy, &[], &[]);
    assert_eq!(
        p.actions,
        [Action::Create {
            pool: DEFAULT_POOL.to_owned(),
            zone: "us-central1-b".to_owned()
        }]
    );
    // Cooled off: back to the first listed zone.
    let mut st = BurstState::default();
    st.cool_zone(DEFAULT_POOL, "us-central1-b", T0 - 1);
    run(&c, &mut st, T0, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 600, &heavy, &[], &[]);
    assert_eq!(
        p.actions,
        [Action::Create {
            pool: DEFAULT_POOL.to_owned(),
            zone: "us-central1-b".to_owned()
        }]
    );
}

#[test]
fn creates_only_after_demand_is_sustained_and_keeps_the_clock() {
    let c = cfg();
    let mut st = BurstState::default();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)]; // weighted 6
    let p = run(&c, &mut st, T0, &heavy, &[], &[]);
    assert!(p.actions.is_empty() && p.demand.holds, "{}", p.reason);
    let p = run(&c, &mut st, T0 + 599, &heavy, &[], &[]);
    assert!(p.actions.is_empty(), "one second short");
    let p = run(&c, &mut st, T0 + 600, &heavy, &[], &[]);
    assert_eq!(
        p.actions,
        [Action::Create {
            pool: DEFAULT_POOL.to_owned(),
            zone: "us-central1-b".to_owned()
        }]
    );
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 + 600)];
    let p = run(&c, &mut st, T0 + 601, &heavy, &[], &vms);
    assert!(p.actions.is_empty(), "{}", p.reason);
    assert_eq!(p.outcome, "provisioning");
    // Enrolled, demand still holds: the next drone needs no new window.
    let up = [drone("gcp-burst-qa", true, 1)];
    let p = run(&c, &mut st, T0 + 900, &heavy, &up, &vms);
    assert_eq!(p.outcome, "create", "{}", p.reason);
    assert_eq!(p.actions.iter().filter(|a| a.kind() == "create").count(), 1);
}

#[test]
fn heavy_demand_creates_a_drone_per_ten_thresholds_up_to_max_drones() {
    // 2026-11-27 06:13Z: weight 704 against a threshold of 6, two drones
    // live and room for four, and the queen made one per 600s window.
    let mut c = cfg();
    c.max_drones = 6;
    c.budget.drone_hours_per_day = 1000.0;
    c.budget.drone_hours_per_month = 10_000.0;
    let creates = |queued: u32| {
        let mut st = BurstState::default();
        let jobs = [unmet(Class::Heavy, Scope::Main, queued)];
        run(&c, &mut st, T0, &jobs, &[], &[]);
        run(&c, &mut st, T0 + 600, &jobs, &[], &[])
            .actions
            .iter()
            .filter(|a| a.kind() == "create")
            .count()
    };
    assert_eq!(creates(2), 1, "weight 6: step");
    assert_eq!(creates(20), 1, "weight 60: ten thresholds, one drone");
    assert_eq!(creates(21), 2, "weight 63: past ten thresholds");
    assert_eq!(creates(60), 3, "weight 180");
    assert_eq!(creates(235), 6, "weight 705: capped at max_drones");
}

#[test]
fn pull_request_jobs_weigh_less_than_main_and_deploy_jobs_never_count() {
    let c = cfg();
    let mut st = BurstState::default();
    let five_pr = [unmet(Class::Heavy, Scope::Pr, 5)];
    assert!(!run(&c, &mut st, T0, &five_pr, &[], &[]).demand.holds);
    let six_pr = [unmet(Class::Medium, Scope::Pr, 6)];
    assert!(run(&c, &mut st, T0, &six_pr, &[], &[]).demand.holds);
    let main = [unmet(Class::Heavy, Scope::Main, 2)];
    assert!(run(&c, &mut st, T0, &main, &[], &[]).demand.holds);
    // Burst drones are shared trust: deploy work cannot run on them.
    let deploy = [unmet(Class::Heavy, Scope::Deploy, 50)];
    assert!(!run(&c, &mut st, T0, &deploy, &[], &[]).demand.holds);
    let light = [unmet(Class::Light, Scope::Main, 50)];
    assert!(
        !run(&c, &mut st, T0, &light, &[], &[]).demand.holds,
        "light is not counted"
    );
}

#[test]
fn free_slots_absorb_queued_jobs_before_they_count() {
    let c = cfg();
    let plan_with = |unmet: &[Unmet], idle_slots: u32| {
        let mut st = BurstState::default();
        let idle = [ClassIdle {
            class: Class::Heavy,
            idle_slots,
        }];
        plan(
            &c,
            &mut st,
            &Observed {
                now: T0,
                unmet,
                units: UnitBurstDemand::empty(),
                pinned: &[],
                idle: &idle,
                scope_idle: &[],
                drones: &[],
                vms: &[],
                breakers: None,
            },
        )
    };
    // Free slots that can take every queued job: nothing to burst for.
    let two = [unmet(Class::Heavy, Scope::Main, 2)];
    assert!(!plan_with(&two, 2).demand.holds);
    // Four main jobs and one free slot: three main jobs (weight 3) remain.
    let four = [unmet(Class::Heavy, Scope::Main, 4)];
    assert_eq!(plan_with(&four, 1).demand.weighted_unmet, 9);
    assert!(plan_with(&four, 1).demand.holds);
    assert!(plan_with(&four, 0).demand.holds);
}

#[test]
fn a_full_medium_lane_with_two_free_slots_still_bursts() {
    // Production 11/01 09:20Z: 24 medium slots, 2 free, 19 main and 13 pr
    // jobs queued. Weighted unmet was 0, so the queen never scaled up.
    let c = cfg();
    let mut st = BurstState::default();
    let queued = [
        unmet(Class::Medium, Scope::Main, 19),
        unmet(Class::Medium, Scope::Pr, 13),
    ];
    let idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 2,
    }];
    let p = plan(
        &c,
        &mut st,
        &Observed {
            now: T0,
            unmet: &queued,
            units: UnitBurstDemand::empty(),
            pinned: &[],
            idle: &idle,
            scope_idle: &[],
            drones: &[],
            vms: &[],
            breakers: None,
        },
    );
    // The two free slots absorb two pr jobs: 19*3 + 11*1.
    assert_eq!(p.demand.weighted_unmet, 68);
    assert!(p.demand.holds);
}

#[test]
fn idle_slots_only_absorb_jobs_of_scopes_their_drones_admit() {
    // Production 2026-12-05 21:00 PT: 34 idle slots, 19 of them on
    // deploy-only drones, against 36 unmet pull-request jobs. Counted as
    // idle for any scope they absorbed every job, so the pool never grew.
    let c = cfg();
    let queued = [unmet(Class::Medium, Scope::Pr, 36)];
    let idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 34,
    }];
    let scope_idle = [
        ScopeIdle {
            class: Class::Medium,
            scope: Scope::Pr,
            idle_slots: 15,
        },
        ScopeIdle {
            class: Class::Medium,
            scope: Scope::Deploy,
            idle_slots: 19,
        },
    ];
    let plan_with = |scope_idle: &[ScopeIdle]| {
        let mut st = BurstState::default();
        plan(
            &c,
            &mut st,
            &Observed {
                now: T0,
                unmet: &queued,
                units: UnitBurstDemand::empty(),
                pinned: &[],
                idle: &idle,
                scope_idle,
                drones: &[],
                vms: &[],
                breakers: None,
            },
        )
    };
    // Only the 15 slots that take pull-request work absorb: 21 jobs remain.
    let p = plan_with(&scope_idle);
    assert_eq!(p.demand.weighted_unmet, 21);
    assert!(p.demand.holds);
    // Without per-scope counts the class total absorbs them all.
    assert_eq!(plan_with(&[]).demand.weighted_unmet, 2);
}

#[test]
fn demand_that_flickers_restarts_the_sustained_window() {
    let c = cfg();
    let mut st = BurstState::default();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    run(&c, &mut st, T0, &heavy, &[], &[]);
    run(&c, &mut st, T0 + 300, &[], &[], &[]);
    run(&c, &mut st, T0 + 400, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 700, &heavy, &[], &[]);
    assert!(p.actions.is_empty(), "only 300s since demand returned");
}

#[test]
fn max_drones_counts_hand_made_drones_and_provisioning_blocks_more() {
    let c = cfg();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let by_hand = [
        drone("gcp-burst-3", true, 2),
        drone("gcp-burst-4", true, 2),
        drone("gcp-burst-5", true, 2),
    ];
    let mut st = BurstState::default();
    run(&c, &mut st, T0, &heavy, &by_hand, &[]);
    let p = run(&c, &mut st, T0 + 1000, &heavy, &by_hand, &[]);
    assert!(
        p.actions.is_empty() && p.reason.contains("max_drones"),
        "{}",
        p.reason
    );

    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 - 60)];
    run(&c, &mut st, T0, &heavy, &[], &vms);
    let p = run(&c, &mut st, T0 + 1000, &heavy, &[], &vms);
    assert!(
        p.actions.iter().all(|a| a.kind() != "create"),
        "{}",
        p.reason
    );
}

#[test]
fn zones_are_spread_and_step_limits_creates_per_pass() {
    let mut c = cfg();
    c.scale_up.as_mut().unwrap().step = 2;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut st = BurstState::default();
    run(&c, &mut st, T0, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 600, &heavy, &[], &[]);
    assert_eq!(
        p.actions,
        [
            Action::Create {
                pool: DEFAULT_POOL.to_owned(),
                zone: "us-central1-b".to_owned()
            },
            Action::Create {
                pool: DEFAULT_POOL.to_owned(),
                zone: "us-central1-a".to_owned()
            },
        ]
    );
}

#[test]
fn estimated_usd_budget_is_additional_to_vm_hour_limits() {
    let mut c = cfg();
    c.hourly_cost_usd = Some(2.0);
    c.budget.max_estimated_usd_per_day = Some(3.0);
    c.budget.max_estimated_usd_per_month = Some(8.0);
    assert!(c.validate().is_ok());

    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut st = BurstState::default();
    run(&c, &mut st, T0, &heavy, &[], &[]);
    let p = run(&c, &mut st, T0 + 600, &heavy, &[], &[]);
    assert_eq!(p.outcome, "no_headroom");
    assert!(
        p.actions.is_empty(),
        "two reserved hours cost $4, exceeding $3/day"
    );

    // Even when the hour budget permits work, a reached dollar cap
    // drains an already-running drone without deleting its live lease.
    let running = [vm("gcp-burst-qc", "us-central1-b", T0)];
    let busy = [drone("gcp-burst-qc", true, 1)];
    let mut st = BurstState::default();
    let p = run(&c, &mut st, T0 + 5400, &heavy, &busy, &running);
    assert!(p.over_budget);
    assert_eq!(
        p.actions,
        [Action::Drain {
            drone: "gcp-burst-qc".to_owned(),
            why: "budget spent"
        }]
    );
    let v = view(&c, &st, &running, &p, T0 + 5400);
    assert_eq!(v.budget.max_estimated_usd_per_day, Some(3.0));
    assert_eq!(v.budget.max_estimated_usd_per_month, Some(8.0));
}

#[test]
fn estimated_usd_budget_rejects_partial_nonfinite_or_reversed_limits() {
    let mut c = cfg();
    c.budget.max_estimated_usd_per_day = Some(5.0);
    assert!(c.validate().is_err(), "one limit is not sufficient");
    c.budget.max_estimated_usd_per_month = Some(4.0);
    assert!(c.validate().is_err(), "day cannot exceed month");
    c.budget.max_estimated_usd_per_month = Some(20.0);
    assert!(c.validate().is_ok());
    c.budget.max_estimated_usd_per_day = Some(f64::NAN);
    assert!(c.validate().is_err(), "NaN cannot bypass a limit");
}

#[test]
fn budget_headroom_blocks_creation_and_a_spent_budget_drains_everything() {
    let mut c = cfg();
    c.budget.drone_hours_per_day = 3.0;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let day = T0 - T0.rem_euclid(86_400);
    // A drone ran 1.5h today and ended: 1.5 spent + 2.0 reserve > 3.
    let past = [BurstVm {
        ended_at: Some(day + 5400),
        ..vm("gcp-burst-qa", "us-central1-b", day)
    }];
    let mut st = BurstState::default();
    run(&c, &mut st, day + 7200, &heavy, &[], &past);
    let p = run(&c, &mut st, day + 7200 + 600, &heavy, &[], &past);
    assert!(
        p.actions.is_empty() && p.outcome == "no_headroom",
        "{}",
        p.reason
    );
    // Nothing spent: 2.0 reserve <= 3, one drone.
    let mut st = BurstState::default();
    run(&c, &mut st, day + 7200, &heavy, &[], &[]);
    let p = run(&c, &mut st, day + 7200 + 600, &heavy, &[], &[]);
    assert_eq!(p.actions.len(), 1);
    // A live drone needs its reserve too: 0.5 spent + 2 * 2.0 > 4.
    c.budget.drone_hours_per_day = 4.0;
    let live_vm = [vm("gcp-burst-qc", "us-central1-b", day + 7200)];
    let up = [drone("gcp-burst-qc", true, 2)];
    let mut st = BurstState::default();
    run(&c, &mut st, day + 7200 + 1200, &heavy, &up, &live_vm);
    let p = run(&c, &mut st, day + 7200 + 1800, &heavy, &up, &live_vm);
    assert!(
        p.actions.is_empty() && p.outcome == "no_headroom",
        "{}",
        p.reason
    );

    // Spent: a busy drone is drained but not deleted.
    let running = [vm("gcp-burst-qb", "us-central1-b", day)];
    let busy = [drone("gcp-burst-qb", true, 1)];
    let mut st = BurstState::default();
    let p = run(&c, &mut st, day + 5 * 3600, &heavy, &busy, &running);
    assert!(p.over_budget);
    assert_eq!(
        p.actions,
        [Action::Drain {
            drone: "gcp-burst-qb".to_owned(),
            why: "budget spent"
        }]
    );
}

#[test]
fn spend_is_split_by_utc_day_and_month_and_capped_at_the_maximum_run() {
    use time::macros::datetime;
    let feb1 = datetime!(2027-02-01 00:00 UTC).unix_timestamp();
    let jan31_22 = feb1 - 2 * 3600;
    let max_run = 12 * 3600;
    // Ran 2027-01-31 22:00Z to 2027-02-01 02:00Z: 2h in February's first day.
    let v = [BurstVm {
        ended_at: Some(feb1 + 2 * 3600),
        ..vm("gcp-burst-qa", "z", jan31_22)
    }];
    assert_eq!(windows(feb1 + 3 * 3600), (feb1, feb1));
    let s = spend(&v, max_run, feb1 + 3 * 3600);
    assert!((s.day_hours - 2.0).abs() < 1e-9, "{s:?}");
    assert!(
        (s.month_hours - 2.0).abs() < 1e-9,
        "January is not billed to February: {s:?}"
    );
    // Seen from January 31st, all 4h fall in that day and month.
    let s = spend(&v, max_run, feb1 - 60);
    assert!(
        (s.day_hours - (2.0 - 1.0 / 60.0)).abs() < 1e-9,
        "billed to now: {s:?}"
    );
    let jan15 = datetime!(2027-01-15 00:00 UTC).unix_timestamp();
    let s = spend(&v, max_run, jan15);
    assert!(
        s.day_hours.abs() < 1e-9 && s.month_hours.abs() < 1e-9,
        "not started yet: {s:?}"
    );
    // A VM with no end is billed to now, never past created + max_run.
    let open = [vm("gcp-burst-qb", "z", feb1)];
    let s = spend(&open, max_run, feb1 + 20 * 3600);
    assert!((s.day_hours - 12.0).abs() < 1e-9, "{s:?}");
    assert!((s.month_hours - 12.0).abs() < 1e-9, "{s:?}");
}

#[test]
fn prune_keeps_only_vms_that_count_toward_this_month() {
    use time::macros::datetime;
    let feb1 = datetime!(2027-02-01 00:00 UTC).unix_timestamp();
    let max_run = 12 * 3600;
    let mut vms = vec![
        BurstVm {
            ended_at: Some(feb1 - 3600),
            ..vm("gcp-burst-old", "z", feb1 - 7200)
        },
        vm("gcp-burst-expired", "z", feb1 - max_run - 1),
        vm("gcp-burst-straddles", "z", feb1 - 3600),
        BurstVm {
            ended_at: Some(feb1 + 60),
            ..vm("gcp-burst-ended", "z", feb1)
        },
    ];
    prune(&mut vms, max_run, feb1 + 3600);
    let names: Vec<&str> = vms.iter().map(|v| v.drone.as_str()).collect();
    assert_eq!(names, ["gcp-burst-straddles", "gcp-burst-ended"]);
}

#[test]
fn never_enrolled_lists_only_vms_that_ended_without_a_heartbeat() {
    let now = 1_793_374_945;
    let vms = vec![
        // Booted, never heartbeated, deleted at the grace period: listed.
        BurstVm {
            ended_at: Some(now - 600),
            ..vm("gcp-burst-a", "us-central1-b", now - 600 - 1500)
        },
        // Enrolled (scrubbed), later went silent: not listed.
        BurstVm {
            ended_at: Some(now - 300),
            scrubbed_at: Some(now - 3000),
            enrolled_at: Some(now - 3000),
            ..vm("gcp-burst-b", "us-central1-a", now - 4000)
        },
        // Drained and deleted normally: not listed.
        BurstVm {
            ended_at: Some(now - 200),
            draining_at: Some(now - 900),
            scrubbed_at: Some(now - 9000),
            ..vm("gcp-burst-c", "us-central1-a", now - 10_000)
        },
        // The create failed outright in its own pass: no VM booted.
        BurstVm {
            ended_at: Some(now - 100),
            ..vm("gcp-burst-d", "us-central1-c", now - 100)
        },
        // Still provisioning: not ended.
        vm("gcp-burst-e", "us-central1-b", now - 60),
        // Ended more than a day ago: aged out.
        BurstVm {
            ended_at: Some(now - NEVER_ENROLLED_WINDOW_SECS - 1),
            ..vm(
                "gcp-burst-f",
                "us-central1-b",
                now - NEVER_ENROLLED_WINDOW_SECS - 2000,
            )
        },
    ];
    let listed = never_enrolled(&vms, false, now);
    assert_eq!(
        listed,
        vec![NeverEnrolled {
            drone: "gcp-burst-a".to_owned(),
            vm: "borg-burst-a".to_owned(),
            zone: "us-central1-b".to_owned(),
            created_at: now - 2100,
            ended_at: now - 600,
            bootstrap_stage: None,
        }]
    );
    assert!(never_enrolled(&vms, true, now).is_empty());
}

#[test]
fn new_names_never_repeat_one_already_taken() {
    let taken = ["gcp-burst-q1", "gcp-burst-q1-1"];
    assert_eq!(
        new_name("gcp-burst-", 60, |n| taken.contains(&n)),
        "gcp-burst-q1-2"
    );
    assert_eq!(
        new_name("gcp-burst-", 120, |n| taken.contains(&n)),
        "gcp-burst-q2"
    );
}

#[test]
fn an_idle_drone_is_drained_then_deleted_on_a_later_pass_and_never_while_busy() {
    let c = cfg();
    let mut vms = vec![vm("gcp-burst-qa", "us-central1-b", T0 - 7200)];
    let idle = [drone("gcp-burst-qa", true, 0)];
    let mut st = BurstState::default();
    assert!(run(&c, &mut st, T0, &[], &idle, &vms).actions.is_empty());
    assert!(
        run(&c, &mut st, T0 + 899, &[], &idle, &vms)
            .actions
            .is_empty()
    );
    let p = run(&c, &mut st, T0 + 900, &[], &idle, &vms);
    assert_eq!(
        p.actions,
        [Action::Drain {
            drone: "gcp-burst-qa".to_owned(),
            why: "idle"
        }]
    );
    apply_simulated(&c, &mut vms, &p.actions, T0 + 900);
    // Same pass time: not deleted yet.
    let p = run(&c, &mut st, T0 + 900, &[], &idle, &vms);
    assert!(p.actions.is_empty());
    // A lease slipped in: it stays.
    let busy = [drone("gcp-burst-qa", true, 1)];
    let p = run(&c, &mut st, T0 + 910, &[], &busy, &vms);
    assert!(p.actions.is_empty(), "never delete a drone with a lease");
    let p = run(&c, &mut st, T0 + 920, &[], &idle, &vms);
    assert_eq!(
        p.actions,
        [Action::Delete {
            drone: "gcp-burst-qa".to_owned(),
            why: "drained and empty"
        }]
    );
}

#[test]
fn a_busy_drone_never_goes_idle_and_demand_resets_the_idle_clock() {
    let c = cfg();
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 - 7200)];
    let mut st = BurstState::default();
    let busy = [drone("gcp-burst-qa", true, 1)];
    for t in [0, 500, 1000, 5000] {
        assert!(
            run(&c, &mut st, T0 + t, &[], &busy, &vms)
                .actions
                .is_empty()
        );
    }
    let idle = [drone("gcp-burst-qa", true, 0)];
    run(&c, &mut st, T0 + 6000, &[], &idle, &vms);
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    run(&c, &mut st, T0 + 6800, &heavy, &idle, &vms);
    let p = run(&c, &mut st, T0 + 7000, &[], &idle, &vms);
    assert!(
        p.actions.is_empty(),
        "idle clock restarted by demand: {:?}",
        p.actions
    );
}

#[test]
fn a_drain_interrupted_before_its_marker_is_adopted_and_undrained_on_demand() {
    let c = cfg();
    // The queen quarantined the drone, then stopped before saving the
    // VM records: the drone is quarantined and its VM has no marker.
    let mut vms = [
        vm("gcp-burst-qa", "us-central1-b", T0 - 7200),
        vm("gcp-burst-qb", "us-central1-b", T0 - 7200),
    ];
    adopt_interrupted_drains(
        &mut vms,
        [
            ("gcp-burst-qa", "burst: idle"),
            ("gcp-burst-qb", "operator: disk check"),
        ],
        T0,
    );
    assert_eq!(vms[0].draining_at, Some(T0));
    assert_eq!(
        vms[1].draining_at, None,
        "an operator quarantine is not a drain"
    );
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let fleet = [
        drone("gcp-burst-qa", true, 0),
        drone("gcp-burst-qb", true, 1),
    ];
    let p = run(&c, &mut BurstState::default(), T0 + 1, &heavy, &fleet, &vms);
    assert_eq!(
        p.actions,
        [Action::Undrain {
            drone: "gcp-burst-qa".to_owned()
        }]
    );
}

#[test]
fn a_drained_drone_returns_to_service_if_demand_comes_back() {
    let c = cfg();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let draining = [BurstVm {
        draining_at: Some(T0 - 30),
        ..vm("gcp-burst-qa", "us-central1-b", T0 - 7200)
    }];
    let idle = [drone("gcp-burst-qa", true, 0)];
    let mut st = BurstState::default();
    let p = run(&c, &mut st, T0, &heavy, &idle, &draining);
    assert_eq!(
        p.actions,
        [Action::Undrain {
            drone: "gcp-burst-qa".to_owned()
        }]
    );
}

#[test]
fn a_drone_near_its_maximum_run_time_is_retired_not_replaced_without_demand() {
    let c = cfg();
    let old = [vm("gcp-burst-qa", "us-central1-b", T0 - (12 * 3600 - 1700))];
    let busy = [drone("gcp-burst-qa", true, 3)];
    let mut st = BurstState::default();
    let p = run(&c, &mut st, T0, &[], &busy, &old);
    assert_eq!(
        p.actions,
        [Action::Drain {
            drone: "gcp-burst-qa".to_owned(),
            why: "near its maximum run time"
        }]
    );
    assert!(p.actions.iter().all(|a| a.kind() != "create"));
}

#[test]
fn a_retiring_drone_is_replaced_while_it_drains_when_demand_holds() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut vms = vec![vm("gcp-burst-qa", "us-central1-b", T0 - (12 * 3600 - 1700))];
    let busy = [drone("gcp-burst-qa", true, 3)];
    let mut st = BurstState {
        demand_since: [(DEFAULT_POOL.to_owned(), T0 - 600)].into(),
        ..BurstState::default()
    };
    // The pass that retires the only allowed drone also creates its
    // replacement: the retiring drone holds no place under the cap.
    let p = run(&c, &mut st, T0, &heavy, &busy, &vms);
    assert_eq!(
        p.actions.iter().map(Action::kind).collect::<Vec<_>>(),
        ["drain", "create"],
        "{:?}",
        p.actions
    );
    assert_eq!(p.outcome, "create");
    apply_simulated(&c, &mut vms, &p.actions, T0);
    assert_eq!(vms.len(), 2);
    let replacement = vms[1].drone.clone();

    // While the replacement provisions and the old drone still runs
    // its leases, nothing more is created.
    let p = run(&c, &mut st, T0 + 60, &heavy, &busy, &vms);
    assert_eq!(p.outcome, "provisioning");
    assert!(p.actions.is_empty(), "{:?}", p.actions);

    // Once the replacement serves, it is the one drone the cap allows,
    // however long demand has held.
    let both = [drone("gcp-burst-qa", true, 1), drone(&replacement, true, 4)];
    let p = run(&c, &mut st, T0 + 1200, &heavy, &both, &vms);
    assert_eq!(p.outcome, "at_max_drones");
    assert!(p.actions.iter().all(|a| a.kind() != "create"));

    // The old drone is deleted when it holds no lease, as before.
    let emptied = [drone("gcp-burst-qa", true, 0), drone(&replacement, true, 4)];
    let p = run(&c, &mut st, T0 + 1260, &heavy, &emptied, &vms);
    assert_eq!(
        p.actions,
        [Action::Delete {
            drone: "gcp-burst-qa".to_owned(),
            why: "drained and empty"
        }]
    );
}

#[test]
fn a_drone_drained_for_idleness_still_holds_its_place_under_the_cap() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    // Drained for idleness and not near its maximum run time: demand
    // returns it to service, so it is not replaced.
    let draining = [BurstVm {
        draining_at: Some(T0 - 30),
        ..vm("gcp-burst-qa", "us-central1-b", T0 - 7200)
    }];
    let idle = [drone("gcp-burst-qa", true, 0)];
    let mut st = BurstState {
        demand_since: [(DEFAULT_POOL.to_owned(), T0 - 600)].into(),
        ..BurstState::default()
    };
    let p = run(&c, &mut st, T0, &heavy, &idle, &draining);
    assert_eq!(
        p.actions,
        [Action::Undrain {
            drone: "gcp-burst-qa".to_owned()
        }]
    );
    assert_eq!(p.outcome, "at_max_drones");
}

#[test]
fn a_retiring_drone_is_not_replaced_once_the_budget_lacks_headroom() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 - (12 * 3600 - 1700))];
    let busy = [drone("gcp-burst-qa", true, 3)];
    // The retiring drone still counts toward the budget: a day budget
    // with room for its own reserve and not for a second drone's refuses
    // the replacement.
    let (day_start, _) = windows(T0);
    let spent_today = secs_f64(T0 - day_start.max(vms[0].created_at)) / 3600.0;
    c.budget.drone_hours_per_day = spent_today + 1.5 * c.budget.reserve_hours;
    let mut st = BurstState {
        demand_since: [(DEFAULT_POOL.to_owned(), T0 - 600)].into(),
        ..BurstState::default()
    };
    let p = run(&c, &mut st, T0, &heavy, &busy, &vms);
    assert_eq!(p.outcome, "no_headroom", "{}", p.reason);
    assert!(p.actions.iter().all(|a| a.kind() != "create"));
}

#[test]
fn a_vm_that_never_enrolled_is_deleted_after_the_grace_period() {
    let c = cfg();
    let vms = [vm("gcp-burst-qa", "us-central1-b", T0 - 1600)];
    let mut st = BurstState::default();
    let p = run(&c, &mut st, T0, &[], &[], &vms);
    assert_eq!(
        p.actions,
        [Action::Delete {
            drone: "gcp-burst-qa".to_owned(),
            why: "never enrolled or gone silent"
        }]
    );
    // The same VM with a lease on record is left for the queen to reap.
    let held = [drone("gcp-burst-qa", false, 1)];
    assert!(run(&c, &mut st, T0, &[], &held, &vms).actions.is_empty());
}

#[test]
fn dry_run_simulates_the_fleet_and_stops_at_the_cap() {
    let c = cfg();
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut st = BurstState::default();
    let mut vms: Vec<BurstVm> = Vec::new();
    let mut creates = 0;
    for step in 0..400 {
        let now = T0 + step * 60;
        let drones: Vec<ObservedDrone> = vms
            .iter()
            .map(|v| {
                ObservedDrone::new(
                    v.drone.clone(),
                    now - v.created_at >= SIMULATED_PROVISION_SECS,
                    0,
                )
            })
            .collect();
        let p = run(&c, &mut st, now, &heavy, &drones, &vms);
        creates += p.actions.iter().filter(|a| a.kind() == "create").count();
        apply_simulated(&c, &mut vms, &p.actions, now);
    }
    assert_eq!(creates, 3, "the cap holds while demand persists");
    assert_eq!(vms.len(), 3);
    let names: std::collections::BTreeSet<_> = vms.iter().map(|v| &v.drone).collect();
    assert_eq!(names.len(), 3, "names are unique");
}

/// The three pools of the 12/05 plan: shared heavy and medium, light, and
/// a deploy-only pool for deploy jobs of every class.
const POOLS: &str = r#"{
  "enabled": true, "max_drones": 8,
  "allowance": {"approved_by": "founder", "approval": "test", "expires_at": "2030-01-01T00:00:00Z"},
  "budget": {"drone_hours_per_day": 200, "drone_hours_per_month": 5000,
             "max_estimated_usd_per_day": 150, "max_estimated_usd_per_month": 3500},
  "scale_down": {"idle_secs": 900},
  "gce": {"project": "p", "network": "borg-burst", "subnet": "borg-burst-usc1",
          "zones": ["us-central1-a", "us-central1-b"], "zone_policy": "ordered"},
  "pools": [
    {"name": "shared", "vm_prefix": "borg-burst-", "drone_prefix": "gcp-burst-",
     "instance_template": "projects/p/global/instanceTemplates/borg-shared-v1",
     "machine_type": "n2d-standard-16", "max_drones": 4, "hourly_cost_usd": 0.68,
     "trust": "shared", "drone_max_vcpu": 14, "drone_max_mem_mib": 57344,
     "scale_up": {"classes": ["heavy", "medium"], "weights": {"main": 3, "pr": 1},
                  "min_weighted_unmet": 6, "sustained_secs": 600}},
    {"name": "light", "vm_prefix": "borg-light-", "drone_prefix": "gcp-light-",
     "instance_template": "projects/p/global/instanceTemplates/borg-light-v1",
     "machine_type": "e2-standard-4", "max_drones": 3, "hourly_cost_usd": 0.14,
     "trust": "shared", "drone_max_vcpu": 3, "drone_max_mem_mib": 12288,
     "scale_up": {"classes": ["light"], "weights": {"main": 3, "pr": 1},
                  "min_weighted_unmet": 6, "sustained_secs": 600}},
    {"name": "deploy", "vm_prefix": "borg-deploy-", "drone_prefix": "gcp-deploy-",
     "instance_template": "projects/p/global/instanceTemplates/borg-deploy-v1",
     "machine_type": "n2d-standard-16", "max_drones": 2, "hourly_cost_usd": 0.68,
     "trust": "deploy-only", "drone_max_vcpu": 14, "drone_max_mem_mib": 57344,
     "extra_labels": ["gcp-usc1"],
     "scale_up": {"classes": ["light", "medium", "heavy"],
                  "weights": {"deploy": 3, "main": 0, "pr": 0},
                  "min_weighted_unmet": 3, "sustained_secs": 300}}
  ]
}"#;

fn pools_cfg() -> BurstSettings {
    let c: BurstSettings = serde_json::from_str(POOLS).unwrap();
    c.validate().unwrap();
    c
}

/// `POOLS` with `edit` applied to its JSON, validated.
fn pools_with(edit: impl FnOnce(&mut serde_json::Value)) -> Result<BurstSettings, String> {
    let mut v: serde_json::Value = serde_json::from_str(POOLS).unwrap();
    edit(&mut v);
    let c: BurstSettings = serde_json::from_value(v).map_err(|e| e.to_string())?;
    c.validate().map(|()| c)
}

fn created(p: &Plan) -> Vec<(&str, &str)> {
    p.actions
        .iter()
        .filter_map(|a| match a {
            Action::Create { pool, zone } => Some((pool.as_str(), zone.as_str())),
            _ => None,
        })
        .collect()
}

fn run_pinned(
    cfg: &BurstSettings,
    st: &mut BurstState,
    now: i64,
    unmet: &[Unmet],
    pinned: &[PinnedUnmet],
    vms: &[BurstVm],
) -> Plan {
    plan(
        cfg,
        st,
        &Observed {
            now,
            unmet,
            units: UnitBurstDemand::empty(),
            pinned,
            idle: &[],
            scope_idle: &[],
            drones: &[],
            vms,
            breakers: None,
        },
    )
}

/// Two passes `sustained` apart with the same demand: the second plan.
fn sustained(
    cfg: &BurstSettings,
    unmet: &[Unmet],
    pinned: &[PinnedUnmet],
    vms: &[BurstVm],
) -> Plan {
    let mut st = BurstState::default();
    run_pinned(cfg, &mut st, T0, unmet, pinned, vms);
    run_pinned(cfg, &mut st, T0 + 600, unmet, pinned, vms)
}

#[test]
fn pools_parse_with_defaults_and_the_single_pool_is_unchanged() {
    let c = pools_cfg();
    let pools = c.pools();
    assert_eq!(
        pools.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        ["shared", "light", "deploy"]
    );
    let deploy = &pools[2];
    assert_eq!(deploy.trust, Trust::DeployOnly);
    assert_eq!(
        deploy.zones,
        ["us-central1-a", "us-central1-b"],
        "gce.zones by default"
    );
    assert_eq!(deploy.extra_labels, ["gcp-usc1"]);
    assert_eq!(c.pool_labels(), ["gcp-usc1"]);
    assert_eq!(c.gce.zone_policy, ZonePolicy::Ordered);

    let single = cfg().pools();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].name, DEFAULT_POOL);
    assert_eq!(single[0].trust, Trust::Shared);
    assert_eq!(
        (
            single[0].drone_prefix.as_str(),
            single[0].vm_prefix.as_str()
        ),
        ("gcp-burst-", "borg-burst-")
    );
    assert_eq!(single[0].max_drones, 3);
    assert_eq!(
        cfg().gce.zone_policy,
        ZonePolicy::Spread,
        "spread by default"
    );
}

#[test]
fn pool_validation_rejects_overlap_wrong_trust_weights_and_stray_top_level_fields() {
    use serde_json::json;
    let err = |edit: &dyn Fn(&mut serde_json::Value)| pools_with(edit).unwrap_err();
    // The shared and light pools would both scale up for main light jobs.
    let e = err(&|v| v["pools"][1]["scale_up"]["classes"] = json!(["light", "medium"]));
    assert!(e.contains("both scale up for medium"), "{e}");
    // A shared pool cannot take deploy jobs, so they may not weigh.
    let e = err(&|v| v["pools"][0]["scale_up"]["weights"]["deploy"] = json!(3));
    assert!(e.contains("never take them"), "{e}");
    // Nor a deploy-only pool main jobs.
    let e = err(&|v| v["pools"][2]["scale_up"]["weights"]["main"] = json!(1));
    assert!(e.contains("deploy-only drones never take them"), "{e}");
    // A class with zero weight for a scope does not claim it: a pr-only
    // pool for medium pull requests beside a deploy pool for medium.
    assert!(
        pools_with(|v| {
            v["pools"][0]["scale_up"]["classes"] = json!(["heavy"]);
            v["pools"][1]["scale_up"]["classes"] = json!(["light", "medium"]);
            v["pools"][1]["trust"] = json!("pr-only");
            v["pools"][1]["scale_up"]["weights"] = json!({"main": 0, "pr": 1});
            v["pools"][0]["scale_up"]["weights"] = json!({"main": 3, "pr": 0});
        })
        .is_ok()
    );
    let e = err(&|v| v["pools"][1]["drone_prefix"] = json!("gcp-burst-light-"));
    assert!(e.contains("overlapping"), "{e}");
    let e = err(&|v| v["pools"][1]["vm_prefix"] = json!("borg-burst-"));
    assert!(e.contains("overlapping"), "{e}");
    let e = err(&|v| v["pools"][1]["name"] = json!("shared"));
    assert!(e.contains("two pools"), "{e}");
    let e = err(&|v| v["pools"][1]["zones"] = json!(["us-east1-b"]));
    assert!(e.contains("us-central1"), "{e}");
    let e = err(&|v| {
        v["pools"][1]["instance_template"] =
            json!("projects/p/regions/us-east1/instanceTemplates/t");
    });
    assert!(e.contains("global or a us-central1"), "{e}");
    let e = err(&|v| v["pools"][1]["extra_labels"] = json!(["no spaces"]));
    assert!(e.contains("not a valid runner label"), "{e}");
    let e = err(&|v| v["gce"]["spot"] = json!(true));
    assert!(e.contains("Spot"), "{e}");
    assert!(
        pools_with(|v| v["pools"][0]["trust"] = json!("trusted")).is_err(),
        "unknown trust"
    );
    assert!(pools_with(|v| v["pools"] = json!([])).is_err());
    for (key, value) in [
        ("drone_prefix", json!("gcp-burst-")),
        ("hourly_cost_usd", json!(1.0)),
        (
            "scale_up",
            json!({"classes": ["heavy"], "weights": {"main": 1, "pr": 1},
                   "min_weighted_unmet": 1, "sustained_secs": 1}),
        ),
    ] {
        let e = err(&|v| v[key] = value.clone());
        assert!(e.contains("set per pool"), "{key}: {e}");
    }
    for key in ["machine_type", "vm_prefix", "instance_template"] {
        let e = err(&|v| v["gce"][key] = json!("projects/p/global/instanceTemplates/x"));
        assert!(e.contains("set per pool"), "{key}: {e}");
    }
    // The single pool keeps shared trust: no deploy weight.
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["scale_up"]["weights"]["deploy"] = json!(3);
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    assert!(c.validate().unwrap_err().contains("never take them"));
}

#[test]
fn deploy_demand_creates_only_deploy_pool_drones_and_heavy_only_shared_ones() {
    let c = pools_cfg();
    let deploy = sustained(
        &c,
        &[
            unmet(Class::Medium, Scope::Deploy, 2),
            unmet(Class::Heavy, Scope::Deploy, 1),
        ],
        &[],
        &[],
    );
    assert_eq!(created(&deploy), [("deploy", "us-central1-a")]);
    assert_eq!(deploy.pools[0].outcome, "no_demand");
    assert_eq!(
        deploy.pools[0].demand.weighted_unmet, 0,
        "shared never counts deploy"
    );
    assert_eq!(deploy.pools[2].demand.weighted_unmet, 9);

    let heavy = sustained(&c, &[unmet(Class::Heavy, Scope::Main, 9)], &[], &[]);
    assert_eq!(created(&heavy), [("shared", "us-central1-a")]);
    assert_eq!(
        heavy.pools[2].demand.weighted_unmet, 0,
        "deploy never counts main"
    );
    assert_eq!(
        heavy.pools[1].demand.weighted_unmet, 0,
        "light never counts heavy"
    );

    let light = sustained(&c, &[unmet(Class::Light, Scope::Pr, 6)], &[], &[]);
    assert_eq!(created(&light), [("light", "us-central1-a")]);

    // Each pool counts only its own VMs: a live shared drone does not
    // stop the deploy pool, and the names follow the pool.
    let busy = [vm("gcp-burst-a", "us-central1-a", T0 - 60)];
    let p = sustained(&c, &[unmet(Class::Heavy, Scope::Deploy, 1)], &[], &busy);
    assert_eq!(p.pools[0].drones.provisioning, 1);
    assert_eq!(created(&p), [("deploy", "us-central1-a")]);
    let mut vms = Vec::new();
    apply_simulated(&c, &mut vms, &p.actions, T0);
    assert!(vms[0].drone.starts_with("gcp-deploy-") && vms[0].vm.starts_with("borg-deploy-"));
}

#[test]
fn a_pinned_deploy_job_creates_a_vm_only_in_the_pool_with_its_label() {
    let c = pools_cfg();
    let pinned = [PinnedUnmet {
        labels: ["gcp-usc1".to_owned()].into(),
        unmet: unmet(Class::Medium, Scope::Deploy, 1),
    }];
    let p = sustained(&c, &[], &pinned, &[]);
    assert_eq!(created(&p), [("deploy", "us-central1-a")]);
    assert_eq!(p.pools[2].demand.weighted_unmet, 3);

    // A label no pool carries counts for none, even in the right class.
    let other = [PinnedUnmet {
        labels: ["highmem".to_owned()].into(),
        unmet: unmet(Class::Medium, Scope::Deploy, 5),
    }];
    let p = sustained(&c, &[], &other, &[]);
    assert!(created(&p).is_empty());
    assert!(p.pools.iter().all(|pp| pp.demand.weighted_unmet == 0));

    // Pinned main jobs carrying the label weigh nothing for the
    // deploy-only pool and are not the shared pool's either.
    let main = [PinnedUnmet {
        labels: ["gcp-usc1".to_owned()].into(),
        unmet: unmet(Class::Heavy, Scope::Main, 9),
    }];
    let p = sustained(&c, &[], &main, &[]);
    assert!(created(&p).is_empty(), "{:?}", p.actions);
}

#[test]
fn the_budget_is_shared_across_pools_at_each_pools_rate() {
    // 2 h reserved per drone: a 0.68 drone reserves $1.36, a 0.14 one $0.28.
    let c = pools_with(|v| {
        v["budget"]["max_estimated_usd_per_day"] = serde_json::json!(3.01);
    })
    .unwrap();
    let demand = [
        unmet(Class::Heavy, Scope::Main, 9),
        unmet(Class::Heavy, Scope::Deploy, 3),
        unmet(Class::Light, Scope::Main, 6),
    ];
    // In config order: shared $1.36, light $1.64, deploy $3.00 in all.
    let p = sustained(&c, &demand, &[], &[]);
    assert_eq!(
        created(&p)
            .iter()
            .map(|(pool, _)| *pool)
            .collect::<Vec<_>>(),
        ["shared", "light", "deploy"]
    );
    let c = pools_with(|v| {
        v["budget"]["max_estimated_usd_per_day"] = serde_json::json!(2.9);
    })
    .unwrap();
    let p = sustained(&c, &demand, &[], &[]);
    assert_eq!(
        created(&p)
            .iter()
            .map(|(pool, _)| *pool)
            .collect::<Vec<_>>(),
        ["shared", "light"],
        "the deploy pool found no headroom left by the others"
    );
    assert_eq!(p.pools[2].outcome, "no_headroom");

    // Spend is each VM's hours at its own pool's rate: 10 h of a shared
    // drone ($6.80) and 10 h of a light one ($1.40).
    let vms = [
        BurstVm {
            ended_at: Some(T0),
            ..vm("gcp-burst-a", "us-central1-a", T0 - 36_000)
        },
        BurstVm {
            ended_at: Some(T0),
            ..vm("gcp-light-a", "us-central1-a", T0 - 36_000)
        },
    ];
    let usd = spend_usd(&vms, 43_200, T0, |d| cost_of(&pools_cfg().pools(), d));
    let day_start = T0 - T0.rem_euclid(86_400);
    let today_h = secs_f64(T0 - day_start.max(T0 - 36_000)) / HOUR;
    assert!((usd.day - today_h * (0.68 + 0.14)).abs() < 1e-9, "{usd:?}");
    assert!((usd.month - 10.0 * (0.68 + 0.14)).abs() < 1e-9, "{usd:?}");

    // The global max_drones caps every pool together.
    let c = pools_with(|v| v["max_drones"] = serde_json::json!(1)).unwrap();
    let p = sustained(&c, &demand, &[], &[]);
    assert_eq!(created(&p).len(), 1);
    assert_eq!(p.pools[1].outcome, "at_max_drones");
}

#[test]
fn deploy_can_launch_when_shared_pools_compete_for_the_final_slot() {
    use serde_json::json;

    let cfg = pools_with(|v| {
        v["max_drones"] = json!(2);
        v["reserve_deploy_slot"] = json!(true);
    })
    .unwrap();
    let shared = [
        unmet(Class::Heavy, Scope::Main, 9),
        unmet(Class::Light, Scope::Main, 6),
    ];
    let p = sustained(&cfg, &shared, &[], &[]);
    assert_eq!(created(&p), [("shared", "us-central1-a")]);
    assert_eq!(p.pools[1].outcome, "reserved_for_deploy");

    let deploy = [shared[0], shared[1], unmet(Class::Heavy, Scope::Deploy, 1)];
    let p = sustained(&cfg, &deploy, &[], &[]);
    assert_eq!(
        created(&p),
        [("shared", "us-central1-a"), ("deploy", "us-central1-a")]
    );

    let provisioning = [vm("gcp-deploy-a", "us-central1-a", T0 - 60)];
    let p = sustained(&cfg, &shared, &[], &provisioning);
    assert_eq!(created(&p), [("shared", "us-central1-a")]);
}

#[test]
fn deploy_has_launch_headroom_when_the_shared_dollar_budget_is_tight() {
    use serde_json::json;

    let cfg = pools_with(|v| {
        v["budget"]["max_estimated_usd_per_day"] = json!(2.9);
        v["reserve_deploy_slot"] = json!(true);
    })
    .unwrap();
    let demand = [
        unmet(Class::Heavy, Scope::Main, 9),
        unmet(Class::Light, Scope::Main, 6),
        unmet(Class::Heavy, Scope::Deploy, 1),
    ];
    let p = sustained(&cfg, &demand, &[], &[]);
    assert_eq!(
        created(&p),
        [("shared", "us-central1-a"), ("deploy", "us-central1-a")]
    );
    assert_eq!(p.pools[1].outcome, "no_headroom");
}

#[test]
fn ordered_zones_take_the_first_zone_until_it_fails() {
    let c = pools_cfg();
    let heavy = [unmet(Class::Heavy, Scope::Main, 9)];
    // Two live shared drones already in -a: ordered still picks -a.
    let vms = [
        vm("gcp-burst-a", "us-central1-a", T0 - 3600),
        vm("gcp-burst-b", "us-central1-a", T0 - 3600),
    ];
    let drones = [drone("gcp-burst-a", true, 1), drone("gcp-burst-b", true, 1)];
    let mut st = BurstState::default();
    let obs = |now| Observed {
        now,
        unmet: &heavy,
        units: UnitBurstDemand::empty(),
        pinned: &[],
        idle: &[],
        scope_idle: &[],
        drones: &drones,
        vms: &vms,
        breakers: None,
    };
    plan(&c, &mut st, &obs(T0));
    let p = plan(&c, &mut st, &obs(T0 + 600));
    assert_eq!(created(&p), [("shared", "us-central1-a")]);
    // After a failed create in -a, -b until the cooldown ends; the
    // cooldown is the shared pool's alone.
    st.cool_zone("shared", "us-central1-a", T0 + 600 + ZONE_COOLDOWN_SECS);
    let p = plan(&c, &mut st, &obs(T0 + 660));
    assert_eq!(created(&p), [("shared", "us-central1-b")]);
    let p = sustained(&c, &[unmet(Class::Heavy, Scope::Deploy, 1)], &[], &[]);
    assert_eq!(created(&p), [("deploy", "us-central1-a")]);
    let p = plan(&c, &mut st, &obs(T0 + 700 + ZONE_COOLDOWN_SECS));
    assert_eq!(created(&p), [("shared", "us-central1-a")]);

    // Spread (the default) balances the same fleet into -b.
    let spread = pools_with(|v| {
        v["gce"]["zone_policy"] = serde_json::json!("spread");
    })
    .unwrap();
    let mut st = BurstState::default();
    plan(&spread, &mut st, &obs(T0));
    let p = plan(&spread, &mut st, &obs(T0 + 600));
    assert_eq!(created(&p), [("shared", "us-central1-b")]);
}

#[test]
fn the_view_lists_each_pool_with_its_drones() {
    let c = pools_cfg();
    let mut st = BurstState::default();
    let need = [unmet(Class::Heavy, Scope::Deploy, 1)];
    run_pinned(&c, &mut st, T0, &need, &[], &[]);
    let p = run_pinned(&c, &mut st, T0 + 600, &need, &[], &[]);
    let mut vms = Vec::new();
    apply_simulated(&c, &mut vms, &p.actions, T0 + 600);
    let v = view(&c, &st, &vms, &p, T0 + 600);
    let names: Vec<&str> = v.pools.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["shared", "light", "deploy"]);
    assert_eq!(v.pools[2].drones.managed, 1);
    assert_eq!(v.pools[2].drones.provisioning, 1);
    assert_eq!(v.pools[2].outcome, "create");
    assert_eq!(v.pools[0].drones.managed, 0);
    assert_eq!(v.drones.managed, 1);
    assert_eq!(v.outcome, "create");
    let json = serde_json::to_value(&v).unwrap();
    assert_eq!(json["pools"][2]["trust"], "deploy-only");
    assert_eq!(json["pools"][2]["machine_type"], "n2d-standard-16");
}

#[test]
fn the_total_admits_every_pool_at_its_cap_up_to_twenty() {
    // 12/05: the designed caps (shared 6, light 6, deploy 3) need a total of
    // 15; the old limit of 10 left the shared pool at 2 drones.
    let at = |total: u64, ceiling: Option<u64>| {
        pools_with(|v| {
            v["max_drones"] = total.into();
            v["pools"][0]["max_drones"] = 6.into();
            v["pools"][1]["max_drones"] = 6.into();
            v["pools"][2]["max_drones"] = 3.into();
            if let Some(c) = ceiling {
                v["ceilings"] = serde_json::json!({
                    "max_drones": c, "drone_hours_per_day": 200, "drone_hours_per_month": 5000
                });
            }
        })
    };
    assert_eq!(at(15, None).unwrap().max_drones, 15);
    assert!(at(15, Some(15)).is_ok());
    assert!(at(20, Some(20)).is_ok());
    assert!(at(21, None).unwrap_err().contains("between 1 and 20"));
    assert!(at(15, Some(21)).is_err(), "a ceiling above 20 is refused");
    assert!(
        at(15, Some(14)).is_err(),
        "a ceiling below max_drones is refused"
    );
}

/// RFC 3339 for `unix`, as a config writes `expires_at`.
fn rfc3339(unix: i64) -> String {
    OffsetDateTime::from_unix_timestamp(unix)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

/// `cfg()` at $2/drone-hour with a $3/day, $100/month dollar budget (too
/// little for one drone's two reserved hours) and a temporary $10/day,
/// 48 drone-hour/day raise that ends at `expires`.
fn temporary_cfg(expires: i64) -> BurstSettings {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["hourly_cost_usd"] = serde_json::json!(2.0);
    block["budget"]["max_estimated_usd_per_day"] = serde_json::json!(3.0);
    block["budget"]["max_estimated_usd_per_month"] = serde_json::json!(100.0);
    block["ceilings"] = serde_json::json!({
        "max_drones": 3,
        "drone_hours_per_day": 48,
        "drone_hours_per_month": 150,
    });
    block["budget"]["temporary"] = serde_json::json!({
        "max_estimated_usd_per_day": 10.0,
        "drone_hours_per_day": 48.0,
        "expires_at": rfc3339(expires),
        "approved_by": "founder",
        "reason": "test: one day",
    });
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    c.validate().unwrap();
    c
}

/// Two passes 600 s apart under `c` as it stands at each pass's time.
fn heavy_passes(c: &BurstSettings, start: i64) -> Plan {
    let heavy = [unmet(Class::Heavy, Scope::Main, 2)];
    let mut st = BurstState::default();
    run(&c.at(start), &mut st, start, &heavy, &[], &[]);
    run(&c.at(start + 600), &mut st, start + 600, &heavy, &[], &[])
}

#[test]
fn a_temporary_budget_applies_before_it_expires() {
    let expires = T0 + 3600;
    let c = temporary_cfg(expires);
    let now = T0 + 600;
    let b = c.at(now).budget;
    assert_eq!(
        (b.max_estimated_usd_per_day, b.drone_hours_per_day),
        (Some(10.0), 48.0)
    );
    assert_eq!(
        (b.drone_hours_per_month, b.max_estimated_usd_per_month),
        (150.0, Some(100.0)),
        "values the raise leaves out come from the base"
    );
    let p = heavy_passes(&c, T0);
    assert_eq!(p.outcome, "create", "{}", p.reason);
    assert!(matches!(p.actions.as_slice(), [Action::Create { .. }]));
    let v = view(&c.at(now), &BurstState::default(), &[], &p, now);
    assert_eq!(v.budget.max_estimated_usd_per_day, Some(10.0));
    let shown = v
        .budget
        .temporary
        .first()
        .expect("status shows the active raise");
    assert_eq!(shown.expires_at, rfc3339(expires));
    let json = serde_json::to_value(&v.budget).unwrap();
    assert_eq!(json["temporary"][0]["expires_at"], rfc3339(expires));
    assert_eq!(json["temporary"][0]["approved_by"], "founder");
}

#[test]
fn overlapping_temporary_budgets_apply_the_highest_value_and_remain_valid_until_each_expires() {
    let noon = rfc3339_unix("2027-01-15T12:00:00Z").unwrap();
    let evening = rfc3339_unix("2027-01-15T18:00:00Z").unwrap();
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["budget"]["max_estimated_usd_per_day"] = serde_json::json!(3.0);
    block["budget"]["max_estimated_usd_per_month"] = serde_json::json!(100.0);
    block["ceilings"] = serde_json::json!({
        "max_drones": 6,
        "drone_hours_per_day": 48,
        "drone_hours_per_month": 180,
    });
    block["budget"]["temporary"] = serde_json::json!([
        {
            "max_estimated_usd_per_day": 10.0,
            "drone_hours_per_day": 48.0,
            "reserve_hours": 4.0,
            "max_drones": 5,
            "expires_at": rfc3339(noon),
            "approved_by": "founder-one",
            "reason": "day raise",
        },
        {
            "max_estimated_usd_per_day": 20.0,
            "max_estimated_usd_per_month": 200.0,
            "drone_hours_per_day": 40.0,
            "drone_hours_per_month": 180.0,
            "reserve_hours": 3.0,
            "max_drones": 6,
            "expires_at": rfc3339(evening),
            "approved_by": "founder-two",
            "reason": "overlapping raise",
        },
    ]);
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    c.validate().unwrap();

    let before_noon = c.at(noon - 1);
    assert_eq!(
        before_noon.budget.problem(),
        None,
        "applying overlapping raises should preserve budget validity"
    );
    assert_eq!(before_noon.budget.max_estimated_usd_per_day, Some(20.0));
    assert_eq!(before_noon.budget.drone_hours_per_day, 48.0);
    assert_eq!(before_noon.budget.max_estimated_usd_per_month, Some(200.0));
    assert_eq!(before_noon.budget.drone_hours_per_month, 180.0);
    assert_eq!(before_noon.budget.reserve_hours, 4.0);
    assert_eq!(before_noon.max_drones, 6);
    assert_eq!(before_noon.budget.temporary.len(), 2);

    let at_noon = c.at(noon);
    assert_eq!(at_noon.budget.max_estimated_usd_per_day, Some(20.0));
    assert_eq!(at_noon.budget.drone_hours_per_day, 40.0);
    assert_eq!(at_noon.budget.drone_hours_per_month, 180.0);
    assert_eq!(at_noon.budget.reserve_hours, 3.0);
    assert_eq!(at_noon.budget.temporary.len(), 1);
    assert_eq!(at_noon.budget.temporary[0].expires_at, rfc3339(evening));
    assert_eq!(at_noon.max_drones, 6);

    let at_evening = c.at(evening);
    assert_eq!(at_evening.budget.max_estimated_usd_per_day, Some(3.0));
    assert_eq!(at_evening.budget.drone_hours_per_day, 24.0);
    assert_eq!(at_evening.budget.max_estimated_usd_per_month, Some(100.0));
    assert_eq!(at_evening.budget.reserve_hours, c.budget.reserve_hours);
    assert!(at_evening.budget.temporary.is_empty());
    assert_eq!(at_evening.max_drones, 3);
}

#[test]
fn the_base_budget_applies_once_the_temporary_one_expires() {
    let expires = T0 + 3600;
    let c = temporary_cfg(expires);
    for now in [expires, expires + 1, expires + 30 * 86_400] {
        let b = c.at(now).budget;
        assert_eq!(
            (b.max_estimated_usd_per_day, b.drone_hours_per_day),
            (Some(3.0), 24.0),
            "at {now}"
        );
        assert!(b.temporary.is_empty(), "at {now}");
    }
    // The same config, unchanged, stops creating once the raise ends.
    let p = heavy_passes(&c, expires);
    assert_eq!(p.outcome, "no_headroom", "{}", p.reason);
    assert!(p.actions.is_empty());
    let v = view(
        &c.at(expires + 600),
        &BurstState::default(),
        &[],
        &p,
        expires + 600,
    );
    assert_eq!(v.budget.max_estimated_usd_per_day, Some(3.0));
    assert!(v.budget.temporary.is_empty());
    let json = serde_json::to_value(&v.budget).unwrap();
    assert!(json.get("temporary").is_none(), "{json}");
}

#[test]
fn legacy_temporary_overrides_are_combined_as_raises() {
    let primary_end = T0 + 7200;
    let override_end = T0 + 3600;
    let c = pools_with(|v| {
        v["ceilings"] = serde_json::json!({
            "max_drones": 12,
            "drone_hours_per_day": 300,
            "drone_hours_per_month": 5000,
        });
        v["budget"]["temporary"] = serde_json::json!({
            "drone_hours_per_day": 300.0,
            "max_drones": 12,
            "pool_max_drones": {"shared": 7},
            "expires_at": rfc3339(primary_end),
            "approved_by": "founder",
            "reason": "primary test layer",
        });
        v["budget"]["temporary_overrides"] = serde_json::json!([{
            "drone_hours_per_day": 250.0,
            "max_drones": 10,
            "pool_max_drones": {"shared": 6, "light": 5},
            "expires_at": rfc3339(override_end),
            "approved_by": "founder",
            "reason": "shorter test layer",
        }]);
    })
    .unwrap();
    let caps = |now: i64| {
        c.at(now)
            .pools()
            .into_iter()
            .map(|p| (p.name, p.max_drones))
            .collect::<Vec<_>>()
    };

    let layered = c.at(override_end - 1);
    assert_eq!(layered.budget.drone_hours_per_day, 300.0);
    assert_eq!(layered.max_drones, 12);
    assert_eq!(
        caps(override_end - 1),
        vec![
            ("shared".to_owned(), 7),
            ("light".to_owned(), 5),
            ("deploy".to_owned(), 2),
        ]
    );
    assert_eq!(layered.budget.temporary_overrides.len(), 1);

    let primary = c.at(override_end);
    assert_eq!(primary.budget.drone_hours_per_day, 300.0);
    assert_eq!(primary.max_drones, 12);
    assert_eq!(
        caps(override_end),
        vec![
            ("shared".to_owned(), 7),
            ("light".to_owned(), 3),
            ("deploy".to_owned(), 2),
        ]
    );
    assert!(primary.budget.temporary_overrides.is_empty());

    let base = c.at(primary_end);
    assert_eq!(
        base.budget.drone_hours_per_day,
        c.budget.drone_hours_per_day
    );
    assert_eq!(base.max_drones, 8);
    assert!(base.budget.temporary.is_empty());
}

#[test]
fn without_a_temporary_budget_the_base_budget_applies_as_before() {
    let c = cfg();
    assert!(c.budget.temporary.is_empty());
    for now in [0, T0, T0 + 86_400, i64::MAX] {
        assert_eq!(c.at(now).budget, c.budget, "at {now}");
    }
    let before = sustained_heavy_demand(&c);
    let at = {
        let mut st = BurstState::default();
        let need = [unmet(Class::Heavy, Scope::Main, 9)];
        run(&c.at(T0), &mut st, T0, &need, &[], &[]);
        run(&c.at(T0 + 600), &mut st, T0 + 600, &need, &[], &[])
    };
    assert_eq!((before.outcome, &before.actions), (at.outcome, &at.actions));
}

#[test]
fn an_invalid_temporary_budget_fails_validation() {
    type Edit = fn(&mut serde_json::Value);
    let with = |edit: Edit| -> Result<(), String> {
        let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
        block["ceilings"] = serde_json::json!({
            "max_drones": 3,
            "drone_hours_per_day": 48,
            "drone_hours_per_month": 150,
        });
        block["budget"]["temporary"] = serde_json::json!({
            "drone_hours_per_day": 48.0,
            "expires_at": "2027-01-16T00:00:00Z",
            "approved_by": "founder",
            "reason": "test",
        });
        edit(&mut block);
        let c: BurstSettings = serde_json::from_value(block).map_err(|e| e.to_string())?;
        c.validate()
    };
    assert_eq!(with(|_| {}), Ok(()));
    let rejected: [(&str, Edit); 12] = [
        ("no drones", |b| {
            b["budget"]["temporary"]["max_drones"] = serde_json::json!(0);
        }),
        ("too many drones", |b| {
            b["budget"]["temporary"]["max_drones"] = serde_json::json!(21);
        }),
        ("no approver", |b| {
            b["budget"]["temporary"]["approved_by"] = serde_json::json!(" ");
        }),
        ("no reason", |b| {
            b["budget"]["temporary"]["reason"] = serde_json::json!("");
        }),
        ("bad end", |b| {
            b["budget"]["temporary"]["expires_at"] = serde_json::json!("tomorrow");
        }),
        ("no end", |b| {
            b["budget"]["temporary"]
                .as_object_mut()
                .unwrap()
                .remove("expires_at");
        }),
        ("sets nothing", |b| {
            b["budget"]["temporary"]
                .as_object_mut()
                .unwrap()
                .remove("drone_hours_per_day");
        }),
        ("day above month", |b| {
            b["budget"]["temporary"]["drone_hours_per_day"] = serde_json::json!(151.0);
        }),
        ("one dollar limit", |b| {
            b["budget"]["temporary"]["max_estimated_usd_per_day"] = serde_json::json!(10.0);
        }),
        ("negative", |b| {
            b["budget"]["temporary"]["drone_hours_per_day"] = serde_json::json!(-1.0);
        }),
        ("unknown key", |b| {
            b["budget"]["temporary"]["pools"] = serde_json::json!(9);
        }),
        ("above ceiling", |b| {
            b["budget"]["temporary"]["drone_hours_per_day"] = serde_json::json!(49.0);
        }),
    ];
    for (why, edit) in rejected {
        assert!(with(edit).is_err(), "{why} must be rejected");
    }
}

#[test]
fn an_overlapping_monthly_limit_must_cover_the_entire_daily_raise() {
    let expiry = T0 + 3600;
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["ceilings"] = serde_json::json!({
        "max_drones": 3, "drone_hours_per_day": 48, "drone_hours_per_month": 150,
    });
    block["budget"]["drone_hours_per_month"] = serde_json::json!(36);
    block["budget"]["temporary"] = serde_json::json!([{
        "drone_hours_per_day": 48,
        "expires_at": rfc3339(expiry),
        "approved_by": "test",
        "reason": "short daily increase",
    }]);
    for offset in [1, 0, -1] {
        block["budget"]["temporary_overrides"] = serde_json::json!([{
            "drone_hours_per_month": 72,
            "expires_at": rfc3339(expiry + offset),
            "approved_by": "test",
            "reason": "monthly increase",
        }]);
        let settings: BurstSettings = serde_json::from_value(block.clone()).unwrap();
        if offset < 0 {
            assert!(
                settings
                    .validate()
                    .unwrap_err()
                    .contains("drone_hours_per_month")
            );
        } else {
            settings.validate().unwrap();
            assert_eq!(settings.budget.at(expiry - 1).drone_hours_per_day, 48.0);
            assert_eq!(settings.budget.at(expiry).drone_hours_per_day, 24.0);
        }
    }
}

#[test]
fn every_temporary_raise_is_validated() {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["ceilings"] = serde_json::json!({
        "max_drones": 3,
        "drone_hours_per_day": 48,
        "drone_hours_per_month": 150,
    });
    block["budget"]["temporary"] = serde_json::json!([
        {
            "drone_hours_per_day": 48.0,
            "expires_at": "2027-01-16T12:00:00Z",
            "approved_by": "founder",
            "reason": "valid raise",
        },
        {
            "drone_hours_per_day": 40.0,
            "expires_at": "2027-01-16T18:00:00Z",
            "approved_by": "founder",
            "reason": " ",
        },
    ]);
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    assert!(
        c.validate()
            .unwrap_err()
            .contains("budget.temporary[1] needs approved_by and reason")
    );
}

#[test]
fn a_temporary_max_drones_applies_until_it_expires() {
    let expires = T0 + 3600;
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["budget"]["temporary"] = serde_json::json!({
        "max_drones": 5,
        "expires_at": rfc3339(expires),
        "approved_by": "founder",
        "reason": "test",
    });
    block["ceilings"] = serde_json::json!({
        "max_drones": 5,
        "drone_hours_per_day": 24,
        "drone_hours_per_month": 150,
    });
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    c.validate().unwrap();
    assert_eq!(c.at(expires - 1).max_drones, 5);
    assert_eq!(c.at(expires).max_drones, 3, "back to the base cap");
    assert_eq!(
        c.at(expires).budget,
        BudgetSettings {
            temporary: Vec::new(),
            ..c.budget.clone()
        }
    );
}

#[test]
fn a_temporary_pool_max_drones_applies_until_it_expires() {
    let expires = T0 + 3600;
    let c = pools_with(|v| {
        v["ceilings"] = serde_json::json!({
            "max_drones": 12,
            "drone_hours_per_day": 200,
            "drone_hours_per_month": 5000,
        });
        v["budget"]["temporary"] = serde_json::json!({
            "max_drones": 12,
            "pool_max_drones": {"shared": 7, "light": 5},
            "expires_at": rfc3339(expires),
            "approved_by": "founder",
            "reason": "test",
        });
    })
    .unwrap();
    let caps = |now: i64| -> Vec<(String, u32)> {
        c.at(now)
            .pools()
            .into_iter()
            .map(|p| (p.name, p.max_drones))
            .collect()
    };
    let named = |v: [(&str, u32); 3]| -> Vec<(String, u32)> {
        v.into_iter().map(|(n, m)| (n.to_owned(), m)).collect()
    };
    assert_eq!(
        caps(expires - 1),
        named([("shared", 7), ("light", 5), ("deploy", 2)]),
        "named pools take the raise, the rest keep their own cap"
    );
    assert_eq!(c.at(expires - 1).max_drones, 12);
    for now in [expires, expires + 86_400] {
        assert_eq!(
            caps(now),
            named([("shared", 4), ("light", 3), ("deploy", 2)]),
            "back to each pool's own cap at {now}"
        );
        assert_eq!(c.at(now).max_drones, 8);
    }
}

#[test]
fn an_invalid_temporary_pool_max_drones_fails_validation() {
    let with = |pool_max: serde_json::Value| {
        pools_with(|v| {
            v["budget"]["temporary"] = serde_json::json!({
                "pool_max_drones": pool_max,
                "expires_at": "2027-01-16T00:00:00Z",
                "approved_by": "founder",
                "reason": "test",
            });
        })
        .map(|_| ())
    };
    assert_eq!(with(serde_json::json!({"shared": 10})), Ok(()));
    let unknown = with(serde_json::json!({"gpu": 2})).unwrap_err();
    assert!(unknown.contains("not a configured pool"), "{unknown}");
    for bad in [0, 11] {
        let err = with(serde_json::json!({"light": bad})).unwrap_err();
        assert!(err.contains("pool_max_drones[light]"), "{bad}: {err}");
    }
    let empty = with(serde_json::json!({})).unwrap_err();
    assert!(empty.contains("at least one"), "{empty}");
    // Without pools there is no pool to name.
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["budget"]["temporary"] = serde_json::json!({
        "pool_max_drones": {"default": 2},
        "expires_at": "2027-01-16T00:00:00Z",
        "approved_by": "founder",
        "reason": "test",
    });
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    assert!(c.validate().is_err());
}

#[test]
fn a_temporary_budget_above_the_ceilings_fails_validation() {
    let mut block: serde_json::Value = serde_json::from_str(BLOCK).unwrap();
    block["ceilings"] = serde_json::json!({
        "max_drones": 3, "drone_hours_per_day": 24, "drone_hours_per_month": 150,
    });
    block["budget"]["temporary"] = serde_json::json!({
        "drone_hours_per_day": 100.0,
        "max_drones": 6,
        "expires_at": "2027-01-16T00:00:00Z",
        "approved_by": "founder",
        "reason": "test",
    });
    let c: BurstSettings = serde_json::from_value(block.clone()).unwrap();
    assert!(c.validate().unwrap_err().contains("configured ceilings"));
    // The base budget above the ceilings is still refused.
    block["budget"]["temporary"] = serde_json::json!([]);
    block["budget"]["drone_hours_per_day"] = serde_json::json!(25.0);
    let c: BurstSettings = serde_json::from_value(block).unwrap();
    assert!(c.validate().unwrap_err().contains("ceilings"));
}

fn creates_in(p: &Plan) -> usize {
    p.actions
        .iter()
        .filter(|a| matches!(a, Action::Create { .. }))
        .count()
}

/// Sustained heavy demand planned with the breaker in the given state.
fn plan_breaker(tripped: bool, probe: bool, vms: &[BurstVm]) -> Plan {
    let c = cfg();
    let mut breakers = Breakers::new();
    if tripped || probe {
        let tripped_at = if probe { T0 - c.breaker_retry_secs } else { T0 };
        breakers.insert(
            c.pools()[0].name.clone(),
            Breaker {
                tripped_at: Some(tripped_at),
                failures: c.breaker_failures,
                ..Breaker::default()
            },
        );
    }
    let mut st = BurstState::default();
    // 150 weighted: three drones' worth when nothing holds them back.
    let need = [unmet(Class::Heavy, Scope::Main, 50)];
    let obs = |now| Observed {
        now,
        unmet: &need,
        units: UnitBurstDemand::empty(),
        pinned: &[],
        idle: &[],
        scope_idle: &[],
        drones: &[],
        vms,
        breakers: Some(&breakers),
    };
    plan(&c, &mut st, &obs(T0));
    plan(&c, &mut st, &obs(T0 + 600))
}

#[test]
fn a_due_probe_creates_exactly_one_vm() {
    // Closed, the same demand wants several drones.
    assert_eq!(creates_in(&plan_breaker(false, false, &[])), 3);
    let held = plan_breaker(true, false, &[]);
    assert_eq!(creates_in(&held), 0);
    assert_eq!(held.outcome, "breaker_tripped");
    let probe = plan_breaker(false, true, &[]);
    assert_eq!(creates_in(&probe), 1, "{:?}", probe.actions);
    assert_eq!(probe.outcome, "create");
}

#[test]
fn a_probe_waits_while_a_vm_is_provisioning() {
    let p = plan_breaker(false, true, &[vm("gcp-burst-a", "us-central1-a", T0 + 300)]);
    assert_eq!(creates_in(&p), 0, "{:?}", p.actions);
    assert_eq!(p.outcome, "breaker_probing");
}

#[test]
fn a_light_failure_leaves_shared_and_deploy_capacity_available() {
    let c = pools_cfg();
    let need = [
        unmet(Class::Heavy, Scope::Main, 9),
        unmet(Class::Light, Scope::Pr, 9),
        unmet(Class::Light, Scope::Deploy, 1),
    ];
    let vms = [vm("gcp-light-bad", "us-central1-a", T0 - 1500)];
    let breakers = Breakers::from([(
        "light".to_owned(),
        Breaker {
            failures: c.breaker_failures - 1,
            ..Breaker::default()
        },
    )]);
    let mut st = BurstState::default();
    let obs = |now| Observed {
        now,
        unmet: &need,
        units: UnitBurstDemand::empty(),
        pinned: &[],
        idle: &[],
        scope_idle: &[],
        drones: &[],
        vms: &vms,
        breakers: Some(&breakers),
    };
    plan(&c, &mut st, &obs(T0));
    let p = plan(&c, &mut st, &obs(T0 + 600));
    assert_eq!(p.pools[1].outcome, "breaker_tripped");
    assert_eq!(
        created(&p),
        [("shared", "us-central1-a"), ("deploy", "us-central1-a")]
    );
}

#[test]
fn shared_enrollment_cannot_close_the_light_breaker_or_block_its_probe() {
    let c = pools_cfg();
    let light = c.pools().remove(1);
    let mut open = Breaker {
        tripped_at: Some(T0 - c.breaker_retry_secs),
        failures: c.breaker_failures,
        ..Breaker::default()
    };
    let shared = vm("gcp-burst-shared", "us-central1-a", T0);
    let ready = BurstVm {
        enrolled_at: Some(T0 + 600),
        ..shared.clone()
    };
    assert!(!update_breaker(
        &mut open,
        &light,
        c.breaker_failures,
        (std::slice::from_ref(&shared), &[ready]),
        &[],
        T0 + 600
    ));
    assert!(open.tripped());

    let need = [unmet(Class::Light, Scope::Pr, 9)];
    let breakers = Breakers::from([("light".to_owned(), open)]);
    let mut st = BurstState::default();
    let vms = [shared];
    let obs = |now| Observed {
        now,
        unmet: &need,
        units: UnitBurstDemand::empty(),
        pinned: &[],
        idle: &[],
        scope_idle: &[],
        drones: &[],
        vms: &vms,
        breakers: Some(&breakers),
    };
    plan(&c, &mut st, &obs(T0));
    assert_eq!(
        created(&plan(&c, &mut st, &obs(T0 + 600))),
        [("light", "us-central1-a")]
    );
}

#[test]
fn an_enrollment_closes_a_tripped_breaker_and_a_failed_probe_rearms_it() {
    let pool = cfg().pools().remove(0);
    let mut b = Breaker {
        failures: 2,
        tripped_at: Some(T0),
        reason: Some("2 consecutive burst VMs never enrolled".to_owned()),
        ..Breaker::default()
    };
    assert!(!b.probe_due(3600, T0 + 3599));
    assert!(b.probe_due(3600, T0 + 3600));
    assert_eq!(b.next_probe_at(3600), Some(T0 + 3600));

    // The probe never enrolls: deleted unscrubbed, the wait restarts.
    let now = T0 + 3600 + 1500;
    let probe = vm("gcp-burst-p", "us-central1-a", T0 + 3600);
    let mut ended = probe.clone();
    ended.ended_at = Some(now);
    assert!(update_breaker(
        &mut b,
        &pool,
        2,
        (&[probe], &[ended]),
        &[],
        now
    ));
    assert_eq!(b.tripped_at, Some(now));
    assert_eq!(b.failures, 3);
    assert!(!b.probe_due(3600, now + 60));

    // The next probe enrolls: the breaker closes even before GCE scrubs it.
    let later = now + 3600 + 300;
    let probe = vm("gcp-burst-q", "us-central1-a", now + 3600);
    let mut scrubbed = probe.clone();
    scrubbed.enrolled_at = Some(later);
    assert!(!update_breaker(
        &mut b,
        &pool,
        2,
        (&[probe], &[scrubbed]),
        &[],
        later
    ));
    assert!(!b.tripped());
    assert_eq!(b.failures, 0);
    assert_eq!(b.reason, None);
}

/// The drones `p` drains, in action order.
fn drained(p: &Plan) -> Vec<&str> {
    p.actions
        .iter()
        .filter_map(|a| match a {
            Action::Drain { drone, .. } => Some(drone.as_str()),
            _ => None,
        })
        .collect()
}

/// Three light drones: `qa` idle and oldest, `qb` with one lease, `qc` with
/// two leases and the newest.
fn three_light() -> ([ObservedDrone; 3], [BurstVm; 3]) {
    (
        [
            drone("gcp-light-qa", true, 0),
            drone("gcp-light-qb", true, 1),
            drone("gcp-light-qc", true, 2),
        ],
        [
            vm("gcp-light-qa", "us-central1-a", T0 - 3000),
            vm("gcp-light-qb", "us-central1-a", T0 - 2000),
            vm("gcp-light-qc", "us-central1-a", T0 - 1000),
        ],
    )
}

#[test]
fn a_pool_cap_lowered_mid_run_drains_the_excess_idle_first_and_never_kills_a_job() {
    let c = pools_with(|v| v["pools"][1]["max_drones"] = serde_json::json!(1)).unwrap();
    let light = [unmet(Class::Light, Scope::Main, 9)];
    let (drones, vms) = three_light();
    let mut st = BurstState::default();
    let p = run(&c, &mut st, T0, &light, &drones, &vms);
    assert_eq!(
        drained(&p),
        ["gcp-light-qa", "gcp-light-qb"],
        "two over the cap of 1: the idle one, then the one with fewer leases"
    );
    assert!(
        p.actions
            .iter()
            .all(|a| !matches!(a, Action::Delete { .. })),
        "{:?}",
        p.actions
    );

    // Next pass, both drained: the empty one is deleted, the busy one keeps
    // its job, and demand does not undrain either while the pool is at its cap.
    let vms = vms.map(|v| {
        if v.drone == "gcp-light-qc" {
            v
        } else {
            BurstVm {
                draining_at: Some(T0),
                ..v
            }
        }
    });
    let p = run(&c, &mut st, T0 + 60, &light, &drones, &vms);
    assert_eq!(
        p.actions
            .iter()
            .filter(|a| !matches!(a, Action::Scrub { .. }))
            .cloned()
            .collect::<Vec<_>>(),
        [Action::Delete {
            drone: "gcp-light-qa".to_owned(),
            why: "drained and empty",
        }]
    );
}

#[test]
fn a_temporary_pool_cap_that_expires_drains_the_drones_above_the_base_cap() {
    let expires = T0 + 3600;
    let c = pools_with(|v| {
        v["pools"][1]["max_drones"] = serde_json::json!(1);
        v["budget"]["temporary"] = serde_json::json!({
            "pool_max_drones": {"light": 3},
            "expires_at": rfc3339(expires),
            "approved_by": "founder",
            "reason": "test",
        });
    })
    .unwrap();
    let light = [unmet(Class::Light, Scope::Main, 9)];
    let (drones, vms) = three_light();
    let mut st = BurstState::default();
    let before = run(
        &c.at(expires - 60),
        &mut st,
        expires - 60,
        &light,
        &drones,
        &vms,
    );
    assert!(drained(&before).is_empty(), "{:?}", before.actions);
    let after = run(&c.at(expires), &mut st, expires, &light, &drones, &vms);
    assert_eq!(drained(&after), ["gcp-light-qa", "gcp-light-qb"]);
}

#[test]
fn shared_pools_leave_the_deploy_reserve_of_the_day_to_deploy() {
    use serde_json::json;

    // 2026-12-09: shared pools spent the day's dollars by 08:51Z, every
    // drone drained, and the platform-api publish waited 6 h 11 min for one.
    let cfg = pools_with(|v| {
        v["budget"]["max_estimated_usd_per_day"] = json!(12.0);
        v["budget"]["deploy_reserve_usd_per_day"] = json!(6.0);
    })
    .unwrap();
    let day_start = T0 - T0.rem_euclid(86_400);
    // About 6.12 USD today: shared since midnight, deploy for the last hour.
    let vms = [
        vm("gcp-burst-a", "us-central1-a", day_start),
        vm("gcp-deploy-a", "us-central1-a", T0 - 3600),
    ];
    let drones = [
        drone("gcp-burst-a", true, 1),
        drone("gcp-deploy-a", true, 1),
    ];
    let demand = [
        unmet(Class::Heavy, Scope::Main, 9),
        unmet(Class::Heavy, Scope::Deploy, 9),
    ];
    let mut st = BurstState::default();
    run(&cfg, &mut st, T0, &demand, &drones, &vms);
    let p = run(&cfg, &mut st, T0 + 600, &demand, &drones, &vms);

    assert!(!p.over_budget, "the whole day's cap is not spent");
    assert!(p.actions.contains(&Action::Drain {
        drone: "gcp-burst-a".to_owned(),
        why: "budget spent"
    }));
    assert!(
        !p.actions
            .iter()
            .any(|a| matches!(a, Action::Drain { drone, .. } if drone == "gcp-deploy-a")),
        "{:?}",
        p.actions
    );
    assert_eq!(p.pools[0].outcome, "over_budget");
    assert_eq!(created(&p), [("deploy", "us-central1-a")]);

    // Without the reserve the same spend leaves shared pools running.
    let open = pools_with(|v| v["budget"]["max_estimated_usd_per_day"] = json!(12.0)).unwrap();
    let mut st = BurstState::default();
    run(&open, &mut st, T0, &demand, &drones, &vms);
    let p = run(&open, &mut st, T0 + 600, &demand, &drones, &vms);
    assert!(!p.actions.contains(&Action::Drain {
        drone: "gcp-burst-a".to_owned(),
        why: "budget spent"
    }));

    // The reserve has to fit inside the day's cap.
    for bad in [json!(12.0), json!(0.0)] {
        assert!(
            pools_with(|v| {
                v["budget"]["max_estimated_usd_per_day"] = json!(12.0);
                v["budget"]["deploy_reserve_usd_per_day"] = bad;
            })
            .is_err()
        );
    }
}

#[test]
fn a_pool_reserve_keeps_light_gates_running_after_the_shared_pool_spends_its_line() {
    use serde_json::json;

    // 2026-12-10: the shared pool's large drones spent the shared line by
    // 20:30Z and the light pool was drained with them, so every pull
    // request's light gate queued until the next UTC day.
    let cfg = |cap: f64, reserve: Option<f64>| {
        pools_with(|v| {
            v["budget"]["max_estimated_usd_per_day"] = json!(cap);
            if let Some(r) = reserve {
                v["pools"][1]["reserve_usd_per_day"] = json!(r);
            }
        })
        .unwrap()
    };
    let day_start = T0 - T0.rem_euclid(86_400);
    let demand = [
        unmet(Class::Heavy, Scope::Pr, 30),
        unmet(Class::Light, Scope::Pr, 30),
    ];
    // About 5.55 USD today: one shared drone since midnight.
    let vms = [vm("gcp-burst-a", "us-central1-a", day_start)];
    let drones = [drone("gcp-burst-a", true, 1)];
    let plan_at = |c: &BurstSettings, vms: &[BurstVm], drones: &[ObservedDrone]| {
        let mut st = BurstState::default();
        run(c, &mut st, T0, &demand, drones, vms);
        run(c, &mut st, T0 + 600, &demand, drones, vms)
    };

    // A 3 USD light reserve moves the shared pool's line to 5 USD: it drains,
    // while the light pool keeps the rest of the day and still scales up.
    let p = plan_at(&cfg(8.0, Some(3.0)), &vms, &drones);
    assert!(!p.over_budget, "the day's cap is not spent");
    assert!(p.actions.contains(&Action::Drain {
        drone: "gcp-burst-a".to_owned(),
        why: "budget spent"
    }));
    assert_eq!(p.pools[0].outcome, "over_budget");
    assert_ne!(p.pools[1].outcome, "over_budget");
    assert!(
        created(&p).iter().any(|(pool, _)| *pool == "light"),
        "{:?}",
        p.actions
    );

    // Without the reserve the same spend leaves the shared pool running.
    let p = plan_at(&cfg(8.0, None), &vms, &drones);
    assert!(!p.actions.contains(&Action::Drain {
        drone: "gcp-burst-a".to_owned(),
        why: "budget spent"
    }));

    // A reserve the light pool has already spent today holds nothing back.
    let vms = [
        vm("gcp-burst-a", "us-central1-a", day_start),
        vm("gcp-light-a", "us-central1-a", T0 - 4 * 3600),
    ];
    let drones = [drone("gcp-burst-a", true, 1), drone("gcp-light-a", true, 1)];
    let p = plan_at(&cfg(8.0, Some(0.5)), &vms, &drones);
    assert!(!p.actions.contains(&Action::Drain {
        drone: "gcp-burst-a".to_owned(),
        why: "budget spent"
    }));

    // Reserves fit inside the shared line and belong to shared pools.
    assert!(
        pools_with(|v| {
            v["budget"]["max_estimated_usd_per_day"] = json!(8.0);
            v["pools"][1]["reserve_usd_per_day"] = json!(8.0);
        })
        .is_err()
    );
    assert!(
        pools_with(|v| {
            v["budget"]["max_estimated_usd_per_day"] = json!(8.0);
            v["pools"][2]["reserve_usd_per_day"] = json!(1.0);
        })
        .is_err()
    );
    assert!(pools_with(|v| v["pools"][1]["reserve_usd_per_day"] = json!(-1.0)).is_err());
}

/// The committed config's raise lasts through the end of the year; after it
/// expires, the base budget applies without a cleanup edit.
#[cfg(borg_mono)]
#[test]
fn the_committed_year_end_raise_expires_on_its_own() {
    let text = include_str!("../../../../../config/borg/queen.json");
    let c = crate::config::QueenConfig::from_json(text)
        .unwrap()
        .burst
        .expect("burst settings");
    let year_end = rfc3339_unix("2027-01-01T08:00:00Z").unwrap();
    let shared = |s: &BurstSettings| {
        s.pools
            .iter()
            .flatten()
            .find(|p| p.name == "shared")
            .map(|p| p.max_drones)
    };

    let during = c.at(year_end - 1);
    let b = &during.budget;
    assert_eq!(
        (b.max_estimated_usd_per_day, b.max_estimated_usd_per_month),
        (Some(300.0), Some(9000.0))
    );
    assert_eq!(
        (b.drone_hours_per_day, b.drone_hours_per_month),
        (360.0, 9000.0)
    );
    assert_eq!(b.deploy_reserve_usd_per_day, Some(25.0));
    assert_eq!(b.usd_per_day_for(Trust::Shared), Some(275.0));
    assert_eq!((during.max_drones, shared(&during)), (16, Some(6)));
    assert!(b.temporary_overrides.is_empty());
    assert_eq!(b.temporary.len(), 1);
    assert_eq!(b.temporary[0].expires_at, "2027-01-01T08:00:00Z");
    let light = during
        .pools()
        .into_iter()
        .find(|p| p.name == "light")
        .expect("light pool");
    assert_eq!(light.reserve_usd_per_day, 40.0, "light gates keep a floor");
    assert_eq!(light.max_drones, 6);

    for now in [year_end, year_end + 1, year_end + 30 * 86_400] {
        let after = c.at(now);
        let b = &after.budget;
        assert!(b.temporary.is_empty(), "at {now}");
        assert!(b.temporary_overrides.is_empty(), "at {now}");
        assert_eq!(
            (b.max_estimated_usd_per_day, b.max_estimated_usd_per_month),
            (Some(140.0), Some(3500.0)),
            "at {now}"
        );
        assert_eq!(
            (b.drone_hours_per_day, b.drone_hours_per_month),
            (192.0, 5000.0)
        );
        assert_eq!(b.deploy_reserve_usd_per_day, Some(25.0), "at {now}");
        assert_eq!(b.usd_per_day_for(Trust::Shared), Some(115.0), "at {now}");
        assert_eq!((after.max_drones, shared(&after)), (8, Some(3)), "at {now}");
    }
}

fn broken(name: &str, leases: u32) -> ObservedDrone {
    ObservedDrone {
        invariants_failing: true,
        ..drone(name, true, leases)
    }
}

fn deletes(p: &Plan) -> Vec<(&str, &str)> {
    p.actions
        .iter()
        .filter_map(|a| match a {
            Action::Delete { drone, why } => Some((drone.as_str(), *why)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_drone_failing_host_invariants_is_drained_once_empty_and_deleted_not_undrained() {
    let c = cfg();
    // Demand holds throughout: the broken drone is still replaced.
    let heavy = [unmet(Class::Heavy, Scope::Main, 9)];
    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-a", "us-central1-a", T0 - 3600)];
    // Failing, but its running jobs are real: never drained under them.
    for (at, leases) in [(T0, 3), (T0 + INVARIANT_REPLACE_SECS, 3)] {
        let p = run(
            &c,
            &mut st,
            at,
            &heavy,
            &[broken("gcp-burst-a", leases)],
            &vms,
        );
        assert!(
            drained(&p).is_empty(),
            "drained with {leases} leases at {at}"
        );
    }
    // Empty, but not failing for ten minutes yet counts from the first report.
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS - 1,
        &heavy,
        &[broken("gcp-burst-a", 0)],
        &vms,
    );
    assert!(drained(&p).is_empty());
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS,
        &heavy,
        &[broken("gcp-burst-a", 0)],
        &vms,
    );
    assert_eq!(drained(&p), ["gcp-burst-a"]);
    assert!(
        p.actions
            .iter()
            .any(|a| matches!(a, Action::Drain { why, .. } if *why == INVARIANTS_FAILING))
    );

    // Drained: demand holds and the pool has room, yet it is not undrained;
    // the next pass deletes it, naming why, so the breaker can count it.
    let mut drained_vm = vms[0].clone();
    drained_vm.draining_at = Some(T0 + INVARIANT_REPLACE_SECS);
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS + 60,
        &heavy,
        &[broken("gcp-burst-a", 0)],
        std::slice::from_ref(&drained_vm),
    );
    assert!(
        !p.actions
            .iter()
            .any(|a| matches!(a, Action::Undrain { .. }))
    );
    assert_eq!(deletes(&p), [("gcp-burst-a", INVARIANTS_FAILING)]);
}

#[test]
fn an_invariant_broken_drone_does_not_hold_a_cap_slot_against_its_replacement() {
    let mut c = cfg();
    c.max_drones = 1;
    let heavy = [unmet(Class::Heavy, Scope::Main, 9)];
    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-a", "us-central1-a", T0 - 3600)];

    // Before INVARIANT_REPLACE_SECS elapses, the failing drone still holds its
    // cap slot so transient probe hiccups do not spin up extra VMs.
    let p = run(&c, &mut st, T0, &heavy, &[broken("gcp-burst-a", 1)], &vms);
    assert!(created(&p).is_empty(), "created too early: {:?}", p.actions);

    // Once broken (>= INVARIANT_REPLACE_SECS), even while its running lease
    // finishes (so it cannot be drained yet), it frees its cap slot so the
    // replacement boots immediately instead of leaving the pool down.
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS,
        &heavy,
        &[broken("gcp-burst-a", 1)],
        &vms,
    );
    assert!(drained(&p).is_empty());
    assert_eq!(
        created(&p).len(),
        1,
        "expected replacement create: {:?}",
        p.actions
    );

    // While drained and awaiting delete on the next tick, it still does not
    // hold a cap slot against its replacement.
    let mut drained_vm = vms[0].clone();
    drained_vm.draining_at = Some(T0 + INVARIANT_REPLACE_SECS);
    let p = run(
        &c,
        &mut st,
        T0 + INVARIANT_REPLACE_SECS + 60,
        &heavy,
        &[broken("gcp-burst-a", 0)],
        std::slice::from_ref(&drained_vm),
    );
    assert_eq!(deletes(&p), [("gcp-burst-a", INVARIANTS_FAILING)]);
    assert_eq!(
        created(&p).len(),
        1,
        "expected replacement create while deleting: {:?}",
        p.actions
    );
}

#[test]
fn a_probe_that_passes_in_between_restarts_the_ten_minute_clock() {
    let c = cfg();
    let mut st = BurstState::default();
    let vms = [vm("gcp-burst-a", "us-central1-a", T0 - 3600)];
    let heavy = [unmet(Class::Heavy, Scope::Main, 9)];
    let pass = |st: &mut BurstState, at: i64, d: ObservedDrone| {
        drained(&run(&c, st, at, &heavy, &[d], &vms)).len()
    };
    assert_eq!(pass(&mut st, T0, broken("gcp-burst-a", 0)), 0);
    // A flapping probe under load is not a broken host.
    assert_eq!(pass(&mut st, T0 + 300, drone("gcp-burst-a", true, 0)), 0);
    assert_eq!(pass(&mut st, T0 + 400, broken("gcp-burst-a", 0)), 0);
    assert_eq!(
        pass(
            &mut st,
            T0 + INVARIANT_REPLACE_SECS + 1,
            broken("gcp-burst-a", 0)
        ),
        0
    );
    assert_eq!(
        pass(
            &mut st,
            T0 + 400 + INVARIANT_REPLACE_SECS,
            broken("gcp-burst-a", 0)
        ),
        1
    );
}

#[test]
fn drones_deleted_for_failing_invariants_trip_the_breaker_even_after_replacements_enroll() {
    let pool = cfg().pools().remove(0);
    let mut b = Breaker::default();
    let now = T0 + 7200;
    let gone = |name: &str| {
        let mut before = vm(name, "us-central1-a", T0);
        before.enrolled_at = Some(T0 + 300);
        let mut after = before.clone();
        after.ended_at = Some(now);
        (before, after)
    };
    let unhealthy = |name: &str| vec![name.to_owned()];

    let (before, after) = gone("gcp-burst-a");
    assert!(!update_breaker(
        &mut b,
        &pool,
        2,
        (&[before], &[after]),
        &unhealthy("gcp-burst-a"),
        now
    ));
    assert_eq!((b.failures, b.unhealthy), (0, 1));

    // Its replacement enrolls: that clears never-enrolled misses only.
    let fresh = vm("gcp-burst-b", "us-central1-a", now - 300);
    let mut enrolled = fresh.clone();
    enrolled.enrolled_at = Some(now);
    assert!(!update_breaker(
        &mut b,
        &pool,
        2,
        (&[fresh], &[enrolled]),
        &[],
        now
    ));
    assert_eq!(b.unhealthy, 1);

    // The replacement breaks too: two in a row trip the pool's breaker.
    let (before, after) = gone("gcp-burst-b");
    assert!(update_breaker(
        &mut b,
        &pool,
        2,
        (&[before], &[after]),
        &unhealthy("gcp-burst-b"),
        now
    ));
    assert!(b.tripped());
    assert!(
        b.reason
            .as_deref()
            .is_some_and(|r| r.contains("failed host invariants"))
    );

    // A drone of the pool that ends any other way (idle, retired) clears it.
    let (before, after) = gone("gcp-burst-c");
    update_breaker(&mut b, &pool, 2, (&[before], &[after]), &[], now);
    assert_eq!(b.unhealthy, 0);
}
