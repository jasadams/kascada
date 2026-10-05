//! Policy tests inject environment facts; these are not discovery/container proof.
use kascada::config::BrokerConfig;
use kascada::worker_config::{
    CpuEnvironment, CpuPolicy, CpuQuota, DriverMode, QuotaDiscovery, StartupPolicy, WorkerOptions,
    apply_current_affinity,
};
fn environment() -> CpuEnvironment {
    CpuEnvironment {
        allowed_cpus: vec![0, 1],
        visible_quotas: vec![],
        quota_discovery: QuotaDiscovery::VisibleHierarchy,
        provenance: "contract fixture".into(),
    }
}
fn config(shards: u64) -> kascada::config::ValidatedConfig {
    BrokerConfig {
        shards,
        ..Default::default()
    }
    .validate()
    .unwrap()
}
#[test]
fn defaults_and_explicit_sharing_preserve_shard_count() {
    let defaults = WorkerOptions::default();
    assert_eq!(defaults.driver, DriverMode::Native);
    assert_eq!(defaults.startup_policy, StartupPolicy::Fail);
    let mut env = environment();
    env.visible_quotas = vec![CpuQuota {
        quota_us: 100000,
        period_us: 100000,
    }];
    assert!(
        defaults
            .clone()
            .validate(&config(2), env.clone())
            .unwrap_err()
            .to_string()
            .contains("AllowSharing")
    );
    let shared = WorkerOptions {
        cpu_policy: CpuPolicy::AllowSharing,
        ..defaults
    }
    .validate(&config(2), env)
    .unwrap();
    assert_eq!(shared.shard_count(), 2);
    assert_eq!(shared.conservative_owner_limit(), 1);
    assert_eq!(shared.file_helpers_per_shard(), 1);
    assert_eq!(shared.cpu_workers(), 1);
}
#[test]
fn fractional_and_ancestor_limits_are_not_rounded_up() {
    let mut env = environment();
    env.visible_quotas = vec![
        CpuQuota {
            quota_us: 200000,
            period_us: 100000,
        },
        CpuQuota {
            quota_us: 150000,
            period_us: 100000,
        },
    ];
    assert!(
        WorkerOptions::default()
            .validate(&config(2), env.clone())
            .is_err()
    );
    env.visible_quotas.push(CpuQuota {
        quota_us: 10000,
        period_us: 100000,
    });
    assert_eq!(
        WorkerOptions::default()
            .validate(&config(1), env)
            .unwrap()
            .conservative_owner_limit(),
        1
    );
}
#[test]
fn affinity_requires_exact_distinct_allowed_owner_assignments() {
    for cpus in [vec![0], vec![0, 0], vec![0, 2]] {
        assert!(
            WorkerOptions {
                affinity: Some(cpus),
                ..Default::default()
            }
            .validate(&config(2), environment())
            .is_err()
        );
    }
    let worker = WorkerOptions {
        affinity: Some(vec![1, 0]),
        ..Default::default()
    }
    .validate(&config(2), environment())
    .unwrap();
    assert_eq!(worker.affinity_for(0), Some(1));
    assert_eq!(worker.affinity_for(1), Some(0));
}
#[test]
fn unknown_and_invalid_environment_never_become_unlimited() {
    let mut env = environment();
    env.quota_discovery = QuotaDiscovery::Unknown;
    assert!(
        WorkerOptions {
            cpu_policy: CpuPolicy::AllowSharing,
            ..Default::default()
        }
        .validate(&config(1), env)
        .is_err()
    );
    let mut env = environment();
    env.visible_quotas = vec![CpuQuota {
        quota_us: 1,
        period_us: 0,
    }];
    assert!(WorkerOptions::default().validate(&config(1), env).is_err());
    let mut env = environment();
    env.allowed_cpus = vec![0, 0];
    assert!(WorkerOptions::default().validate(&config(1), env).is_err());
    let mut env = environment();
    env.allowed_cpus.clear();
    assert!(WorkerOptions::default().validate(&config(1), env).is_err());
}
#[test]
fn maximal_integer_ratios_have_no_float_or_multiplication_overflow() {
    let mut env = environment();
    env.visible_quotas = vec![
        CpuQuota {
            quota_us: u64::MAX,
            period_us: u64::MAX,
        },
        CpuQuota {
            quota_us: u64::MAX - 1,
            period_us: u64::MAX,
        },
    ];
    assert_eq!(
        WorkerOptions::default()
            .validate(&config(1), env)
            .unwrap()
            .conservative_owner_limit(),
        1
    );
}
#[test]
fn per_thread_affinity_applies_and_reads_back_without_changing_parent() {
    let original = apply_current_affinity(None).unwrap();
    let cpu = original[0];
    let actual = std::thread::spawn(move || apply_current_affinity(Some(cpu)).unwrap())
        .join()
        .unwrap();
    assert_eq!(actual, vec![cpu]);
    assert_eq!(apply_current_affinity(None).unwrap(), original);
}

#[test]
fn real_linux_discovery_is_a_valid_visible_snapshot() {
    let env = CpuEnvironment::discover().unwrap();
    assert!(env.provenance.contains("only visible ancestors"));
    WorkerOptions::default().validate(&config(1), env).unwrap();
}
