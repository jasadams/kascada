//! Linux worker placement and visible CPU bandwidth policy (KAS-8).
//! Discovery is a startup snapshot. It cannot see ancestors hidden by a cgroup
//! namespace, reserve CPU capacity, or promise quota/affinity will remain unchanged.
use crate::config::ValidatedConfig;
use std::{
    collections::BTreeSet,
    error::Error,
    fmt,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};
#[cfg(not(target_os = "linux"))]
compile_error!("Kascada worker qualification currently supports Linux only");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverMode {
    Native,
    Polling,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartupPolicy {
    Fail,
    RestartPolling,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CpuPolicy {
    RespectVisibleQuota,
    AllowSharing,
}
#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub driver: DriverMode,
    pub startup_policy: StartupPolicy,
    pub affinity: Option<Vec<usize>>,
    pub cpu_policy: CpuPolicy,
}
impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            driver: DriverMode::Native,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::RespectVisibleQuota,
        }
    }
}
/// A finite Linux cpu.max ratio, kept as integers rather than rounded floats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuQuota {
    pub quota_us: u64,
    pub period_us: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaDiscovery {
    VisibleHierarchy,
    Unknown,
}
/// Injectable environment snapshot. Validation distrusts even caller-built fields.
/// Empty finite quotas means visibly unlimited only with VisibleHierarchy status.
#[derive(Clone, Debug)]
pub struct CpuEnvironment {
    pub allowed_cpus: Vec<usize>,
    pub visible_quotas: Vec<CpuQuota>,
    pub quota_discovery: QuotaDiscovery,
    pub provenance: String,
}
#[derive(Clone, Debug)]
pub struct ValidatedWorkers {
    config: ValidatedConfig,
    options: WorkerOptions,
    environment: CpuEnvironment,
    conservative_owner_limit: usize,
}
impl ValidatedWorkers {
    pub fn config(&self) -> &ValidatedConfig {
        &self.config
    }
    pub fn options(&self) -> &WorkerOptions {
        &self.options
    }
    pub fn environment(&self) -> &CpuEnvironment {
        &self.environment
    }
    pub fn shard_count(&self) -> usize {
        self.config.raw().shards as usize
    }
    pub fn file_helpers_per_shard(&self) -> usize {
        self.config.raw().file_helpers_per_shard as usize
    }
    pub fn cpu_workers(&self) -> usize {
        self.config.raw().cpu_workers as usize
    }
    pub fn affinity_for(&self, shard: usize) -> Option<usize> {
        self.options
            .affinity
            .as_ref()
            .and_then(|a| a.get(shard))
            .copied()
    }
    pub fn conservative_owner_limit(&self) -> usize {
        self.conservative_owner_limit
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerConfigError(String);
impl fmt::Display for WorkerConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl Error for WorkerConfigError {}
fn fail(message: impl Into<String>) -> WorkerConfigError {
    WorkerConfigError(message.into())
}
fn require(ok: bool, message: impl Into<String>) -> Result<(), WorkerConfigError> {
    if ok { Ok(()) } else { Err(fail(message)) }
}
impl WorkerOptions {
    pub fn validate(
        self,
        config: &ValidatedConfig,
        env: CpuEnvironment,
    ) -> Result<ValidatedWorkers, WorkerConfigError> {
        require(
            env.quota_discovery == QuotaDiscovery::VisibleHierarchy,
            "CPU quota discovery is unknown; establish the visible cgroup hierarchy before startup",
        )?;
        require(
            !env.provenance.is_empty() && env.provenance.len() <= 64 * 1024,
            "CPU environment provenance must be explicit and bounded to 64KiB",
        )?;
        require(!env.allowed_cpus.is_empty(), "allowed CPU mask is empty")?;
        require(
            env.allowed_cpus.len() <= libc::CPU_SETSIZE as usize,
            "allowed CPU mask exceeds supported CPU_SETSIZE",
        )?;
        let allowed: BTreeSet<_> = env.allowed_cpus.iter().copied().collect();
        require(
            allowed.len() == env.allowed_cpus.len(),
            "allowed CPU snapshot contains duplicates",
        )?;
        require(
            allowed.iter().all(|cpu| *cpu < libc::CPU_SETSIZE as usize),
            "CPU ID exceeds supported CPU_SETSIZE",
        )?;
        require(
            env.visible_quotas.len() <= 256,
            "visible quota hierarchy exceeds bounded 256 ancestors",
        )?;
        let mut smallest: Option<CpuQuota> = None;
        for quota in &env.visible_quotas {
            require(
                quota.quota_us > 0 && quota.period_us > 0,
                "finite CPU quota and period must both be positive",
            )?;
            let replace = match smallest {
                None => true,
                Some(old) => {
                    let left = (quota.quota_us as u128)
                        .checked_mul(old.period_us as u128)
                        .ok_or_else(|| fail("CPU quota comparison overflow"))?;
                    let right = (old.quota_us as u128)
                        .checked_mul(quota.period_us as u128)
                        .ok_or_else(|| fail("CPU quota comparison overflow"))?;
                    left < right
                }
            };
            if replace {
                smallest = Some(*quota);
            }
        }
        let conservative_owner_limit = smallest.map_or(allowed.len(), |q| {
            // Fractional CPU still permits one owner; all helpers share its budget.
            let whole = q.quota_us / q.period_us;
            usize::try_from(whole)
                .unwrap_or(usize::MAX)
                .max(1)
                .min(allowed.len())
        });
        let count = config.raw().shards as usize; // ValidatedConfig bounds this to 1..=2.
        if self.cpu_policy == CpuPolicy::RespectVisibleQuota {
            require(
                count <= conservative_owner_limit,
                format!(
                    "{count} owners exceed conservative visible CPU limit {conservative_owner_limit}; reduce shards or explicitly select AllowSharing"
                ),
            )?;
        }
        if let Some(cpus) = &self.affinity {
            require(
                cpus.len() == count,
                format!("affinity must contain exactly {count} owner CPU IDs"),
            )?;
            let unique: BTreeSet<_> = cpus.iter().copied().collect();
            require(
                unique.len() == cpus.len(),
                "owner affinity CPU IDs must be distinct",
            )?;
            require(
                cpus.iter().all(|cpu| allowed.contains(cpu)),
                "owner affinity CPU is outside the allowed snapshot mask",
            )?;
        }
        Ok(ValidatedWorkers {
            config: config.clone(),
            options: self,
            environment: env,
            conservative_owner_limit,
        })
    }
}

/// Called on each dedicated owner thread before its readiness report.
/// An inherited affinity may have changed since validation, so recheck and read back.
pub fn apply_current_affinity(cpu: Option<usize>) -> Result<Vec<usize>, WorkerConfigError> {
    let before = current_affinity()?;
    if let Some(cpu) = cpu {
        require(
            cpu < libc::CPU_SETSIZE as usize && before.contains(&cpu),
            format!("requested CPU {cpu} is outside this worker's current allowed mask"),
        )?;
        // SAFETY: initialized mask, in-range index, and pointer/size match cpu_set_t.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe {
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(cpu, &mut set);
        }
        // pid zero targets this calling thread only.
        if unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) } != 0 {
            return Err(fail(format!(
                "worker sched_setaffinity CPU {cpu}: {}",
                std::io::Error::last_os_error()
            )));
        }
        let actual = current_affinity()?;
        require(
            actual == [cpu],
            format!("worker affinity readback differs from requested CPU {cpu}: {actual:?}"),
        )?;
        Ok(actual)
    } else {
        Ok(before)
    }
}
fn current_affinity() -> Result<Vec<usize>, WorkerConfigError> {
    // SAFETY: cpu_set_t is plain zeroable storage; syscall fills exactly its size.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } != 0 {
        return Err(fail(format!(
            "sched_getaffinity (CPU_SETSIZE {} supported): {}",
            libc::CPU_SETSIZE,
            std::io::Error::last_os_error()
        )));
    }
    let cpus = (0..libc::CPU_SETSIZE as usize)
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) })
        .collect::<Vec<_>>();
    require(
        !cpus.is_empty(),
        "sched_getaffinity returned an empty CPU mask",
    )?;
    Ok(cpus)
}
impl CpuEnvironment {
    pub fn discover() -> Result<Self, WorkerConfigError> {
        let allowed_cpus = current_affinity()?;
        let membership = read_bounded(Path::new("/proc/self/cgroup"), 64 * 1024)?;
        let process = cgroup_path(&membership)?;
        let mounts = read_bounded(Path::new("/proc/self/mountinfo"), 1024 * 1024)?;
        let (root, mount) = cgroup_mount(&mounts, &process)?;
        let suffix = process
            .strip_prefix(&root)
            .map_err(|_| fail("process cgroup is outside selected cgroup2 mount root"))?;
        let mut node = mount.join(suffix);
        let mut quotas = Vec::new();
        let mut paths = Vec::new();
        let mut depth = 0;
        loop {
            depth += 1;
            require(
                depth <= 256,
                "visible cgroup hierarchy exceeds bounded 256 ancestors",
            )?;
            let file = node.join("cpu.max");
            match read_bounded(&file, 128) {
                Ok(text) => {
                    if let Some(quota) = parse_cpu_max(&text)
                        .map_err(|e| fail(format!("parse {}: {e}", file.display())))?
                    {
                        quotas.push(quota);
                    }
                    paths.push(file.display().to_string());
                }
                Err(error) if matches!(std::fs::metadata(&file), Err(e) if e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    // cpu.max legitimately does not exist at a cgroup2 root or
                    // where CPU control is not enabled. Parent controls still apply.
                    if !node.is_dir() {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
            if node == mount {
                break;
            }
            require(node.pop(), "cgroup traversal escaped its mount")?;
            require(
                node.starts_with(&mount),
                "cgroup traversal escaped its mount",
            )?;
        }
        // A mount root without cpu.max can be the true hierarchy root. With a
        // non-root process path, no readable quota files is an unknown snapshot.
        require(
            !paths.is_empty() || (process == root && root == Path::new("/")),
            "no readable CPU quota interfaces in the visible process hierarchy; quota status is unknown",
        )?;
        Ok(Self {
            allowed_cpus,
            visible_quotas: quotas,
            quota_discovery: QuotaDiscovery::VisibleHierarchy,
            provenance: format!(
                "sched_getaffinity; cgroup2 root={} mount={} membership={}; checked {:?}; only visible ancestors, namespace-hidden ancestors and future changes are unobserved",
                root.display(),
                mount.display(),
                process.display(),
                paths
            ),
        })
    }
}
fn read_bounded(path: &Path, limit: usize) -> Result<String, WorkerConfigError> {
    let file = File::open(path).map_err(|e| fail(format!("read {}: {e}", path.display())))?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| fail(format!("read {}: {e}", path.display())))?;
    require(
        bytes.len() <= limit,
        format!(
            "{} exceeds bounded {limit}-byte discovery input",
            path.display()
        ),
    )?;
    String::from_utf8(bytes).map_err(|_| fail(format!("{} is not UTF-8", path.display())))
}
fn parse_cpu_max(text: &str) -> Result<Option<CpuQuota>, WorkerConfigError> {
    let parts = text.split_whitespace().collect::<Vec<_>>();
    require(
        parts.len() == 2,
        "cpu.max must contain exactly quota and period",
    )?;
    require(
        parts[1].bytes().all(|b| b.is_ascii_digit()),
        "cpu.max period must use decimal digits",
    )?;
    let period = parts[1]
        .parse::<u64>()
        .map_err(|_| fail("cpu.max period is not an unsigned integer"))?;
    require(period > 0, "cpu.max period must be positive")?;
    if parts[0] == "max" {
        return Ok(None);
    }
    require(
        parts[0].bytes().all(|b| b.is_ascii_digit()),
        "cpu.max quota must use decimal digits or max",
    )?;
    let quota = parts[0]
        .parse::<u64>()
        .map_err(|_| fail("cpu.max quota is not an unsigned integer or max"))?;
    require(quota > 0, "cpu.max finite quota must be positive")?;
    Ok(Some(CpuQuota {
        quota_us: quota,
        period_us: period,
    }))
}
fn absolute_clean(path: PathBuf) -> Result<PathBuf, WorkerConfigError> {
    require(
        path.is_absolute()
            && !path
                .to_string_lossy()
                .split('/')
                .any(|part| matches!(part, "." | ".."))
            && !path.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir | std::path::Component::CurDir
                )
            }),
        "cgroup discovery path must be absolute without traversal",
    )?;
    Ok(path)
}
fn cgroup_path(text: &str) -> Result<PathBuf, WorkerConfigError> {
    let mut paths = text.lines().filter_map(|line| line.strip_prefix("0::"));
    let path = paths
        .next()
        .ok_or_else(|| fail("Linux cgroup v2 membership not found; cgroup v1 is unqualified"))?;
    require(paths.next().is_none(), "duplicate cgroup v2 memberships")?;
    absolute_clean(PathBuf::from(path))
}
fn unescape_mount(text: &str) -> Result<PathBuf, WorkerConfigError> {
    let mut value = String::new();
    let mut rest = text;
    while let Some(index) = rest.find('\\') {
        value.push_str(&rest[..index]);
        let escaped = &rest[index..];
        let (character, length) = if escaped.starts_with("\\040") {
            (' ', 4)
        } else if escaped.starts_with("\\011") {
            ('\t', 4)
        } else if escaped.starts_with("\\012") {
            ('\n', 4)
        } else if escaped.starts_with("\\134") {
            ('\\', 4)
        } else {
            return Err(fail("unsupported mountinfo path escape"));
        };
        value.push(character);
        rest = &escaped[length..];
    }
    value.push_str(rest);
    absolute_clean(PathBuf::from(value))
}
fn cgroup_mount(text: &str, process: &Path) -> Result<(PathBuf, PathBuf), WorkerConfigError> {
    let mut selected: Option<(PathBuf, PathBuf)> = None;
    for line in text.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            return Err(fail("malformed mountinfo separator"));
        };
        if after.split_whitespace().next() != Some("cgroup2") {
            continue;
        }
        let fields = before.split_whitespace().collect::<Vec<_>>();
        require(fields.len() >= 6, "malformed cgroup2 mountinfo fields")?;
        let root = unescape_mount(fields[3])?;
        let mount = unescape_mount(fields[4])?;
        if process.starts_with(&root)
            && selected
                .as_ref()
                .is_none_or(|(old, _)| root.components().count() > old.components().count())
        {
            selected = Some((root, mount));
        }
    }
    selected.ok_or_else(|| fail("no visible cgroup2 mount contains process membership"))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cpu_max_is_strict_and_integer_based() {
        assert_eq!(parse_cpu_max("max 100000\n").unwrap(), None);
        assert_eq!(
            parse_cpu_max("10000 100000").unwrap(),
            Some(CpuQuota {
                quota_us: 10000,
                period_us: 100000
            })
        );
        for value in [
            "",
            "max",
            "max 0",
            "0 100000",
            "-1 100000",
            "+1 100000",
            "1 +100000",
            "100 0",
            "1 2 extra",
            "18446744073709551616 1",
        ] {
            assert!(parse_cpu_max(value).is_err(), "{value}");
        }
    }
    #[test]
    fn membership_and_mount_roots_are_component_matched() {
        let process = cgroup_path("0::/user.slice/work.scope\n").unwrap();
        let mounts = "1 0 0:1 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n2 0 0:1 /user.slice /visible\\040control rw - cgroup2 cgroup2 rw\n";
        assert_eq!(
            cgroup_mount(mounts, &process).unwrap(),
            (
                PathBuf::from("/user.slice"),
                PathBuf::from("/visible control")
            )
        );
        for value in [
            "1:cpu:/x",
            "0::relative",
            "0::/a/../b",
            "0::/a/./b",
            "0::/a\n0::/b",
        ] {
            assert!(cgroup_path(value).is_err());
        }
        assert!(cgroup_mount("1 0 0:1 /users /mount rw - cgroup2 cgroup2 rw", &process).is_err());
        assert!(unescape_mount("/path\\999").is_err());
    }
}
