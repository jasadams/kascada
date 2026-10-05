//! Qualification of the actual KAS-8 foundation, not Kafka or storage semantics.
use kascada::config::{BrokerConfig, MIB};
use kascada::runtime::{Foundation, Phase, WorkerError};
use kascada::worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions};
use std::{
    cell::Cell,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
fn quote(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
fn cpu_ticks() -> Result<u64, Box<dyn std::error::Error>> {
    let stat = std::fs::read_to_string("/proc/self/stat")?;
    let fields = stat
        .rsplit_once(") ")
        .ok_or("bad /proc/self/stat")?
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    Ok(fields
        .get(11)
        .ok_or("missing utime")?
        .parse::<u64>()?
        .checked_add(fields.get(12).ok_or("missing stime")?.parse::<u64>()?)
        .ok_or("CPU tick overflow")?)
}
fn rss() -> Result<u64, Box<dyn std::error::Error>> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let value = status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .ok_or("missing VmRSS")?;
    Ok(value
        .split_whitespace()
        .next()
        .ok_or("missing RSS")?
        .parse::<u64>()?
        .checked_mul(1024)
        .ok_or("RSS overflow")?)
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut mode = String::from("native");
    let mut seconds = 10u64;
    let mut affinity = None;
    let mut failure = String::from("none");
    let mut args = std::env::args().skip(1);
    while let Some(key) = args.next() {
        let value = args.next().ok_or("option needs a value")?;
        match key.as_str() {
            "--mode" => mode = value,
            "--seconds" => seconds = value.parse()?,
            "--failure" => failure = value,
            "--affinity" => {
                affinity = Some(
                    value
                        .split(',')
                        .map(str::parse::<usize>)
                        .collect::<Result<Vec<_>, _>>()?,
                )
            }
            _ => return Err(format!("unknown option {key}").into()),
        }
    }
    if !(10..=30).contains(&seconds) || !["none", "owner", "task"].contains(&failure.as_str()) {
        return Err("seconds must be10..30 and failure none/owner/task".into());
    }
    let (driver, startup_policy) = match mode.as_str() {
        "native" => (DriverMode::Native, StartupPolicy::Fail),
        "polling" => (DriverMode::Polling, StartupPolicy::Fail),
        "fallback" => (DriverMode::Native, StartupPolicy::RestartPolling),
        _ => return Err("mode must be native/polling/fallback".into()),
    };
    let config = BrokerConfig {
        shards: 2,
        memory_limit_bytes: 768 * MIB,
        ..Default::default()
    }
    .validate()?;
    let environment = CpuEnvironment::discover()?;
    let quotas = environment
        .visible_quotas
        .iter()
        .map(|q| {
            format!(
                "{{\"quota_us\":{},\"period_us\":{}}}",
                q.quota_us, q.period_us
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let provenance = quote(&environment.provenance);
    let validated = WorkerOptions {
        driver,
        startup_policy,
        affinity,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&config, environment)?;
    let initialized = Arc::new(AtomicUsize::new(0));
    let children_done = Arc::new(AtomicUsize::new(0));
    let owners_done = Arc::new(AtomicUsize::new(0));
    let helper_jobs_done = Arc::new(AtomicUsize::new(0));
    let helper_threads = Arc::new(Mutex::new(vec![None; 2]));
    let helper_done = helper_jobs_done.clone();
    let helper_ids = helper_threads.clone();
    let injected = failure.clone();
    let a = initialized.clone();
    let b = children_done.clone();
    let c = owners_done.clone();
    let started = Foundation::start(validated, move |ctx| {
        let initialized = a.clone();
        let children_done = b.clone();
        let owners_done = c.clone();
        let injected = injected.clone();
        let helper_done = helper_done.clone();
        let helper_ids = helper_ids.clone();
        async move {
            let owner_thread = thread::current().id();
            let local = Rc::new(Cell::new(0u64));
            let child_local = local.clone();
            let token = ctx.token();
            ctx.validate(&token)?;
            let child_ctx = ctx.clone();
            let child_failure = injected.clone();
            ctx.spawn(async move {
                assert_eq!(thread::current().id(), owner_thread);
                // Exactly two small diagnostic jobs, one per admitted child.
                // Exercise explicit Asyncify dispatch, not a production F4 adapter.
                let operation = compio::driver::op::Asyncify::new(|| {
                    compio::BufResult(
                        std::fs::metadata("/proc/self/status").map(|_| 0usize),
                        thread::current().id(),
                    )
                });
                let compio::BufResult(result, completed) =
                    compio::runtime::Runtime::current().submit(operation).await;
                result.map_err(|e| WorkerError(format!("qualification helper metadata: {e}")))?;
                let helper_thread = compio::buf::IntoInner::into_inner(completed);
                assert_ne!(helper_thread, owner_thread);
                assert_eq!(thread::current().id(), owner_thread);
                helper_ids.lock().expect("helper evidence")[child_ctx.shard()] =
                    Some(helper_thread);
                helper_done.fetch_add(1, Ordering::SeqCst);
                compio::time::sleep(Duration::from_millis(10)).await;
                assert_eq!(thread::current().id(), owner_thread);
                child_local.set(1);
                initialized.fetch_add(1, Ordering::SeqCst);
                child_ctx.stop()?.await;
                assert_eq!(thread::current().id(), owner_thread);
                assert_eq!(child_local.get(), 1);
                assert!(child_ctx.validate(&token).is_err());
                child_local.set(2);
                children_done.fetch_add(1, Ordering::SeqCst);
                if child_failure == "task" && child_ctx.shard() == 0 {
                    return Err(WorkerError("qualification injected task failure".into()));
                }
                Ok(())
            })
            .map_err(|e| WorkerError(format!("qualification child admission: {e}")))?;
            ctx.stop()?.await;
            assert_eq!(thread::current().id(), owner_thread);
            assert!(ctx.validate(&ctx.token()).is_err());
            owners_done.fetch_add(1, Ordering::SeqCst);
            if injected == "owner" && ctx.shard() == 0 {
                return Err(WorkerError("qualification injected owner failure".into()));
            }
            Ok(())
        }
    });
    let mut foundation = match started {
        Ok(f) => f,
        Err(error) => {
            println!(
                "{{\"status\":\"startup_failed\",\"pass\":false,\"requested_mode\":{},\"error\":{},\"visible_quotas\":[{}],\"environment\":{}}}",
                quote(&mode),
                quote(&error.to_string()),
                quotas,
                provenance
            );
            return Err("worker startup failed (reported above)".into());
        }
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while initialized.load(Ordering::SeqCst) != 2 && Instant::now() < deadline {
        if foundation.phase() == Phase::Failed {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    if initialized.load(Ordering::SeqCst) != 2 {
        return Err("both local children did not initialize before bounded deadline".into());
    }
    let reports = foundation.reports();
    let startup_failure = foundation.startup_failure().map(|e| e.0.clone());
    let before_cpu = cpu_ticks()?;
    let before_rss = rss()?;
    let idle_start = Instant::now();
    thread::sleep(Duration::from_secs(seconds));
    let after_cpu = cpu_ticks()?;
    let after_rss = rss()?;
    let idle_seconds = idle_start.elapsed().as_secs_f64();
    // SAFETY: sysconf has no pointer arguments or ownership effects.
    let ticks_per_second = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if ticks_per_second <= 0 {
        return Err("invalid sysconf CLK_TCK".into());
    }
    let cpu_percent = after_cpu
        .checked_sub(before_cpu)
        .ok_or("CPU ticks moved backwards")? as f64
        / ticks_per_second as f64
        / idle_seconds
        * 100.;
    let drain = foundation.drain(Duration::from_secs(10))?;
    let phase = foundation.phase();
    let expected_failure = failure != "none";
    let failure_matches = match (&drain.failure, failure.as_str()) {
        (None, "none") => true,
        (Some(e), "owner") => e.0.contains("injected owner failure"),
        (Some(e), "task") => e.0.contains("injected task failure"),
        _ => false,
    };
    let expected_driver = if mode == "native" {
        DriverMode::Native
    } else if mode == "polling" {
        DriverMode::Polling
    } else {
        reports[0].driver
    };
    let pass = reports.len() == 2
        && drain.owners.len() == 2
        && reports[0].thread != reports[1].thread
        && reports.iter().all(|r| r.driver == expected_driver)
        && helper_jobs_done.load(Ordering::SeqCst) == 2
        && helper_threads
            .lock()
            .expect("helper evidence")
            .iter()
            .all(Option::is_some)
        && initialized.load(Ordering::SeqCst) == 2
        && children_done.load(Ordering::SeqCst) == 2
        && owners_done.load(Ordering::SeqCst) == 2
        && idle_seconds >= 10.
        && failure_matches
        && phase
            == if expected_failure {
                Phase::Failed
            } else {
                Phase::Joined
            };
    let owners = reports
        .iter()
        .map(|r| {
            format!(
                "{{\"shard\":{},\"actual_driver\":{},\"thread\":{},\"allowed_cpus\":{:?}}}",
                r.shard,
                quote(&format!("{:?}", r.driver)),
                quote(&format!("{:?}", r.thread)),
                r.allowed_cpus
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "{{\"status\":\"drained\",\"pass\":{pass},\"requested_mode\":{},\"failure_case\":{},\"phase\":{},\"owners\":[{}],\"owner_joins\":{},\"children_done\":{},\"owners_done\":{},\"drain_failure\":{},\"startup_failure\":{},\"helper_jobs_done\":{},\"helper_threads\":[{}],\"idle_seconds\":{idle_seconds},\"idle_cpu_percent_one_core\":{cpu_percent},\"idle_endpoint_rss_max_bytes\":{},\"visible_quotas\":[{}],\"environment\":{}}}",
        quote(&mode),
        quote(&failure),
        quote(&format!("{phase:?}")),
        owners,
        drain.owners.len(),
        children_done.load(Ordering::SeqCst),
        owners_done.load(Ordering::SeqCst),
        drain
            .failure
            .as_ref()
            .map_or("null".into(), |e| quote(&e.0)),
        startup_failure.as_ref().map_or("null".into(), |e| quote(e)),
        helper_jobs_done.load(Ordering::SeqCst),
        helper_threads
            .lock()
            .expect("helper evidence")
            .iter()
            .map(|id| id.map_or("null".into(), |id| quote(&format!("{id:?}"))))
            .collect::<Vec<_>>()
            .join(","),
        before_rss.max(after_rss),
        quotas,
        provenance
    );
    if !pass {
        return Err("foundation qualification checks failed".into());
    }
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("runtime qualification: {error}");
        std::process::exit(1);
    }
}
