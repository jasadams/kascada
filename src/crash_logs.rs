//! The logs of a crash test: every process of it writes its own, with times from the
//! same clock. A test that passes shows none of them. One that fails keeps them all
//! under `target/crash-logs/` and prints the end of each.

use std::path::{Path, PathBuf};

/// How much of each log a failed test prints. The kept file has all of it.
const PRINTED: usize = 150;

/// Called first by every process of a crash test: log what the broker and the clients do
/// to stderr, which goes to the process's log.
pub(crate) fn subscribe() {
    tracing_subscriber::fmt()
        .with_env_filter("kascada=debug")
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
}

/// A crash test's data directory and logs.
pub(crate) struct CrashDir(tempfile::TempDir);

impl CrashDir {
    pub(crate) fn new() -> CrashDir {
        CrashDir(tempfile::tempdir().unwrap())
    }

    pub(crate) fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for CrashDir {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let target = std::env::var_os("CARGO_TARGET_DIR")
            .map_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("target"), PathBuf::from);
        // A test's thread has its name.
        let name = std::thread::current().name().unwrap_or("test").replace("::", ".");
        keep(self.path(), &target.join("crash-logs").join(name));
    }
}

/// What a process of the test has logged so far.
pub(crate) fn read(dir: &Path, role: &str) -> String {
    std::fs::read_to_string(dir.join(format!("{role}.log"))).unwrap_or_default()
}

fn keep(from: &Path, to: &Path) {
    let logs: Vec<_> = std::fs::read_dir(from)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|file| file.path().extension().is_some_and(|e| e == "log"))
        .collect();
    if logs.is_empty() {
        return;
    }
    let _ = std::fs::create_dir_all(to);
    for file in logs {
        let path = file.path();
        let _ = std::fs::copy(&path, to.join(file.file_name()));
        let text = String::from_utf8_lossy(&std::fs::read(&path).unwrap_or_default()).into_owned();
        let lines: Vec<&str> = text.lines().collect();
        println!("\n==== {}", file.file_name().to_string_lossy());
        let start = lines.len().saturating_sub(PRINTED);
        // A position that went back is worth seeing however long ago it was.
        for line in lines[..start].iter().filter(|l| l.contains("lowered=true")) {
            println!("{line}");
        }
        for line in &lines[start..] {
            println!("{line}");
        }
    }
    println!("\nthe whole logs are in {}", to.display());
}

/// What this thread logs while `run` runs.
pub(crate) fn logged(run: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Lines(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Lines {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let lines = Lines::default();
    let writer = lines.clone();
    let subscriber = tracing_subscriber::fmt().with_writer(move || writer.clone()).finish();
    // With a single subscriber in the process, a message first reached on another
    // test's thread, which has none, would be turned off for this one too.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    tracing::subscriber::with_default(subscriber, run);
    String::from_utf8(lines.0.lock().unwrap().clone()).unwrap()
}
