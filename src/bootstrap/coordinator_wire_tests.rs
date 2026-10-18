//! Host-only transparent observation; never participates in broker semantics.
use std::{
    io::Read,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
pub(super) struct Observer {
    child: Option<Child>,
    pub port: u16,
    pub path: PathBuf,
}
impl Observer {
    pub fn start(upstream: u16, path: &Path) -> Self {
        let child = Command::new("python3")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tools/consume/observe_assigned_offsets.py"),
            )
            .arg(upstream.to_string())
            .arg(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut this = Self {
            child: Some(child),
            port: 0,
            path: path.to_owned(),
        };
        let mut output = this.child.as_mut().unwrap().stdout.take().unwrap();
        let fd = output.as_raw_fd();
        // Host fixture only: make startup observation finite without a detached
        // reader thread whose custody could outlive a failed child.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        assert!(flags >= 0);
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let end = Instant::now() + Duration::from_secs(10);
        let mut line = Vec::new();
        loop {
            assert!(Instant::now() < end, "bounded observer startup");
            let mut byte = [0];
            match output.read(&mut byte) {
                Ok(1) if byte[0] == b'\n' => break,
                Ok(1) => {
                    assert!(line.len() < 5);
                    line.push(byte[0]);
                }
                Ok(0) => panic!("observer exited before ready port"),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                other => panic!("observer ready read {other:?}"),
            }
        }
        this.port = std::str::from_utf8(&line).unwrap().parse().unwrap();
        this
    }
    pub fn pin_authority(&self, root: &Path) {
        let output = Command::new("python3")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tools/consume/assigned_offsets_wire_oracle.py"),
            )
            .arg(root)
            .arg(&self.path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "readonly closed-lifetime authority pin: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        eprintln!(
            "closed catalog lifetime {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    pub fn finish(&mut self) {
        if let Some(mut child) = self.child.take() {
            drop(child.stdin.take());
            let end = Instant::now() + Duration::from_secs(15);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if Instant::now() >= end {
                    child.kill().unwrap();
                    break child.wait().unwrap();
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            if !std::thread::panicking() {
                assert!(
                    status.success(),
                    "transparent observer actual exit {status}"
                );
            } else {
                eprintln!("observer cleanup actual exit {status}");
            }
        }
    }
}
impl Drop for Observer {
    fn drop(&mut self) {
        self.finish();
    }
}
