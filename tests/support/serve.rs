//! `kascada serve` as a process of its own, which a test can kill with SIGKILL.

#![allow(dead_code)] // Each test target uses its own part of it.

use super::wire::Client;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

/// A running broker, killed when dropped.
pub struct Served {
    child: Child,
    pub address: String,
    dir: TempDir,
    args: Vec<String>,
    env: Vec<(String, String)>,
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Served {
    /// Kill the broker with SIGKILL and start it again, on the same address and data
    /// directory.
    pub async fn kill_and_restart(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.child = spawn(&self.address, &self.dir, &self.args, &self.env);
        self.ready().await;
    }

    async fn ready(&self) {
        for _ in 0..600 {
            if Client::try_connect(&self.address).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("kascada did not start with {:?} {:?}", self.args, self.env);
    }
}

fn spawn(address: &str, dir: &TempDir, args: &[String], env: &[(String, String)]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_kascada"))
        .args(["serve", "--listener", &format!("{address}={address}")])
        .arg("--data-dir")
        .arg(dir.path())
        .args(args)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

pub async fn serve(args: &[&str], env: &[(&str, &str)]) -> Served {
    let dir = tempfile::tempdir().unwrap();
    // A port that was free a moment ago.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let address = format!("127.0.0.1:{port}");
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let env: Vec<(String, String)> = env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let served = Served {
        child: spawn(&address, &dir, &args, &env),
        address,
        dir,
        args,
        env,
    };
    served.ready().await;
    served
}
