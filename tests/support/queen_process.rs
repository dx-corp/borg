//! Ports and processes for tests that must not race another test for a port.
//!
//! A test that binds port 0, drops the listener and then relies on that
//! port (to start a queen on it, or to find it closed) races every other
//! test for it: the kernel hands a freed port to the next bind.

use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;

/// A local port that refuses connections for as long as this lives: the
/// local port of a connected socket. Nothing listens on it, and no other
/// socket can bind it while the connection is open.
pub struct ClosedPort {
    _listener: std::net::TcpListener,
    held: std::net::TcpStream,
}

impl ClosedPort {
    pub fn hold() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let held = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        Self {
            _listener: listener,
            held,
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.held.local_addr().unwrap())
    }
}

/// A `borg queen run` child whose config says `"listen": "127.0.0.1:0"`:
/// the kernel picks its port, and the queen logs the address it bound.
pub struct QueenProcess {
    pub child: Child,
    stderr: Arc<Mutex<String>>,
    listening: Option<oneshot::Receiver<SocketAddr>>,
}

impl QueenProcess {
    /// Start `command`, a configured `borg queen run`, and read its log.
    pub fn spawn(mut command: Command) -> Self {
        let mut child = command
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let output = child.stderr.take().unwrap();
        let stderr = Arc::new(Mutex::new(String::new()));
        let (found, listening) = oneshot::channel();
        let log = Arc::clone(&stderr);
        tokio::spawn(async move {
            let mut found = Some(found);
            let mut lines = BufReader::new(output).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(address) = listening_address(&line)
                    && let Some(found) = found.take()
                {
                    let _ = found.send(address);
                }
                let mut log = log.lock().unwrap();
                log.push_str(&line);
                log.push('\n');
            }
        });
        Self {
            child,
            stderr,
            listening: Some(listening),
        }
    }

    /// The address the queen listens on, once it does. Ask once. Panics, with
    /// what the queen logged, if it exits first or takes longer than `within`.
    pub async fn listening(&mut self, within: Duration) -> SocketAddr {
        let listening = self
            .listening
            .take()
            .expect("the address is asked for once");
        match tokio::time::timeout(within, listening).await {
            Ok(Ok(address)) => address,
            Ok(Err(_)) => panic!("queen exited before it listened; stderr: {}", self.stderr()),
            Err(_) => panic!(
                "queen did not listen within {within:?}; stderr: {}",
                self.stderr()
            ),
        }
    }

    /// What the queen has logged so far.
    pub fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }
}

/// The address in the queen's `queen listening on <address>` log line.
fn listening_address(line: &str) -> Option<SocketAddr> {
    let (_, rest) = line.split_once("queen listening on ")?;
    let end = rest
        .find(|c: char| !(c.is_ascii_hexdigit() || matches!(c, '.' | ':' | '[' | ']')))
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}
