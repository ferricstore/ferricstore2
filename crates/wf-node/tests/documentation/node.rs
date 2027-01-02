//! A node of its own for the examples of one page, asked over HTTP.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::{Value, json};

use super::{TestResult, store};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// A running node with nothing in it; it goes, and its data with it, when
/// this is dropped.
pub(super) struct Node {
    child: Child,
    dir: PathBuf,
    port: u16,
}

impl Node {
    pub(super) fn start() -> TestResult<Self> {
        let suffix = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("wf-docs-{}-{suffix}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let bucket = format!("http://127.0.0.1:{}", store::start()?);
        let mut child = Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
            .args(["--port", "0", "--shards", "2"])
            .args(["--http-enabled", "true", "--http-port", "0"])
            .args(["--archive-url", "s3://my-flows/examples"])
            // A Flow packed on its way to disk would be in a second pack too
            // (ADR-068, decision 7), and the page shows one.
            .args([
                "--archive-classes",
                "audit",
                "--archive-max-wait-ms",
                "2000",
            ])
            .env("AWS_ENDPOINT_URL", bucket)
            .env("AWS_ALLOW_HTTP", "true")
            .env("AWS_REGION", "eu-central-1")
            .env("AWS_ACCESS_KEY_ID", "examples")
            .env("AWS_SECRET_ACCESS_KEY", "examples")
            .args(["--stop-with-stdin", "true", "--data-dir"])
            .arg(&dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdout = child.stdout.take().ok_or("no standard output")?;
        let mut node = Self {
            child,
            dir,
            port: 0,
        };
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line)?;
        node.port = line
            .split_whitespace()
            .find_map(|field| field.strip_prefix("http_port="))
            .ok_or_else(|| format!("the node did not start: {line:?}"))?
            .parse()?;
        Ok(node)
    }

    /// What `command` answers, as the pages write it: its value, or its
    /// error under `error`.
    pub(super) fn ask(&self, command: &Value) -> TestResult<Value> {
        let body = json!({ "commands": [command] }).to_string();
        let mut stream = TcpStream::connect(("127.0.0.1", self.port))?;
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        write!(
            stream,
            "POST /v1/commands HTTP/1.1\r\nHost: localhost\r\n\
             Authorization: Basic ZGVmYXVsdDo=\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer)?;
        let (_head, body) = answer.split_once("\r\n\r\n").ok_or("no answer")?;
        let mut answer: Value = serde_json::from_str(body)?;
        let result = answer
            .pointer_mut("/results/0")
            .map(Value::take)
            .ok_or_else(|| format!("refused whole: {body}"))?;
        Ok(match result.get("value") {
            Some(value) => value.clone(),
            None => json!({ "error": result.get("error") }),
        })
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _waited = self.child.wait();
        let _removed = std::fs::remove_dir_all(&self.dir);
    }
}
