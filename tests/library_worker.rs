mod common;

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

fn spawn(library: &std::path::Path, prefix: &str) -> std::process::Child {
    Command::new(env!("CARGO_BIN_EXE_whisperbook-companion"))
        .arg("worker")
        .arg("--library")
        .arg(library)
        .args(["--prefix", prefix])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

#[test]
fn worker_keeps_state_between_calls() {
    let dir = tempfile::tempdir().unwrap();
    let lib = common::fake_library(dir.path());
    let mut child = spawn(&lib, "wb_fake");
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    for expected in [1, 2] {
        let req = json!({"store":"/tmp/store-x","invocation":{"execution_id":"e1","attempt_id":"a1","request":{"payload":{}}}});
        writeln!(stdin, "{req}").unwrap();
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        let event: Value = serde_json::from_str(reply["output"].as_str().unwrap().trim()).unwrap();
        assert_eq!(event["type"], "completed");
        assert_eq!(event["execution_id"], "e1");
        assert_eq!(event["result"]["calls"], expected);
        assert_eq!(event["result"]["store"], "/tmp/store-x");
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn worker_reports_missing_symbol() {
    let dir = tempfile::tempdir().unwrap();
    let lib = common::fake_library(dir.path());
    let mut child = spawn(&lib, "wb_absent");
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let reply: Value = serde_json::from_str(&line).unwrap();
    assert!(reply["error"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(child.wait().unwrap().code(), Some(2));
}
