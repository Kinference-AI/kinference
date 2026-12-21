//! gatewayd's command line.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn exit_code(args: &[&str]) -> Option<i32> {
    Command::new(env!("CARGO_BIN_EXE_gatewayd"))
        .args(args)
        .output()
        .expect("gatewayd runs")
        .status
        .code()
}

/// clap exits with 2 on a usage error.
const USAGE: Option<i32> = Some(2);

#[test]
fn gatewayd_without_a_control_plane_is_a_usage_error() {
    assert_eq!(exit_code(&[]), USAGE);
}

#[test]
fn gatewayd_has_no_config_flag() {
    let args = [
        "--config",
        "x",
        "--control-plane",
        "http://127.0.0.1:1",
        "--client-id",
        "t",
    ];
    assert_eq!(exit_code(&args), USAGE);
}

/// A gatewayd that no control plane answers, on `listen_addr`.
fn spawn_on(listen_addr: &str) -> Child {
    Command::new(env!("CARGO_BIN_EXE_gatewayd"))
        .args(["--control-plane", "http://127.0.0.1:1", "--client-id", "t"])
        .args(["--listen-addr", listen_addr])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("gatewayd runs")
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// gatewayd listens before the stream connects, and answers 503 on an
/// API path while it holds no pool.
#[test]
fn gatewayd_listens_on_the_listen_addr_at_startup() {
    let addr = format!("127.0.0.1:{}", free_port());
    let mut gatewayd = spawn_on(&addr);

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream = loop {
        match TcpStream::connect(&addr) {
            Ok(stream) => break stream,
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => {
                let _ = gatewayd.kill();
                panic!("gatewayd never listened on {addr}: {e}");
            }
        }
    };
    stream
        .write_all(
            b"POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\
              content-length: 0\r\n\r\n",
        )
        .unwrap();
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    let _ = gatewayd.kill();
    let _ = gatewayd.wait();

    assert!(response.starts_with("HTTP/1.1 503 "), "{response}");
}

/// A `--listen-addr` that another process holds ends gatewayd with an
/// error that names the address.
#[test]
fn a_taken_listen_addr_ends_gatewayd() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let mut gatewayd = spawn_on(&addr);

    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = gatewayd.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = gatewayd.kill();
            panic!("gatewayd kept running on a taken address");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    gatewayd
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();

    assert_eq!(status.code(), Some(1));
    assert!(stderr.contains(&addr), "{stderr}");
}
