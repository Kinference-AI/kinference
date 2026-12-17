//! gatewayd's command line.

use std::process::Command;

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
