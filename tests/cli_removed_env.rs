//! Process-level tests for the environment variables that are no longer read
//! into options. They are rejected before any request is sent, so no S3
//! access is needed. Accepted variables are checked with an endpoint that
//! refuses the connection.

use std::process::{Command, Output};

/// Build an s3ls command that does not inherit the environment of the host, so
/// that an exported variable (e.g. `JSON`, `TARGET_PROFILE`) cannot change the
/// result.
fn s3ls_command() -> Command {
    // Windows needs SystemRoot to open a socket, and coverage tools set
    // LLVM_PROFILE_FILE.
    const INHERITED_ENV_VARS: [&str; 2] = ["SystemRoot", "LLVM_PROFILE_FILE"];

    let mut command = Command::new(env!("CARGO_BIN_EXE_s3ls"));
    command.env_clear();
    for name in INHERITED_ENV_VARS {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
}

/// List a bucket on an endpoint that refuses the connection, with the
/// environment variables. The exit code is 1 (listing error) when the
/// arguments and the environment are accepted.
fn list_with_env(envs: &[(&str, &str)], args: &[&str]) -> Output {
    s3ls_command()
        .envs(envs.iter().copied())
        .args([
            "s3://my-bucket/",
            "--target-endpoint-url",
            "http://127.0.0.1:1",
            "--target-region",
            "us-east-1",
            "--target-no-sign-request",
        ])
        .args(args)
        .output()
        .expect("failed to run s3ls")
}

#[test]
fn removed_env_vars_exit_with_error() {
    let output = list_with_env(
        &[
            ("STORAGE_CLASS", "GLACIER"),
            ("FILTER_EXCLUDE_REGEX", "secret-pattern"),
        ],
        &[],
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(
        stderr.contains("  STORAGE_CLASS (--storage-class)\n"),
        "{stderr}"
    );
    assert!(
        stderr.contains("  FILTER_EXCLUDE_REGEX (--filter-exclude-regex)\n"),
        "{stderr}"
    );
    assert!(!stderr.contains("secret-pattern"), "{stderr}");
}

#[test]
fn removed_env_vars_with_generic_names_exit_with_error() {
    for (name, option) in [
        ("RECURSIVE", "--recursive"),
        ("MAX_DEPTH", "--max-depth"),
        ("SORT", "--sort"),
        ("REVERSE", "--reverse"),
        ("HEADER", "--header"),
        ("JSON", "--json"),
        ("TSV", "--tsv"),
    ] {
        let output = list_with_env(&[(name, "true")], &[]);

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("  {name} ({option})\n")),
            "{stderr}"
        );
    }
}

#[test]
fn removed_env_vars_named_differently_from_options_exit_with_error() {
    for (name, option) in [
        ("LIST_ALL_VERSIONS", "--all-versions"),
        ("ONE_LINE", "--one"),
    ] {
        let output = list_with_env(&[(name, "true")], &[]);

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("  {name} ({option})\n")),
            "{stderr}"
        );
    }
}

#[test]
fn removed_env_var_with_empty_value_exits_with_error() {
    let output = list_with_env(&[("FILTER_INCLUDE_REGEX", "")], &[]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
}

#[test]
fn removed_env_var_is_rejected_even_if_the_option_is_specified() {
    let output = list_with_env(&[("MAX_KEYS", "10")], &["--max-keys", "10"]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("  MAX_KEYS (--max-keys)\n"), "{stderr}");
}

#[test]
fn auto_complete_shell_ignores_removed_env_vars() {
    let output = s3ls_command()
        .env("STORAGE_CLASS", "GLACIER")
        .args(["--auto-complete-shell", "bash"])
        .output()
        .expect("failed to run s3ls");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(!output.stdout.is_empty());
}

#[test]
fn supported_and_aws_sdk_env_vars_are_accepted() {
    let output = list_with_env(
        &[
            ("MAX_PARALLEL_LISTINGS", "4"),
            // Read by the AWS SDK.
            ("AWS_CONFIG_FILE", "/nonexistent/config"),
            ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
            ("DISABLE_COLOR_TRACING", "true"),
            ("AWS_MAX_ATTEMPTS", "1"),
            ("READ_TIMEOUT_MILLISECONDS", "1000"),
        ],
        &[],
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
}
