use std::fs;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn bridge_protocol_preserves_cdr_and_uses_live_provenance() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("bridge.py"),
        r#"
import struct, sys, time
def send(data, stamp):
    sys.stdout.buffer.write(struct.pack("<IQ", len(data), stamp) + data)
    sys.stdout.buffer.flush()
send(b"string data\n", 0)
send(b"x", 0)
send(b"\x00\x01\x00\x00\x03\x00\x00\x00hi\x00", 42)
length = (4 << 20) - 8
send(b"\x00\x01\x00\x00" + struct.pack("<I", length) + b"v" * (length - 1) + b"\0", 43)
time.sleep(4)
"#,
    )
    .unwrap();
    fs::write(
        root.join("live.toml"),
        r#"
[durability]
mode="overlap"
commit_messages=1

[[sources]]
id="text"
kind="ros2"
topic="/fixture/text"
message_type="std_msgs/msg/String"
bridge="bridge.py"
max_payload_bytes=4194304
buffers=4
"#,
    )
    .unwrap();
    let launch = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_recorder"))
            .current_dir(root)
            .args(args)
            .output()
            .unwrap()
    };
    let result = launch(&[
        "record-live",
        "--config",
        "live.toml",
        "--output",
        "run.mcap",
        "--duration-sec",
        "2",
        "--measure",
    ]);
    assert!(result.status.success(), "{result:?}");
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("run-summary.json")).unwrap()).unwrap();
    let metrics = &summary["sources"][0]["receive"]["metrics"];
    assert_eq!(metrics["identity_copy_bytes"], 0);
    assert_eq!(metrics["transform_output_bytes"], (4 << 20) + 11);
    assert_eq!(summary["all_resources_returned"], true);
    let bytes = fs::read(root.join("run.mcap")).unwrap();
    let messages = mcap::MessageStream::new(&bytes)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].sequence, 2);
    assert_eq!(messages[1].publish_time, 43);
    assert_eq!(messages[1].data.len(), 4 << 20);
    assert!(
        messages[1].data[8..(4 << 20) - 1]
            .iter()
            .all(|byte| *byte == b'v')
    );
    assert_eq!(messages[1].data[(4 << 20) - 1], 0);
    assert_eq!(messages[0].sequence, 1);
    assert!(
        fs::read_to_string(root.join("run-loss.jsonl"))
            .unwrap()
            .contains("transform_failure")
    );
    assert_eq!(messages[0].publish_time, 42);
    assert_eq!(messages[0].channel.message_encoding, "cdr");
    assert_eq!(
        messages[0].data.as_ref(),
        b"\x00\x01\x00\x00\x03\x00\x00\x00hi\x00"
    );
    for cmd in ["verify-live", "recover"] {
        let result = launch(&[cmd, "--input", "run.mcap"]);
        assert!(result.status.success(), "{result:?}");
    }
    let last_byte = bytes
        .windows(3)
        .position(|window| window == b"hi\x00")
        .unwrap();
    let mut broken = bytes;
    broken[last_byte] ^= 1;
    fs::write(root.join("run.mcap"), broken).unwrap();
    assert!(
        !launch(&["verify-live", "--input", "run.mcap"])
            .status
            .success()
    );
}

#[test]
fn terminal_sigint_leaves_bridge_shutdown_to_the_recorder() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("bridge.py"),
        r#"
import os, struct, sys, time
from pathlib import Path
out = sys.stdout.buffer
for data in (b"string data\n", b"\x00\x01\x00\x00\x03\x00\x00\x00hi\x00"):
    out.write(struct.pack("<IQ", len(data), 0) + data)
out.flush()
Path("bridge-pid-partial").write_text(str(os.getpid()))
Path("bridge-pid-partial").rename("bridge-pid")
time.sleep(15)
"#,
    )
    .unwrap();
    fs::write(
        root.join("live.toml"),
        r#"
[durability]
mode="overlap"

[[sources]]
id="text"
kind="ros2"
topic="/fixture/text"
message_type="std_msgs/msg/String"
bridge="bridge.py"
max_payload_bytes=1024
"#,
    )
    .unwrap();
    let mut recorder = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args([
            "record-live",
            "--config",
            "live.toml",
            "--output",
            "run.mcap",
            "--duration-sec",
            "5",
        ])
        .process_group(0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pgid = recorder.id() as libc::pid_t;
    let deadline = Instant::now() + Duration::from_secs(4);
    // Wait until the first message has reached the MCAP file before stopping.
    let ready = loop {
        if let Ok(pid) = fs::read_to_string(root.join("bridge-pid"))
            && fs::read(root.join("run.mcap"))
                .is_ok_and(|bytes| bytes.windows(3).any(|window| window == b"hi\x00"))
        {
            break pid.parse::<libc::pid_t>().ok();
        }
        if Instant::now() >= deadline || recorder.try_wait().unwrap().is_some() {
            break None;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let bridge_group = ready.map(|pid| unsafe { libc::getpgid(pid) });
    // Address only the private process group created for this recorder.
    let result = unsafe { libc::killpg(pgid, libc::SIGINT) };
    let output = recorder.wait_with_output().unwrap();
    assert_eq!(result, 0, "recorder did not receive SIGINT: {output:?}");
    assert_eq!(
        bridge_group.unwrap(),
        ready.unwrap(),
        "bridge must have its own process group"
    );
    assert!(output.status.success(), "{output:?}");
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("run-summary.json")).unwrap()).unwrap();
    assert_eq!(summary["sources"][0]["counts"]["committed"], 1);
    assert!(summary["sources"][0]["receive"]["receive_error"].is_null());
    assert_eq!(summary["all_resources_returned"], true);
    assert_eq!(summary["writer"]["final_sync"], true);
    assert_eq!(summary["durability"]["journal_synced"], true);
    assert_eq!(summary["loss_log_synced"], true);
    let verified = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args(["verify-live", "--input", "run.mcap"])
        .output()
        .unwrap();
    assert!(verified.status.success(), "{verified:?}");
}

#[test]
fn compressed_ros_is_rejected_before_opening_outputs() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("live.toml"),
        r#"
[[sources]]
id="text"
kind="ros2"
topic="/fixture/text"
message_type="std_msgs/msg/String"
transform="zstd"
"#,
    )
    .unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args([
            "record-live",
            "--config",
            "live.toml",
            "--output",
            "run.mcap",
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(!root.join("run.mcap").exists());
}

#[test]
fn receive_failure_is_reported_separately_from_observed_frame_loss() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(
        root.join("bridge.py"),
        r#"
import struct, sys
data = b"string data\n"
sys.stdout.buffer.write(struct.pack("<IQ", len(data), 0) + data)
"#,
    )
    .unwrap();
    fs::write(
        root.join("live.toml"),
        r#"
[[sources]]
id="text"
kind="ros2"
topic="/fixture/text"
message_type="std_msgs/msg/String"
bridge="bridge.py"
max_payload_bytes=1024
"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args([
            "record-live",
            "--config",
            "live.toml",
            "--output",
            "run.mcap",
            "--duration-sec",
            "1",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("run-summary.json")).unwrap()).unwrap();
    assert!(summary["sources"][0]["receive"]["receive_error"].is_string());
    assert_eq!(summary["sources"][0]["counts"]["before_accept_loss"], 0);
    assert_eq!(summary["writer"]["final_sync"], true);
}

#[test]
fn schema_handshake_failure_leaves_no_mcap() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(root.join("bridge.py"), "raise SystemExit(1)\n").unwrap();
    fs::write(
        root.join("live.toml"),
        r#"
[[sources]]
id="text"
kind="ros2"
topic="/fixture/text"
message_type="std_msgs/msg/String"
bridge="bridge.py"
"#,
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args([
            "record-live",
            "--config",
            "live.toml",
            "--output",
            "run.mcap",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!root.join("run.mcap").exists());
}
