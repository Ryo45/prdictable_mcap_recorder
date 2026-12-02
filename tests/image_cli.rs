use std::{fs, process::Command};

fn run(root: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_recorder"))
        .current_dir(root)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn prefilled_copy_and_borrow_use_the_live_evidence_path() {
    let temp = tempfile::tempdir().unwrap();
    let borrowed_images: Vec<u8> = (0..4 * 64 * 32)
        .map(|index| (index * 13 + index / (64 * 32)) as u8)
        .collect();
    fs::write(temp.path().join("images.raw"), &borrowed_images).unwrap();
    let config = r#"
[record]
writer = "sync"
queue_capacity = 16
max_output_bytes = 2097152

[durability]
mode = "overlap"

[[sources]]
id = "copy"
kind = "image"
buffers = 4
transform = "zstd"
max_transformed_bytes = 1024
image = {width=64, height=32, format="rgb8", mode="copy", pattern="random-prefix", frames=4, fps=20, offer_limit=4}

[[sources]]
id = "borrow"
kind = "image"
buffers = 4
image = {width=64, height=32, format="mono8", mode="borrow", pattern="file", raw_file="images.raw", frames=4, fps=20, offer_limit=4}
"#;
    fs::write(temp.path().join("config.toml"), config).unwrap();
    let args = [
        "--config",
        "config.toml",
        "--output",
        "run.mcap",
        "--duration-sec",
        "1",
    ];
    let mut command = vec!["record-live"];
    command.extend(args);
    let bad = run(temp.path(), &command);
    assert!(!bad.status.success());
    assert!(!temp.path().join("run.mcap").exists());

    command[0] = "record-images";
    let recorded = run(temp.path(), &command);
    assert!(recorded.status.success(), "{recorded:?}");
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(temp.path().join("run-summary.json")).unwrap()).unwrap();
    assert_eq!(summary["all_resources_returned"], true);
    assert_eq!(summary["loss_log_synced"], true);
    assert_eq!(summary["writer"]["final_sync"], true);
    assert_eq!(summary["durability"]["journal_synced"], true);
    for source in summary["sources"].as_array().unwrap() {
        assert_eq!(source["counts"]["committed"], 4);
        assert_eq!(
            source["receive"]["metrics"]["generator"]["missed_schedule"],
            0
        );
    }
    let intervals = summary["durability"]["sync_intervals"].as_array().unwrap();
    assert_eq!(
        intervals.len() as u64,
        summary["writer"]["groups"].as_u64().unwrap()
    );
    for interval in intervals {
        assert!(interval["sealed_ns"].as_u64().unwrap() <= interval["start_ns"].as_u64().unwrap());
        assert!(interval["start_ns"].as_u64().unwrap() <= interval["end_ns"].as_u64().unwrap());
        assert!(
            interval["end_ns"].as_u64().unwrap()
                <= interval["journal_returned_ns"].as_u64().unwrap()
        );
        assert_eq!(interval["journal_synced"], true);
    }
    let copy = &summary["sources"][0]["receive"]["metrics"];
    assert!(copy["transform_input_bytes"].as_u64().unwrap() > 0);
    assert!(copy["transform_output_bytes"].as_u64() < copy["transform_input_bytes"].as_u64());
    let borrow = &summary["sources"][1];
    assert_eq!(borrow["receive"]["metrics"]["transform_input_bytes"], 0);
    assert_eq!(borrow["pool"]["held"], 0);
    assert!(borrow["pool"]["hold_ns"]["count"].as_u64().unwrap() > 0);
    assert!(
        summary["measurement"]["peak_borrowed_in_flight"]
            .as_u64()
            .unwrap()
            > 0
    );
    let verified = run(temp.path(), &["verify-live", "--input", "run.mcap"]);
    assert!(verified.status.success(), "{verified:?}");
    let report: serde_json::Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(report["source_count"], 2);
    assert_eq!(report["known_loss"], 0);
    let mcap_bytes = fs::read(temp.path().join("run.mcap")).unwrap();
    let messages = mcap::MessageStream::new(&mcap_bytes).unwrap();
    let expected = borrowed_images.chunks_exact(64 * 32);
    let mut seen = 0;
    for message in messages {
        let message = message.unwrap();
        if message.channel.topic == "/image/borrow" {
            assert_eq!(&message.data[56..], expected.clone().nth(seen).unwrap());
            seen += 1;
        }
    }
    assert_eq!(seen, 4);

    let overflow = config.replace(
        "max_transformed_bytes = 1024",
        "max_transformed_bytes = 128",
    );
    fs::write(temp.path().join("live.toml"), &overflow).unwrap();
    let recorded = run(
        temp.path(),
        &[
            "record-images",
            "--config",
            "live.toml",
            "--output",
            "overflow.mcap",
        ],
    );
    assert!(recorded.status.success(), "{recorded:?}");
    let verified = run(temp.path(), &["verify-live", "--input", "overflow.mcap"]);
    assert!(verified.status.success(), "{verified:?}");
    let report: serde_json::Value = serde_json::from_slice(&verified.stdout).unwrap();
    assert_eq!(report["known_loss"], 4);
    let ledger = fs::read_to_string(temp.path().join("overflow-loss.jsonl")).unwrap();
    assert!(ledger.contains("transform_failure"));

    fs::write(temp.path().join("images.raw"), &borrowed_images[..1]).unwrap();
    let truncated = run(
        temp.path(),
        &[
            "record-images",
            "--config",
            "config.toml",
            "--output",
            "truncated.mcap",
        ],
    );
    assert!(!truncated.status.success());
    assert!(!temp.path().join("truncated.mcap").exists());

    let invalid = config.replace("mode=\"borrow\"", "mode=\"borrow\", frame_bytes=16");
    fs::write(temp.path().join("config.toml"), invalid).unwrap();
    let rejected = run(
        temp.path(),
        &[
            "record-images",
            "--config",
            "config.toml",
            "--output",
            "invalid.mcap",
        ],
    );
    assert!(!rejected.status.success());
    assert!(!temp.path().join("invalid.mcap").exists());
}
