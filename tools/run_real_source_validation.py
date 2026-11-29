#!/usr/bin/env python3
"""Run available native source tests and record PASS, FAIL or SKIP for each."""
import argparse
import csv
import json
from pathlib import Path
import socket
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def capabilities(interface):
    udp = None
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind(("127.0.0.1", 0))
    except OSError as error:
        udp = f"loopback UDP unavailable: {error}"
    can = None
    try:
        with socket.socket(socket.AF_CAN, socket.SOCK_RAW, socket.CAN_RAW) as probe:
            probe.setsockopt(socket.SOL_CAN_RAW, getattr(socket, "CAN_RAW_FD_FRAMES", 5), 1)
            probe.bind((interface,))
        if Path(f"/sys/class/net/{interface}/mtu").read_text().strip() != "72":
            can = f"{interface} must have MTU 72 for CAN FD"
    except OSError as error:
        can = f"CAN FD unavailable on {interface}: {error}"
    ros = subprocess.run([sys.executable, "-c",
                          "import rclpy, ament_index_python, rosidl_runtime_py; "
                          "from std_msgs.msg import String; from sensor_msgs.msg import Image"],
                         capture_output=True, text=True, timeout=15)
    ros_reason = None if ros.returncode == 0 else (ros.stderr.strip().splitlines() or ["ROS2 import probe failed"])[-1]
    return {"udp": udp, "can": can, "ros": ros_reason}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--recorder", default=Path("target/release/recorder"), type=Path)
    cli.add_argument("--out", required=True, type=Path)
    cli.add_argument("--interface", default="vcan0")
    cli.add_argument("--writer", choices=("sync", "io-uring"), default="sync")
    cli.add_argument("--require-all", action="store_true", help="fail if any test is skipped")
    args = cli.parse_args()
    if not args.interface.startswith("vcan") or "/" in args.interface:
        cli.error("use a dedicated vcan interface")
    binary = args.recorder.resolve(strict=True)
    args.out.mkdir(exist_ok=False)
    unavailable = capabilities(args.interface)
    ring = None
    if args.writer == "io-uring":
        probe = subprocess.run([sys.executable, str(HERE / "probe_io_uring.py")],
                               capture_output=True, text=True, timeout=15)
        if probe.returncode:
            ring = probe.stderr.strip() or "io_uring probe failed"
    rows = []
    for mode in ("udp", "can", "ros", "mixed"):
        required = unavailable if mode == "mixed" else {mode: unavailable[mode]}
        reasons = [reason for reason in [ring, *required.values()] if reason]
        if reasons:
            rows.append(dict(mode=mode, status="SKIP", reason="; ".join(reasons)))
            continue
        case = args.out / mode
        command = [sys.executable, "-B", str(HERE / "test_real_sources.py"), "--recorder", str(binary),
                   "--mode", mode, "--out", str(case), "--interface", args.interface,
                   "--seconds", "12" if mode == "mixed" else "4", "--writer", args.writer,
                   "--stop-early"]
        try:
            with (args.out / f"{mode}.log").open("x") as log:
                result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=90)
        except subprocess.TimeoutExpired:
            rows.append(dict(mode=mode, status="FAIL", reason="E2E timed out", log=f"{mode}.log"))
            continue
        if result.returncode != 0:
            rows.append(dict(mode=mode, status="FAIL", log=f"{mode}.log"))
        else:
            rows.append(json.loads((case / "e2e.json").read_text()))
    (args.out / "results.json").write_text(json.dumps(rows, indent=2) + "\n")
    fields = ("mode", "status", "writer", "reason", "log", "sigint", "committed",
              "known_loss", "source_count", "queue_peak", "cpu_ns", "peak_rss_bytes",
              "mcap_bytes", "wall_seconds")
    with (args.out / "results.csv").open("x", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            measurements = row | row.get("verified", {}) | {"writer": args.writer}
            writer.writerow({field: measurements.get(field) for field in fields})
    for row in rows:
        print(row["mode"], row["status"], row.get("reason", ""))
    return int(any(row["status"] == "FAIL" or (args.require_all and row["status"] == "SKIP") for row in rows))


if __name__ == "__main__":
    sys.exit(main())
