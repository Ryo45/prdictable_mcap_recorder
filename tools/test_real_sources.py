#!/usr/bin/env python3
"""Drive actual sources and compare recorded bytes with known sender inputs."""
import argparse
import json
import os
import signal
from pathlib import Path
import socket
import struct
import subprocess
import time

from decode_live import candump, messages


def netlink_attribute(data, attribute):
    while len(data) >= 4:
        length, kind = struct.unpack_from("=HH", data)
        if length < 4 or length > len(data):
            raise ValueError("invalid netlink attribute")
        if kind & 0x3fff == attribute:
            return data[4:length]
        data = data[(length + 3) & ~3:]
    return b""


def link_kind(interface):
    header = struct.Struct("=IHHII")
    link = struct.Struct("=BBHiII")
    index = socket.if_nametoindex(interface)
    # RTM_GETLINK with NLM_F_REQUEST, addressed to the kernel.
    request = header.pack(header.size + link.size, 18, 1, 1, 0)
    request += link.pack(socket.AF_UNSPEC, 0, 0, index, 0, 0)
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, socket.NETLINK_ROUTE) as route:
        route.settimeout(5)
        route.sendto(request, (0, 0))
        reply, origin = route.recvfrom(65536)
    length, message, _, sequence, _ = header.unpack_from(reply)
    start = header.size + link.size
    # RTM_NEWLINK reply with nested IFLA_LINKINFO / IFLA_INFO_KIND.
    if origin != (0, 0) or message != 16 or sequence != 1 or not start <= length <= len(reply):
        raise ValueError(f"unexpected netlink response for {interface}")
    if link.unpack_from(reply, header.size)[3] != index:
        raise ValueError(f"netlink returned the wrong interface for {interface}")
    return netlink_attribute(netlink_attribute(reply[start:length], 18), 1).rstrip(b"\0")


def open_udp():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sender.bind(("127.0.0.1", 0))
    return sender, port


def open_can(interface):
    if link_kind(interface) != b"vcan":
        raise ValueError("the E2E sender requires a dedicated Linux vcan interface")
    can = socket.socket(socket.AF_CAN, socket.SOCK_RAW, socket.CAN_RAW)
    try:
        can.setsockopt(socket.SOL_CAN_RAW, getattr(socket, "CAN_RAW_FD_FRAMES", 5), 1)
        can.bind((interface,))
    except OSError:
        can.close()
        raise
    return can


def udp_payload(i):
    return b"" if i == 0 else i.to_bytes(4, "little") + bytes([i % 251]) * (i % 167)


def can_frames(i):
    body = i.to_bytes(4, "little") * 2
    variants = [
        (struct.pack("=IB2xB8s", 0x321, 8, 12, body),
         body, dict(raw_can_id=0x321, fd=False, dlc=12)),
        (struct.pack("=IBB2x64s", 0x80001234, 12, 3, body + body[:4]),
         body + body[:4], dict(raw_can_id=0x80001234, fd=True, dlc=None, brs=True, esi=True, eff=True)),
    ]
    if i == 0:
        variants.extend((
            (struct.pack("=IB3x8s", 0x40000321, 4, b""),
             b"", dict(raw_can_id=0x40000321, fd=False, dlc=4, rtr=True)),
            (struct.pack("=IB3x8s", 0x20000004, 8, body),
             body, dict(raw_can_id=0x20000004, fd=False, dlc=8, error=True)),
        ))
    return variants


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--recorder", type=Path, default=Path("target/release/recorder"))
    cli.add_argument("--out", type=Path, required=True)
    cli.add_argument("--mode", choices=("udp", "can", "ros", "udp-ros", "mixed"), default="udp")
    cli.add_argument("--seconds", type=int, default=3)
    cli.add_argument("--writer", choices=("sync", "io-uring"), default="sync")
    cli.add_argument("--stop-early", action="store_true", help="send SIGINT after input completes")
    cli.add_argument("--interface", default="vcan0")
    args = cli.parse_args()
    if not 3 <= args.seconds <= 30:
        cli.error("use 3–30 seconds")
    args.out.mkdir(exist_ok=False)
    binary = args.recorder.resolve(strict=True)
    config = args.out / "config.toml"
    data = args.out / "run.mcap"
    parts = [f'[record]\nwriter="{args.writer}"\nqueue_capacity=128\ncommit_messages=32\nmax_output_bytes=67108864\n'
             '[durability]\nmode="overlap"\n']
    expected = {}
    udp = []
    can = None
    can_expected = []
    ros = None
    recording_seconds = args.seconds
    if args.mode in ("udp", "udp-ros", "mixed"):
        for port_mode in ("identity", "zstd"):
            sender, port = open_udp()
            udp.append((sender, port))
            parts.append(f'[[sources]]\nid="udp-{port_mode}"\nkind="udp"\nbind="127.0.0.1:{port}"\n'
                         f'max_payload_bytes=512\ntransform="{port_mode}"\n')
            expected[f"/udp/udp-{port_mode}"] = []
    if args.mode in ("can", "mixed"):
        can = open_can(args.interface)
        parts.append(f'[[sources]]\nid="can"\nkind="socketcan"\ninterface={json.dumps(args.interface)}\nenable_fd=true\nerror_frames=true\n')
        expected["/socketcan/can"] = []
    if args.mode in ("ros", "udp-ros", "mixed"):
        import rclpy
        from rclpy.serialization import serialize_message
        from sensor_msgs.msg import Image
        from std_msgs.msg import String
        rclpy.init(args=[])
        ros = rclpy.create_node(f"writer_e2e_{os.getpid()}")
        prefix = f"/record_test/run_{os.getpid()}"
        text_topic, image_topic = f"{prefix}/text", f"{prefix}/image"
        text = ros.create_publisher(String, text_topic, 10)
        image = ros.create_publisher(Image, image_topic, 10)
        bridge = Path(__file__).with_name("ros2_raw_bridge.py").resolve()
        # Allow DDS discovery to finish before using the requested input window.
        recording_seconds += 20
        for name, topic, kind in (("text", text_topic, "std_msgs/msg/String"),
                                  ("image", image_topic, "sensor_msgs/msg/Image")):
            parts.append(f'[[sources]]\nid="ros-{name}"\nkind="ros2"\ntopic="{topic}"\n'
                         f'message_type="{kind}"\nqos="reliable"\nmax_payload_bytes={4259840 if name == "image" else 65536}\nbridge={json.dumps(str(bridge))}\n')
            expected[topic] = []
    config.write_text("\n".join(parts))
    argv = [str(binary), "record-live", "--config", str(config), "--output", str(data),
            "--duration-sec", str(recording_seconds)]
    start = time.monotonic()
    with (args.out / "record.log").open("w") as log, subprocess.Popen(
        argv, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
    ) as process:
        try:
            limit = time.monotonic() + 40
            while not data.exists() or (ros and not (text.get_subscription_count() and image.get_subscription_count())):
                if process.poll() is not None or time.monotonic() > limit:
                    raise RuntimeError("recorder or ROS discovery did not start; inspect record.log")
                time.sleep(.01)
            time.sleep(.15)
            # Deliberately send one truncated datagram per UDP source before the valid stream.
            for sender, port in udp:
                sender.sendto(bytes(600), ("127.0.0.1", port))
            deadline = time.monotonic()
            for i in range((args.seconds - 2) * 100):
                payload = udp_payload(i)
                for (sender, port), transform in zip(udp, ("identity", "zstd")):
                    sender.sendto(payload, ("127.0.0.1", port))
                    expected[f"/udp/udp-{transform}"].append(payload)
                if can:
                    for wire, payload, fields in can_frames(i):
                        can.send(wire)
                        can_expected.append(dict(eff=False, rtr=False, error=False, brs=False, esi=False) | fields)
                        expected["/socketcan/can"].append(payload)
                if ros and i % 10 == 0:
                    a = String(data=f"payload-{i:07d}")
                    size = {0: 1 << 20, 20: 2 << 20, 40: 4 << 20}.get(i, 4)
                    b = Image(height=size // 1024 if size > 4 else 1,
                              width=1024 if size > 4 else 4, encoding="mono8",
                              step=1024 if size > 4 else 4, data=bytes([i % 256]) * size)
                    for publisher, topic, typed in ((text, text_topic, a), (image, image_topic, b)):
                        cdr = bytes(serialize_message(typed))
                        # Use an aligned sample and publish exactly the bytes being compared.
                        assert len(cdr) % 4 == 0, (topic, len(cdr))
                        publisher.publish(cdr)
                        expected[topic].append(cdr)
                deadline += .01
                time.sleep(max(0, deadline - time.monotonic()))
            if args.stop_early:
                time.sleep(.1)
                if process.poll() is not None:
                    raise RuntimeError("recorder exited before SIGINT")
                os.killpg(process.pid, signal.SIGINT)
            if process.wait(timeout=recording_seconds + 20):
                raise RuntimeError("recording failed; inspect record.log")
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
            if ros:
                ros.destroy_node()
                rclpy.shutdown()
    commands = ["verify-live"]
    if data.stat().st_size <= 128 * 1024 * 1024:
        commands.append("recover")
    for command in commands:
        with (args.out / f"{command}.json").open("w") as log:
            subprocess.run([str(binary), command, "--input", str(data)], stdout=log, check=True)
    if "recover" in commands:
        assert not json.loads((args.out / "recover.json").read_text())["recovery_needed"]
    actual = {key: [] for key in expected}
    channels = set()
    last_log_time = {}

    def check_channel(topic, schema):
        assert topic in expected and topic not in channels, (topic, schema["name"])
        channels.add(topic)

    for info, payload in messages(data, on_channel=check_channel):
        topic = info["topic"]
        index = len(actual[topic])
        assert info["log_time"] >= last_log_time.get(topic, int(info["channel"]["session_epoch"]))
        last_log_time[topic] = info["log_time"]
        if topic.startswith("/udp/"):
            sender, port = udp[topic.endswith("zstd")]
            assert info["source"] == info["destination"] == "127.0.0.1"
            assert info["destination_port"] == port and info["source_port"] == sender.getsockname()[1]
            assert info["interface_index"] == socket.if_nametoindex("lo")
            assert info["transform"] == topic.split("-")[-1]
            assert info["sequence"] == index + 1
        elif topic == "/socketcan/can":
            assert info["sequence"] == index
            assert info["interface_index"] == socket.if_nametoindex(args.interface)
            assert info["channel"]["interface"] == args.interface
            assert all(info[k] == v for k, v in can_expected[index].items()), info
            assert info["original_size"] == len(payload)
            assert candump(info, payload).split()[1] == args.interface
        else:
            assert info["sequence"] == index and info["encoding"] == "cdr"
            assert info["channel"]["qos"] == "reliable"
            assert info["schema"]["encoding"] == "ros2msg"
            if topic.endswith("/image"):
                assert info["schema"]["name"] == "sensor_msgs/msg/Image"
                assert b"std_msgs/msg/Header" in info["schema"]["data"]
                assert b"builtin_interfaces/msg/Time" in info["schema"]["data"]
            else:
                assert info["schema"]["name"] == "std_msgs/msg/String"
        actual[topic].append(payload)
    assert channels == set(expected), channels
    for topic, sent in expected.items():
        received = actual[topic]
        assert len(received) == len(sent), (topic, len(received), len(sent))
        for index, (recorded, original) in enumerate(zip(received, sent)):
            assert recorded == original, (topic, index, len(recorded), len(original))
    verified = json.loads((args.out / "verify-live.json").read_text())
    assert verified == dict(ok=True, committed=sum(map(len, expected.values())),
                            known_loss=len(udp), source_count=len(expected))
    losses = [json.loads(line) for line in (args.out / "run-loss.jsonl").read_text().splitlines()]
    assert sorted((event["stream"], event["start"], event["end"], event["layer"],
                   event["reason"], event["accepted"]) for event in losses) == [
        (stream, 0, 1, "source", "datagram_truncated", False) for stream in range(len(udp))
    ], losses
    report = json.loads((args.out / "run-summary.json").read_text())
    assert report["all_resources_returned"] and report["loss_log_synced"]
    assert report["writer"]["final_sync"] and report["durability"]["journal_synced"]
    result = dict(status="PASS", mode=args.mode, writer=args.writer, sigint=args.stop_early, verified=verified, queue_peak=report["queue_peak"],
                  cpu_ns=report["cpu_ns"], peak_rss_bytes=report.get("peak_rss_bytes"),
                  mcap_bytes=data.stat().st_size, sources={k: len(v) for k, v in actual.items()},
                  wall_seconds=time.monotonic() - start)
    print(json.dumps(result))
    (args.out / "e2e.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
