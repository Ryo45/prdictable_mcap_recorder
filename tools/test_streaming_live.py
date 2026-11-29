#!/usr/bin/env python3
"""Generate independent live-format fixtures and exercise the streaming verifier."""
import argparse
import csv
import json
from pathlib import Path
import shutil
import struct
import subprocess
import zlib

from decode_live import MAGIC, candump, decode, messages

MIB = 1024 * 1024


def text(value):
    body = value.encode()
    return struct.pack("<I", len(body)) + body


def record(op, body):
    return struct.pack("<BQ", op, len(body)) + body


def fixture(root, sequences, *, kind="ros2", legacy=False, loss=(), generated=None,
            payload_bytes=8, group_size=4, bad_crc=False, bad_payload=False,
            bad_schema=False, bad_footer=False, transform_metadata=None, interleaved=False):
    root.mkdir()
    paths = root / "run.mcap", root / "run-commits.jsonl"
    max_payload = payload_bytes if kind == "ros2" else 64
    encoding = {"ros2": "cdr", "udp": "recorder-udp-v1", "socketcan": "recorder-socketcan-v1"}[kind]
    if kind == "ros2":
        schema_name, schema_encoding, schema = "fixture_msgs/msg/Bytes", "ros2msg", b"uint8[] bytes\n"
        payload = struct.pack("<4sI", b"\0\x01\0\0", payload_bytes - 8) + bytes(payload_bytes - 8)
    else:
        schema_name = f"fixture.{kind}"
        if legacy:
            schema_encoding = "recorder-binary-v1"
            schema = f"{encoding}; see real-source-architecture.md".encode()
        else:
            schema_encoding = "recorder-binary-layout-json-v1"
            schema = (Path(__file__).resolve().parents[1] / f"src/v2/live/schemas/{encoding}.json").read_bytes()
            if bad_schema:
                schema = schema.replace(b'"version": 1', b'"version": 2', 1)
        header = bytearray(56)
        header[0] = 1
        header[2] = 4 if kind == "udp" else 0
        struct.pack_into("<I", header, 4, 2 if bad_payload else 1)
        if kind == "udp":
            header[24:28] = bytes([127, 0, 0, 1])
        else:
            struct.pack_into("<I", header, 12, 0x321)
            header[16] = 1
        payload = bytes(header) + b"x"
    source_ids = ["source", "other"] if interleaved else ["source"]
    prefix = MAGIC + record(1, text("predictable-recorder-live-v1") + text("independent-fixture"))
    prefix += record(3, struct.pack("<H", 1) + text(schema_name) + text(schema_encoding)
                     + struct.pack("<I", len(schema)) + schema)
    for stream, source_id in enumerate(source_ids):
        meta = {"stream_id": str(stream), "source_id": source_id, "source_kind": kind,
                "session_epoch": "100", "max_payload_bytes": str(max_payload)}
        if transform_metadata is not None:
            meta["transform"] = transform_metadata
        metadata = b"".join(text(k) + text(v) for k, v in meta.items())
        prefix += record(4, struct.pack("<HH", stream + 1, 1) + text(f"/fixture/{source_id}") + text(encoding)
                         + struct.pack("<I", len(metadata)) + metadata)
    with paths[0].open("xb") as mcap, paths[1].open("x") as journal:
        crc = zlib.crc32(prefix)
        mcap.write(prefix)
        start = 0
        group = 0
        members = []

        def append(body):
            nonlocal crc
            mcap.write(body)
            crc = zlib.crc32(body, crc)

        def commit(finalized):
            nonlocal start, group
            end = mcap.tell()
            journal.write(json.dumps(dict(type="group", group_id=group, start_offset=start,
                                          end_offset=end, message_count=len(members), synced_at_ns=group,
                                          finalized=finalized, prefix_crc32=crc)) + "\n")
            for stream, sequence in members:
                journal.write(json.dumps(dict(type="frames", group_id=group, stream=stream,
                                              start=sequence, end=sequence + 1)) + "\n")
            members.clear()
            start = end
            group += 1

        for offset, sequence in enumerate(sequences):
            for stream in range(len(source_ids)):
                stamp = 102 + 2 * offset - stream
                append(record(5, struct.pack("<HIQQ", stream + 1, sequence, stamp, stamp) + payload))
                members.append((stream, sequence))
                if len(members) == group_size:
                    commit(False)
        append(record(15, struct.pack("<I", crc ^ int(bad_crc))))
        footer_prefix = struct.pack("<BQ", 2, 20) + bytes(16)
        append(footer_prefix + struct.pack("<I", zlib.crc32(footer_prefix) ^ int(bad_footer)) + MAGIC)
        commit(True)
    with (root / "run-loss.jsonl").open("x") as file:
        for a, b in loss:
            file.write(json.dumps(dict(stream=0, start=a, end=b, timestamp_ns=1,
                                       layer="acquisition", reason="queue_full", accepted=False)) + "\n")
    written = len(sequences)
    lost = sum(b - a for a, b in loss)
    counts = dict(generated=generated if generated is not None else written + lost,
                  accepted=written, submitted=written, written=written, committed=written,
                  before_accept_loss=lost, after_accept_loss=0, unknown=0)
    summary = dict(live_version=1, ok=True, loss_log_synced=True, session_epoch=100,
                   writer=dict(final_sync=True, groups=group), durability=dict(journal_synced=True),
                   sources=[dict(id=source_id, source_kind=kind, counts=counts) for source_id in source_ids])
    (root / "run-summary.json").write_text(json.dumps(summary))
    return paths[0], paths[1]


def verify(binary, path, error=None, rss=None):
    argv = [str(binary), "verify-live", "--input", str(path)]
    if rss is not None:
        argv = ["/usr/bin/time", "-f", "%M", "-o", str(rss), *argv]
    result = subprocess.run(argv, capture_output=True, text=True, timeout=120)
    if error is not None:
        assert result.returncode and error in result.stderr, (path, result.stderr)
        return
    assert result.returncode == 0, (path, result.stderr)
    return json.loads(result.stdout)


def verify_candump_fields():
    frames = [
        (0x321, 0, 0, 12, b"abcdefgh", "321#6162636465666768_C"),
        (0xc0001234, 0, 0, 13, b"", "00001234#R8_D"),
        (0x40000321, 0, 0, 0, b"", "321#R"),
        (0x20000004, 0, 0, 8, bytes(8), "20000004#0000000000000000"),
        (0x80001234, 1, 7, 255, bytes(range(12)), "00001234##7000102030405060708090A0B"),
    ]
    encoding = "recorder-socketcan-v1"
    for can_id, fd, flags, dlc, payload, expected in frames:
        header = bytearray(56)
        struct.pack_into("<BBBBIIIB", header, 0, 1, 0, fd, flags, len(payload), 3, can_id, dlc)
        info, body = decode(encoding, bytes(header) + payload)
        assert info["original_size"] == len(body) and body == payload
        assert candump(info | dict(encoding=encoding, log_time=1_234_567_890,
                                   channel=dict(interface="vcan0")), body) == f"(1.234567) vcan0 {expected}"


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", required=True, type=Path)
    cli.add_argument("--recorder", default=Path("target/release/recorder"), type=Path)
    cli.add_argument("--small-only", action="store_true")
    args = cli.parse_args()
    free = shutil.disk_usage(args.out.resolve().parent).free
    if free < 2 * (1 << 30):
        cli.error("requires 2 GiB free for up to 320 MiB of fixture output")
    args.out.mkdir(exist_ok=False)
    binary = args.recorder.resolve(strict=True)
    verify_candump_fields()
    cases = ["socketcan-compact-fields"]
    for kind in ("udp", "socketcan"):
        payloads = []
        for old in (True, False):
            name = f"{kind}-{'legacy' if old else 'embedded'}"
            path, _ = fixture(args.out / name, [0, 1], kind=kind, legacy=old)
            verify(binary, path)
            payloads.append([payload for _, payload in messages(path)])
            cases.append(name)
        assert payloads == [[b"x", b"x"]] * 2

    path, _ = fixture(args.out / "unordered-loss", [32770, 32773], generated=32774,
                      loss=[(32771, 32773), (32766, 32770), (0, 32766)])
    assert verify(binary, path)["known_loss"] == 32772
    cases.append("unordered-loss")
    path, _ = fixture(args.out / "interleaved-sources", [0, 1], kind="udp", interleaved=True)
    assert verify(binary, path) == dict(ok=True, source_count=2, committed=4, known_loss=0)
    assert [(info["topic"], info["sequence"], info["log_time"]) for info, _ in messages(path)] == [
        ("/fixture/source", 0, 102), ("/fixture/other", 0, 101),
        ("/fixture/source", 1, 104), ("/fixture/other", 1, 103),
    ]
    cases.append("interleaved-sources")
    specs = [
        ("bad-crc", [0], dict(bad_crc=True), "invalid data section CRC"),
        ("bad-payload", [0], dict(kind="udp", bad_payload=True), "decoded payload length mismatch"),
        ("bad-schema", [0], dict(kind="udp", bad_schema=True), "embedded codec schema mismatch"),
        ("bad-transform", [0], dict(kind="udp", transform_metadata="zstd:1:level=1"),
         "transform disagrees with channel metadata"),
        ("duplicate", [0, 0], dict(group_size=1), "per-source sequence/timestamp order"),
        ("unreported-hole", [0, 2], dict(generated=3), "gap in live sequence coverage"),
        ("overlapping-loss", [0], dict(generated=4, loss=[(1, 3), (2, 4)]), "overlapping live losses"),
        ("false-loss", [1], dict(generated=2, loss=[(1, 2)]), "loss overlaps recorded sequence"),
    ]
    for name, sequences, settings, error in specs:
        path, _ = fixture(args.out / name, sequences, **settings)
        verify(binary, path, error)
        cases.append(name)
    path, _ = fixture(args.out / "bad-footer", [0], bad_footer=True)
    verify(binary, path, "invalid footer CRC")
    try:
        list(messages(path))
    except ValueError as error:
        assert str(error) == "invalid live MCAP footer"
    else:
        raise AssertionError("independent reader accepted an invalid footer CRC")
    cases.append("bad-footer")
    for name, error in (("prefix", "prefix CRC mismatch"), ("missing-commit-span", "commit span count")):
        path, journal = fixture(args.out / name, [0], group_size=1)
        lines = journal.read_text().splitlines()
        if name == "prefix":
            group = json.loads(lines[0])
            group["prefix_crc32"] ^= 1
            lines[0] = json.dumps(group)
        else:
            del lines[1]
        journal.write_text("\n".join(lines) + "\n")
        verify(binary, path, error)
        cases.append(name)

    measurements = []
    if not args.small_only:
        for count in (8, 272):
            name = f"{count}mib"
            path, _ = fixture(args.out / name, range(count), payload_bytes=MIB, group_size=16)
            rss = path.with_suffix(".rss")
            assert verify(binary, path, rss=rss)["committed"] == count
            measurements.append(dict(case=name, bytes=path.stat().st_size,
                                     peak_rss_kib=int(rss.read_text())))
            cases.append(name)
        assert measurements[-1]["bytes"] >= 256 * MIB
        assert measurements[-1]["peak_rss_kib"] <= measurements[0]["peak_rss_kib"] + 16 * 1024
    result = dict(status="PASS", cases=cases, measurements=measurements)
    (args.out / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    sizes = {measurement["case"]: measurement for measurement in measurements}
    with (args.out / "results.csv").open("x", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=("case", "status", "bytes", "peak_rss_kib"))
        writer.writeheader()
        for case in cases:
            writer.writerow(dict(case=case, status="PASS") | sizes.get(case, {}))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
