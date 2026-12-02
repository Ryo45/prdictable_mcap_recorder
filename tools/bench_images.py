#!/usr/bin/env python3
"""Bounded synthetic-image workload and streaming recording verification."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zlib

from bench_bounded_ssd import device_for, sample
from decode_live import messages
from test_real_sources import can_frames, open_can, open_udp, udp_payload

ROOT = Path(__file__).resolve().parents[1]
MIB = 1 << 20
S = 10**9
TEMPERATURE_C = 65


class Unavailable(RuntimeError):
    pass


def rate(bytes_read, elapsed):
    return bytes_read * S / elapsed if elapsed > 0 and bytes_read is not None else None


def dump(path, data):
    with path.open("x") as output:
        json.dump(data, output, indent=2)
        output.write("\n")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def host_memory():
    values = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        if key in ("MemAvailable", "Dirty", "Writeback", "Cached"):
            values[key] = int(value.split()[0]) * 1024
    return values


def host_cpu():
    return {row[0]: [int(x) for x in row[1:9]] for line in Path("/proc/stat").read_text().splitlines()
            if (row := line.split()) and row[0].startswith("cpu")}


class Limits:
    def __init__(self, args):
        self.path = args.out.parent
        self.cap = args.output_mib * MIB
        self.memory = args.memory_mib * MIB
        self.next_sample = 0
        self.peak_temperature = None
        try:
            self.device = device_for(self.path)
        except (OSError, ValueError):
            self.device = None
        if args.large and self.device is None:
            raise ValueError("large trials require an observable NVMe and temperature sensor")
        start = self.snapshot()
        if start["free_bytes"] < max(2 * self.cap, 512 * MIB):
            raise ValueError("insufficient free space for the bounded output")
        if start["memory"]["MemAvailable"] < self.memory + 256 * MIB:
            raise ValueError("insufficient available memory for the requested budget")
        self.before = start

    def check(self):
        now = time.monotonic_ns()
        if now < self.next_sample:
            return
        self.next_sample = now + 100_000_000
        if host_memory()["MemAvailable"] < 256 * MIB:
            raise RuntimeError("host memory headroom fell below 256 MiB")
        if self.device:
            self.check_temperature(sample(*self.device[:2]))

    def check_temperature(self, values):
        temperature = values["temperature_c"]
        if not 0 < temperature < TEMPERATURE_C:
            raise RuntimeError(f"NVMe temperature outside trial bounds: {temperature} °C")
        self.peak_temperature = max(self.peak_temperature or 0, temperature)

    def snapshot(self):
        storage = sample(*self.device[:2]) if self.device else None
        if storage:
            self.check_temperature(storage)
        return dict(monotonic_ns=time.monotonic_ns(), free_bytes=shutil.disk_usage(self.path).free,
                    memory=host_memory(), cpu=host_cpu(), nvme=storage)

    def report(self):
        after = self.snapshot()
        usage = {}
        for cpu, before in self.before["cpu"].items():
            if cpu in after["cpu"]:
                delta = [b - a for a, b in zip(before, after["cpu"][cpu])]
                usage[cpu] = (sum(delta) - delta[3] - delta[4]) / max(sum(delta), 1)
        disk = self.before["nvme"]
        return dict(before=self.before, after=after, cpu_busy_fraction=usage,
                    nvme_model=(self.device[2] / "model").read_text().strip() if self.device else None,
                    nvme_device=self.device[0].name if self.device else None,
                    peak_nvme_temperature_c=self.peak_temperature,
                    device_written_bytes=after["nvme"]["disk_written_bytes"] - disk["disk_written_bytes"] if disk else None)


class HostTimeline:
    fields = ("monotonic_ns", "dirty_bytes", "writeback_bytes", "dirtied_pages", "written_pages",
              "block_in_flight", "block_write_bytes", "block_write_ms", "block_active_ms", "block_weighted_ms",
              "block_flushes", "block_flush_ms")
    capacity = 8192

    def __init__(self, output, disk, interval_ms):
        self.output = output
        self.disk = disk
        self.interval = interval_ms / 1000
        self.rows = []
        self.error = None
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self.sample, name="host-timeline")

    def sample(self):
        try:
            while not self.stop.is_set() and len(self.rows) < self.capacity:
                now = time.monotonic_ns()
                memory = host_memory()
                vm = {key: int(value) for key, value in
                      (line.split() for line in Path("/proc/vmstat").read_text().splitlines())
                      if key in ("nr_dirtied", "nr_written")}
                block = list(map(int, (self.disk / "stat").read_text().split())) if self.disk else None
                counters = ((block[8], block[6] * 512, block[7], block[9], block[10],
                             block[15] if len(block) > 16 else None, block[16] if len(block) > 16 else None)
                            if block is not None else (None,) * 7)
                self.rows.append((now, memory.get("Dirty"), memory.get("Writeback"), vm.get("nr_dirtied"),
                                  vm.get("nr_written"), *counters))
                self.stop.wait(max(0, self.interval - (time.monotonic_ns() - now) / S))
        except (OSError, ValueError) as error:
            self.error = str(error)

    def __enter__(self):
        self.worker.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.worker.join()
        with self.output.open("x", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(self.fields)
            writer.writerows(self.rows)

    def report(self):
        return dict(csv=self.output.name, samples=len(self.rows), interval_ms=self.interval * 1000,
                    capped=len(self.rows) == self.capacity, error=self.error)


def wait_until(predicate, seconds, limits):
    end = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= end:
            raise TimeoutError("benchmark phase timed out")
        limits.check()
        time.sleep(.01)


def child(stack, args, log, stdout=None, env=None):
    out = stack.enter_context(log.open("xb"))
    proc = subprocess.Popen([str(x) for x in args], stdout=out if stdout is None else stdout,
                            stderr=out, cwd=ROOT, start_new_session=True, env=env)
    stack.callback(stop, proc)
    return proc


def stop(proc):
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGINT)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    return proc.returncode


def success(proc, seconds, limits):
    wait_until(lambda: proc.poll() is not None, seconds, limits)
    if proc.returncode:
        raise RuntimeError(f"command failed ({proc.returncode}): {proc.args}")


def bridge_script(args):
    return ROOT / "tools" / ("ros_image_bench/native_bridge.py" if args.receiver == "native"
                              else "ros2_raw_bridge.py")


def make_config(args, extras):
    cap = args.output_mib * MIB
    budget = args.memory_mib * MIB // (1 if args.layer == "direct" else 2)
    sources = []
    for i in range(args.cameras):
        value = f'[[sources]]\nid="camera_{i}"\nbuffers={args.buffers}\n'
        if args.layer == "direct":
            phase = i * 1_000_000 // (args.cameras * args.fps) if args.fps else 0
            offer_limit = f", offer_limit={args.frames_per_source}" if args.frames_per_source else ""
            raw_file = f", raw_file={json.dumps(str(args.raw_images), ensure_ascii=False)}" if args.raw_images else ""
            transform_cap = f"max_transformed_bytes={args.max_transformed_bytes}\n" if args.max_transformed_bytes else ""
            value += (f'kind="image"\ntransform="{args.transform}"\n{transform_cap}'
                      f'image={{ width={args.width}, height={args.height}, format="{args.format}", '
                      f'{f"frame_bytes={args.payload}, " if args.format == "bytes" else ""}'
                      f'mode="{args.mode}", pattern="{args.pattern}", frames={args.images}, '
                      f'fps={args.fps}, phase_us={phase}, catch_up={str(args.catch_up).lower()}'
                      f'{offer_limit}{raw_file} }}\n')
        else:
            value += (f'kind="ros2"\ntopic="{args.prefix}/camera_{i}/image_raw"\n'
                      f'message_type="sensor_msgs/msg/Image"\nqos="{args.qos}"\n'
                      f'max_payload_bytes={args.payload + 256}\n'
                      f'bridge={json.dumps(str(bridge_script(args)))}\n')
        sources.append(value)
    return (f'[record]\nwriter="{args.writer}"\nqueue_capacity={args.queue}\n'
            f'in_flight={args.depth}\nmax_borrowed_in_flight={args.depth}\n'
            f'memory_budget_bytes={budget}\nmax_output_bytes={cap}\nseed={args.seed}\n'
            f'metrics_interval_ms={args.sample_ms or 50}\n'
            f'commit_bytes={args.commit_mib * MIB}\ncommit_interval_ms={args.commit_ms}\n'
            f'[durability]\nmode="{args.durability}"\nmax_pending_bytes={args.pending_mib * MIB}\n'
            + "\n".join(sources + extras))


def send_aux(args, udp, can, begin, publisher):
    cpu = time.thread_time_ns()
    sent = {"udp": Counter(), "can": Counter()}
    sent_bytes = dict(udp=0, can=0)
    errors = dict(udp=0, can=0)
    i = 0
    end = begin + args.seconds * S
    while publisher.poll() is None and time.monotonic_ns() < end:
        due = begin + i * 1_000_000
        now = time.monotonic_ns()
        if now < due:
            time.sleep((due - now) / S)
            continue
        if now >= end:
            break
        i = max(i, (now - begin) // 1_000_000)
        data = udp_payload(i)
        sender, port = udp
        try:
            sender.sendto(data, ("127.0.0.1", port))
            sent["udp"][data] += 1
            sent_bytes["udp"] += len(data)
        except OSError:
            errors["udp"] += 1
        if can is not None and (i // 10 != (i - 1) // 10 or not sent["can"]):
            for wire, payload, fields in can_frames(i):
                try:
                    can.send(wire)
                    sent["can"][(fields["raw_can_id"], payload)] += 1
                    sent_bytes["can"] += len(payload)
                except OSError:
                    errors["can"] += 1
        i += 1
    return sent, sent_bytes, errors, time.thread_time_ns() - cpu


def cpp_command(args):
    width, height, fmt = (args.payload, 1, "mono8") if args.format == "bytes" else (args.width, args.height, args.format)
    command = [args.publisher, "--cameras", args.cameras, "--images", args.images,
               "--width", width, "--height", height, "--format", fmt, "--seed", args.seed,
               "--fps", args.fps, "--seconds", args.seconds, "--qos", args.qos,
               "--pattern", args.pattern, "--prefix", args.prefix,
               "--max-memory", args.memory_mib * MIB // 2,
               "--max-wire-bytes", args.output_mib * MIB * 9 // 10]
    if args.catch_up:
        command.append("--catch-up")
    return command


def bridge_sink(proc, cap):
    cpu = time.thread_time_ns()
    wire = bytearray(cap)
    header = proc.stdout.read(12)
    if len(header) != 12:
        raise RuntimeError("missing bridge schema handshake")
    size, stamp = struct.unpack("<IQ", header)
    if not 0 < size <= MIB or stamp or len(proc.stdout.read(size)) != size:
        raise RuntimeError("invalid bridge schema handshake")
    frames = size_sum = truncated = 0
    first = last = None
    while len(header := proc.stdout.read(12)) == 12:
        size, _ = struct.unpack("<IQ", header)
        if size == 0xffffffff:
            truncated += 1
            continue
        if size > cap:
            raise RuntimeError("bridge frame exceeded the configured bound")
        if proc.stdout.readinto(memoryview(wire)[:size]) != size:
            break
        last = time.monotonic_ns()
        if first is None:
            first = last
        frames += 1
        size_sum += size
    return dict(ok=frames, serialized_bytes=size_sum, truncated=truncated, first_ns=first,
                last_ns=last, pipe_reader_cpu_ns=time.thread_time_ns() - cpu)


def bridge_usage(proc):
    try:
        stat = Path(f"/proc/{proc.pid}/stat").read_text().rsplit(")", 1)[1].split()
        ticks = int(stat[11]) + int(stat[12])
        fields = Path(f"/proc/{proc.pid}/status").read_text().splitlines()
        rss = next((int(line.split()[1]) * 1024 for line in fields if line.startswith("VmHWM:")), None)
        return dict(bridge_cpu_ns=ticks * S // os.sysconf("SC_CLK_TCK"), bridge_peak_rss_bytes=rss)
    except FileNotFoundError:
        return dict(bridge_cpu_ns=None, bridge_peak_rss_bytes=None)


def run(args, limits):
    config = args.out / "config.toml"
    output = args.out / "run.mcap"
    pub = args.out / "publisher.json"
    aux = producer = receiver = bridge_report = None
    extras = []
    timeline = None
    bridge_env = None
    if args.receiver == "native":
        bridge_env = os.environ | {"RECORDER_NATIVE_IMAGE_BRIDGE": str(args.publisher.with_name("image_bridge"))}
    with ExitStack() as stack:
        if args.sample_ms:
            timeline = stack.enter_context(HostTimeline(args.out / "host-timeline.csv",
                                                        limits.device[0] if limits.device else None,
                                                        args.sample_ms))
        if args.layer in ("udp", "mixed"):
            try:
                sender, port = open_udp()
            except PermissionError as error:
                raise Unavailable(f"loopback UDP unavailable: {error}") from error
            stack.enter_context(sender)
            extras.append(f'[[sources]]\nid="udp"\nkind="udp"\nbind="127.0.0.1:{port}"\nmax_payload_bytes=512\n')
            can = None
            if args.layer == "mixed":
                try:
                    can = stack.enter_context(open_can(args.interface))
                except OSError as error:
                    if error.errno in (errno.ENODEV, errno.ENXIO, errno.EPERM, errno.EACCES,
                                      errno.EAFNOSUPPORT, errno.EPROTONOSUPPORT) or not Path(
                                          f"/sys/class/net/{args.interface}").exists():
                        raise Unavailable(f"SocketCAN unavailable on {args.interface}: {error}") from error
                    raise
                if Path(f"/sys/class/net/{args.interface}/mtu").read_text().strip() != "72":
                    raise Unavailable(f"{args.interface} must have MTU 72 for CAN FD")
                extras.append(f'[[sources]]\nid="can"\nkind="socketcan"\ninterface="{args.interface}"\nenable_fd=true\nerror_frames=true\n')
        recording = args.layer in ("direct", "ros", "udp", "mixed")
        if recording:
            config.write_text(make_config(args, extras))
            command = [args.recorder, "record-images" if args.layer == "direct" else "record-live",
                       "--config", config, "--output", output, "--measure", "--duration-sec",
                       args.seconds if args.layer == "direct" else args.seconds + 30]
            if args.large:
                command.append("--allow-large-output")
            record = child(stack, command, args.out / "record.log", env=bridge_env)
        if args.layer == "direct":
            success(record, args.seconds + 60, limits)
        else:
            command = cpp_command(args)
            if args.layer == "dds":
                sink = child(stack, command + ["--receive", "--seconds", args.seconds + 35,
                                               "--report", args.out / "receiver.json"], args.out / "receiver.log")
            if args.layer == "bridge":
                executor = ThreadPoolExecutor(max_workers=args.cameras)
                stack.callback(executor.shutdown)
                bridges = []
                for n in range(args.cameras):
                    topic = f"{args.prefix}/camera_{n}/image_raw"
                    bridge = child(stack, [sys.executable, bridge_script(args), topic,
                                           "sensor_msgs/msg/Image", args.qos, args.payload + 256],
                                   args.out / f"bridge-{n}.log", stdout=subprocess.PIPE, env=bridge_env)
                    bridges.append((topic, bridge, executor.submit(bridge_sink, bridge, args.payload + 256)))
            start_file = args.out / "publisher-start.txt"
            producer = child(stack, command + ["--report", pub, "--start-file", start_file]
                             + (["--allow-no-subscriber"] if args.layer == "publisher" else []),
                             args.out / "publisher.log")
            if extras:
                wait_until(lambda: (start_file.is_file() and start_file.stat().st_size) or
                           producer.poll() is not None, 35, limits)
                if not start_file.is_file():
                    raise RuntimeError("publisher did not start; inspect publisher.log and record.log")
                begin = int(start_file.read_text())
                pool = ThreadPoolExecutor(max_workers=1)
                stack.callback(pool.shutdown)
                aux_result = pool.submit(send_aux, args, (sender, port), can, begin, producer)
            success(producer, args.seconds + 40, limits)
            if extras:
                aux = aux_result.result()
            # Allow DDS and the pipe to deliver the tail before requesting capture shutdown.
            time.sleep(.15)
            if args.layer == "dds":
                if stop(sink):
                    raise RuntimeError("native DDS receiver failed")
                receiver = json.loads((args.out / "receiver.json").read_text())
            if args.layer == "bridge":
                rows = []
                for topic, bridge, received in bridges:
                    usage = bridge_usage(bridge)
                    stop(bridge)
                    rows.append(dict(topic=topic, **received.result(), **usage))
                bridge_report = rows
            if recording and stop(record):
                raise RuntimeError("recorder failed; inspect record.log")
    telemetry = limits.report()
    if timeline:
        telemetry["timeline"] = timeline.report()
    publisher = json.loads(pub.read_text()) if pub.exists() else None
    if not recording:
        return dict(publisher=publisher, receiver=receiver, bridge=bridge_report, telemetry=telemetry)
    verified = json.loads(subprocess.check_output(
        [args.recorder, "verify-live", "--input", output], text=True, timeout=180))
    report = json.loads((args.out / "run-summary.json").read_text())
    if not (verified["ok"] and report["ok"] and report["all_resources_returned"]
            and report["loss_log_synced"] and report["writer"]["final_sync"]
            and report["durability"]["journal_synced"]):
        raise ValueError("verification or drain invariant failed")
    losses = {}
    with (args.out / "run-loss.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line)
            losses.setdefault(row["stream"], Counter())[row["reason"]] += row["end"] - row["start"]
    integrity = verify_producer(output, publisher, aux, args) if publisher else None
    return dict(publisher=publisher, recorder=report, verifier=verified, match=integrity,
                telemetry=telemetry,
                mcap_bytes=output.stat().st_size, losses=losses,
                aux_cpu_ns=aux[3] if aux else None,
                aux_offered_Bps=None if not aux else {k: rate(v, publisher["end_ns"]-publisher["begin_ns"]) for k,v in aux[1].items()})


def verify_producer(path, publisher, aux, args):
    from rclpy.serialization import deserialize_message
    from sensor_msgs.msg import Image

    topics = {row["topic"]: dict(row, recorded=0, previous=-1) for row in publisher["topics"]}
    auxiliary = aux[0] if aux else {}
    seen_aux = {key: 0 for key in auxiliary}
    for info, body in messages(path):
        topic = info["topic"]
        if topic in topics:
            row = topics[topic]
            encapsulation, seconds, nanos = struct.unpack_from("<III", body)
            sequence = seconds * S + nanos
            hashes = row["tail_crc32"]
            if (len(body) != row["cdr_size"] or encapsulation != row["encapsulation_le"]
                    or nanos >= S or not row["previous"] < sequence < row["ok"]
                    or zlib.crc32(body[12:]) != hashes[sequence % len(hashes)]):
                raise ValueError(f"source CDR mismatch, duplicate, or reordering on {topic}, sequence {sequence}")
            if row["recorded"] == 0:
                image = deserialize_message(body, Image)
                width, height, encoding = (args.payload, 1, "mono8") if args.format == "bytes" else (
                    args.width, args.height, args.format)
                if (image.width, image.height, image.encoding, image.step, len(image.data),
                    image.header.stamp.sec, image.header.stamp.nanosec) != (
                        width, height, encoding, args.payload // height, args.payload, seconds, nanos):
                    raise ValueError(f"standard Image decoding mismatch on {topic}")
            row["recorded"] += 1
            row["previous"] = sequence
        elif info["encoding"] in ("recorder-udp-v1", "recorder-socketcan-v1"):
            can = info["encoding"] == "recorder-socketcan-v1"
            kind, key = ("can", (info["raw_can_id"], body)) if can else ("udp", body)
            if auxiliary[kind][key] <= 0:
                raise ValueError(f"unexpected or duplicate {kind} payload")
            auxiliary[kind][key] -= 1
            seen_aux[kind] += 1
        else:
            raise ValueError(f"unexpected topic {topic}")
    result = dict(topics={topic: dict(published=r["ok"], recorded=r["recorded"],
                                      missing_before_or_in_recorder=r["ok"] - r["recorded"],
                                      content_verified=r["recorded"] > 0,
                                      standard_image_decoded=r["recorded"] > 0) for topic, r in topics.items()})
    if any(not row["recorded"] for row in topics.values()):
        raise ValueError("a published image topic never reached the recording")
    if aux:
        result["auxiliary"] = {k: dict(recorded=seen_aux[k], unrecorded=sum(rows.values()),
                                     send_failed=aux[2][k]) for k, rows in auxiliary.items() if seen_aux[k] or rows}
    return result


def summarize(data, args):
    if "recorder" not in data:
        publisher = data["publisher"]
        elapsed = publisher["end_ns"] - publisher["begin_ns"]
        sink = (data.get("receiver") or {}).get("topics") or data.get("bridge") or []
        lookup = {row["topic"]: row for row in sink}
        receive_ns = max([publisher["end_ns"], *(row["last_ns"] or 0 for row in sink)]) - publisher["begin_ns"]
        return [dict(source=p["topic"], offered_Bps=rate(p["payload_bytes"], elapsed),
                     offered_serialized_Bps=rate(p["serialized_bytes"], elapsed),
                     received_Bps=rate(lookup[p["topic"]]["ok"] * args.payload, receive_ns) if sink else None,
                     received_serialized_Bps=rate(lookup[p["topic"]]["serialized_bytes"], receive_ns) if sink else None,
                     input_ns=elapsed, receive_ns=receive_ns if sink else None, sent=p["ok"], send_failed=p["failed"],
                     received=lookup[p["topic"]]["ok"] if sink else None,
                     generator_cpu_ns=p["thread_cpu_ns"], generator_set_bytes=p["set_bytes"],
                     bridge_cpu_ns=lookup.get(p["topic"], {}).get("bridge_cpu_ns"))
                for p in publisher["topics"]]

    report = data["recorder"]
    clock = report["measurement"]
    publisher = data["publisher"]
    epoch = clock["session_start_monotonic_ns"]
    if publisher:
        start, end = publisher["begin_ns"] - epoch, publisher["end_ns"] - epoch
    else:
        start, end = clock["input_start_ns"], clock["input_end_ns"]
        if args.frames_per_source:
            # Include the full planned interval even if the producer missed
            # its final ticks, and extend it for a late final offer.
            end = start + (args.frames_per_source * S + args.fps - 1) // args.fps
            last = [source["receive"]["metrics"]["generator"]["last_offer_ns"]
                    for source in report["sources"]]
            if any(value is not None for value in last):
                end = max(end, max(value for value in last if value is not None) + S // (args.fps * args.cameras))
    elapsed = end - start
    synced = clock["records_synced_at_ns"]
    source_rx = [source["receive"]["metrics"] for source in report["sources"]]
    source_io = report["writer"]["source_io"]
    def span(rows, key):
        return max([end, *(row[key] or 0 for row in rows)]) - start
    receive_ns = span(source_rx, "last_receive_ns")
    accept_ns = span(source_rx, "last_accepted_ns")
    submit_ns = span(source_io, "last_submit_ns")
    write_ns = span(source_io, "last_completion_ns")
    rows = []
    for index, (source, rx, io) in enumerate(zip(report["sources"], source_rx, source_io, strict=True)):
        count = source["counts"]
        hist = source["pool"]["hold_ns"]
        gen = rx["generator"]
        p = publisher["topics"][index] if publisher and index < args.cameras else None
        if gen:
            offered, sent, failures = gen["offered_payload_bytes"], gen["offered"], gen["rejected"]
        elif p:
            offered, sent, failures = p["payload_bytes"], p["ok"], p["failed"]
        else:
            aux = data["match"]["auxiliary"].get(source["source_kind"].replace("socketcan", "can"), {})
            sent, failures = aux.get("recorded", 0) + aux.get("unrecorded", 0), aux.get("send_failed")
            offered = None
        received, accepted = rx["received_payload_bytes"], rx["accepted_payload_bytes"]
        upstream_gap = None
        if p:
            upstream_gap = sent - count["generated"]
            if upstream_gap < 0:
                raise ValueError("recorder observed more frames than the producer reported")
            if received == count["generated"] * p["cdr_size"] and accepted == count["accepted"] * p["cdr_size"]:
                received, accepted = count["generated"] * args.payload, count["accepted"] * args.payload
            else:
                received = accepted = None
        stored = io["written_record_bytes"]
        rows.append(dict(source=source["id"], offered_Bps=rate(offered, elapsed) if offered is not None
                         else (data.get("aux_offered_Bps") or {}).get(source["source_kind"].replace("socketcan", "can")),
                         received_Bps=rate(received, receive_ns), accepted_Bps=rate(accepted, accept_ns),
                         offered_serialized_Bps=rate(p["serialized_bytes"], elapsed) if p else None,
                         received_record_Bps=rate(rx["received_payload_bytes"], receive_ns),
                         accepted_record_Bps=rate(rx["accepted_record_bytes"], accept_ns),
                         writer_submit_Bps=rate(io["submitted_record_bytes"], submit_ns),
                         written_Bps=rate(stored, write_ns),
                         durable_Bps=rate(stored, synced - start),
                         input_ns=elapsed, receive_ns=receive_ns, accept_ns=accept_ns,
                         submit_ns=submit_ns, write_ns=write_ns, sync_ns=synced-start,
                         drain_ns=max(0, synced-end),
                         capture_post_input_ns=max(0, clock["input_end_ns"]-end),
                         recorder_drain_ns=max(0, synced-clock["input_end_ns"]),
                         sent=sent, send_failed=failures, missed_schedule=gen["missed_schedule"] if gen else None,
                         received=count["generated"], accepted=count["accepted"],
                         committed=count["committed"], upstream_gap=upstream_gap,
                         internal_loss=count["before_accept_loss"] + count["after_accept_loss"],
                         loss_reasons=json.dumps(data["losses"].get(index, {}), sort_keys=True),
                         unknown=count["unknown"], pool_exhausted=rx["pool_exhausted"],
                         copy_bytes=rx["identity_copy_bytes"], queue_full=rx["queue_full"],
                         queue_wait_max_ns=io["queue_wait_max_ns"],
                         hold_p50_ns=hist.get("p50"), hold_p95_ns=hist.get("p95"),
                         hold_p99_ns=hist.get("p99"), hold_max_ns=hist.get("max"),
                         source_cpu_ns=rx["thread_cpu_ns"],
                         bridge_cpu_ns=(rx["backend_usage"] or {}).get("cpu_ns_estimate"),
                         transform_input_bytes=rx["transform_input_bytes"],
                         transform_output_bytes=rx["transform_output_bytes"], transform_ns=rx["transform_ns"],
                         generator_cpu_ns=p["thread_cpu_ns"] if p else rx["thread_cpu_ns"] if gen else None,
                         generator_set_bytes=p["set_bytes"] if p else gen["set_bytes"] if gen else None))
    return rows


def aggregated(rows, data):
    aggregate = {}
    for key, value in rows[0].items():
        if key.endswith("_Bps"):
            rates = [row.get(key) for row in rows]
            aggregate[key] = sum(rates) if all(r is not None for r in rates) else None
        elif key in ("input_ns", "receive_ns", "accept_ns", "submit_ns", "write_ns", "sync_ns",
                     "drain_ns", "capture_post_input_ns", "recorder_drain_ns"):
            aggregate[key] = value
    if "mcap_bytes" in data:
        aggregate["mcap_durable_Bps"] = rate(data["mcap_bytes"], aggregate["sync_ns"])
    return aggregate


def qualify_direct(args, rows, aggregate):
    if not args.frames_per_source:
        return None
    planned = args.frames_per_source * args.cameras
    offered = sum(row["sent"] for row in rows)
    accepted = sum(row["accepted"] for row in rows)
    committed = sum(row["committed"] for row in rows)
    missed = sum(row["missed_schedule"] for row in rows)
    loss = sum(row["internal_loss"] for row in rows)
    unknown = sum(row["unknown"] for row in rows)
    payload_durable = rate(committed * args.payload, aggregate["sync_ns"])
    lossless = (len(rows) == args.cameras
                and all(row["sent"] == row["accepted"] == row["committed"] == args.frames_per_source for row in rows)
                and not (missed or loss or unknown or any(row["send_failed"] for row in rows)))
    offered_target = args.min_offered_bps
    durable_target = args.min_durable_bps
    return dict(passed=lossless and (aggregate["offered_Bps"] or 0) >= offered_target
                and (payload_durable or 0) >= durable_target,
                planned=planned, offered=offered, accepted=accepted, committed=committed,
                missed_schedule=missed, internal_loss=loss, unknown=unknown, lossless=lossless,
                min_offered_Bps=offered_target, min_durable_payload_Bps=durable_target,
                durable_payload_Bps=payload_durable)


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--layer", choices=("direct", "publisher", "dds", "bridge", "ros", "udp", "mixed"), default="direct")
    p.add_argument("--mode", choices=("copy", "borrow"), default="copy")
    p.add_argument("--writer", choices=("sync", "io-uring"), default="sync")
    p.add_argument("--durability", choices=("barrier", "overlap"), default="overlap")
    p.add_argument("--transform", choices=("identity", "zstd"), default="identity")
    p.add_argument("--format", choices=("rgb8", "mono8", "bytes"), default="rgb8")
    p.add_argument("--pattern", choices=("random", "constant", "random-prefix"),
                   help="random-prefix uses pseudorandom bytes in the first sixteenth of each Direct image")
    p.add_argument("--raw-images", type=Path, help="prefill the Direct dataset from concatenated raw frames")
    p.add_argument("--max-transformed-bytes", type=int, help="size of each Direct zstd output slot before envelope")
    p.add_argument("--qos", choices=("reliable", "sensor-data"), default="reliable")
    p.add_argument("--receiver", choices=("python", "native"), default="python")
    p.add_argument("--sample-ms", type=int, default=0, help="sample Linux VM and block statistics every 10–250 ms")
    p.add_argument("--interface", default="vcan0")
    p.add_argument("--publisher", type=Path)
    p.add_argument("--recorder", type=Path, default=ROOT / "target/release/recorder")
    p.add_argument("--out", type=Path)
    p.add_argument("--large", action="store_true", help="opt in above 256 MiB or two seconds, requires NVMe telemetry")
    p.add_argument("--catch-up", action="store_true")
    p.add_argument("--frames-per-source", type=int, help="qualify a fixed number of paced Direct offers per source")
    p.add_argument("--min-offered-bps", type=int, default=0)
    p.add_argument("--min-durable-bps", type=int, default=0, help="minimum committed original payload bytes/sec")
    for name, value in (("width", 640), ("height", 480), ("frame-bytes", 0), ("cameras", 2),
                        ("images", 16), ("buffers", 8), ("fps", 30), ("seconds", 1), ("seed", 42),
                        ("output-mib", 256), ("memory-mib", 256), ("queue", 64), ("cpus", 8), ("depth", 4),
                        ("commit-mib", 64), ("commit-ms", 100), ("pending-mib", 128)):
        p.add_argument("--" + name, type=int, default=value)
    args = p.parse_args()
    if args.format == "bytes":
        args.width = args.height = 0
        args.payload = args.frame_bytes
    else:
        args.payload = args.width * args.height * (3 if args.format == "rgb8" else 1)
        if args.width <= 0 or args.height <= 0 or args.frame_bytes:
            p.error("pixel formats require positive dimensions; --frame-bytes is for bytes")
    max_buffers = 512 if args.max_transformed_bytes is not None else 64
    if (not 1 <= args.payload <= 16*MIB-256 or not 1 <= args.cameras <= 8 or not 1 <= args.images <= 64
            or not 1 <= args.buffers <= max_buffers or not 0 <= args.fps <= 10000 or not 1 <= args.seconds <= 30
            or not 16 <= args.output_mib <= 8192 or not 64 <= args.memory_mib <= 3072
            or not 1 <= args.queue <= 4096 or not 1 <= args.cpus <= 16 or not 1 <= args.depth <= 32
            or not 0 <= args.seed < 2**64):
        p.error("workload exceeds the supported image, CPU, buffer, duration or byte bounds")
    if (args.seconds > 2 or args.output_mib > 256) and not args.large:
        p.error("explicit --large required above 256 MiB or two seconds")
    if not (1 <= args.commit_mib <= args.pending_mib <= 2048 and 1 <= args.commit_ms <= 30000):
        p.error("invalid commit limits")
    if args.frames_per_source is not None:
        if (args.layer != "direct" or not args.fps or args.catch_up
                or not 1 <= args.frames_per_source <= args.fps * args.seconds):
            p.error("fixed offers require paced Direct input without catch-up and enough time for each offer")
        wire_bound = args.frames_per_source * args.cameras * (args.payload + 87) + MIB
        if args.transform == "identity" and wire_bound > args.output_mib * MIB:
            p.error("the full identity workload must fit below the MCAP output cap")
    elif args.min_offered_bps or args.min_durable_bps:
        p.error("bandwidth qualification requires --frames-per-source")
    if min(args.min_offered_bps, args.min_durable_bps) < 0:
        p.error("bandwidth thresholds must be nonnegative")
    if not args.interface.startswith("vcan") or not args.interface.isalnum():
        p.error("CAN load requires a dedicated vcan interface")
    if args.sample_ms != 0 and not 10 <= args.sample_ms <= 250:
        p.error("--sample-ms needs a value between 10 and 250, or zero to disable")
    if args.receiver == "native" and args.layer not in ("bridge", "ros", "udp", "mixed"):
        p.error("--receiver native requires a bridge or ROS recording layer")
    if args.layer != "direct" and (args.transform != "identity" or args.mode != "copy"):
        p.error("ROS trials require identity; use --mode borrow only for direct")
    if args.max_transformed_bytes is not None and (
            args.layer != "direct" or args.transform != "zstd" or args.max_transformed_bytes < 1):
        p.error("max-transformed-bytes requires Direct zstd and a positive byte limit")
    if args.layer != "direct" and (args.pattern == "random-prefix" or args.raw_images):
        p.error("raw-images and random-prefix are supported only by the Direct generator")
    if args.raw_images:
        if args.pattern:
            p.error("raw-images cannot be combined with a synthetic pattern")
        args.raw_images = args.raw_images.resolve()
        if not args.raw_images.is_file() or args.raw_images.stat().st_size != args.images * args.payload:
            p.error("raw-images must contain exactly --images concatenated raw frames")
        args.pattern = "file"
    else:
        args.pattern = args.pattern or "random"
    if args.mode == "borrow":
        if args.transform != "identity":
            p.error("borrow requires identity")
        args.buffers = args.images
    if args.layer != "direct":
        if args.publisher is None:
            build = ROOT / "target/ros-image-host"
            if not os.environ.get("AMENT_PREFIX_PATH"):
                p.error("source the Jazzy environment or pass --publisher with a built executable")
            subprocess.run(["cmake", "-S", ROOT / "tools/ros_image_bench", "-B", build,
                            "-DCMAKE_BUILD_TYPE=Release"], check=True)
            subprocess.run(["cmake", "--build", build, "-j2"], check=True)
            args.publisher = build / "image_bench"
        args.publisher = args.publisher.resolve(strict=True)
        if args.receiver == "native" and not os.access(args.publisher.with_name("image_bridge"), os.X_OK):
            p.error("build the image_bridge executable beside image_bench")
    args.recorder = args.recorder.resolve()
    if args.out is None:
        (ROOT / "target").mkdir(exist_ok=True)
        args.out = Path(tempfile.mkdtemp(prefix="image-bench.", dir=ROOT / "target")) / "run"
    args.out = args.out.resolve()
    args.prefix = f"/recorder_bench/run_{uuid.uuid4().hex}"
    return args


def skip(path, reason):
    report = dict(status="SKIP", reason=reason)
    dump(path / "results.json", report)
    with (path / "sources.csv").open("x", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(report))
        writer.writeheader()
        writer.writerow(report)
    print(f"SKIP {reason}")
    return 77


def main():
    args = arguments()
    affinity = sorted(os.sched_getaffinity(0))[:args.cpus]
    os.sched_setaffinity(0, affinity)
    limits = Limits(args)
    args.out.mkdir(exist_ok=False)
    manifest = {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()}
    manifest["affinity"] = affinity
    if shutil.which("git"):
        revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        manifest["git_sha"] = revision.stdout.strip() if not revision.returncode else None
        state = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True)
        manifest["worktree_dirty"] = bool(state.stdout) if not state.returncode else None
    manifest["recorder_sha256"] = sha256(args.recorder) if args.recorder.is_file() else None
    if args.raw_images:
        manifest["raw_images_sha256"] = sha256(args.raw_images)
    manifest["publisher_sha256"] = sha256(args.publisher) if args.publisher else None
    if args.receiver == "native":
        manifest["receiver_sha256"] = sha256(args.publisher.with_name("image_bridge"))
    dump(args.out / "manifest.json", manifest)
    if args.writer == "io-uring" and args.layer in ("direct", "ros", "udp", "mixed"):
        probe = subprocess.run([sys.executable, ROOT / "tools/probe_io_uring.py"], capture_output=True, text=True)
        if probe.returncode:
            return skip(args.out, probe.stderr.strip())
    try:
        data = run(args, limits)
        rows = summarize(data, args)
        aggregate = aggregated(rows, data)
        qualification = qualify_direct(args, rows, aggregate)
        status = "FAIL" if qualification and not qualification["passed"] else "PASS"
        dump(args.out / "results.json", dict(status=status, manifest=manifest, sources=rows,
                                            aggregate=aggregate, qualification=qualification, **data))
        with (args.out / "sources.csv").open("x", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        print(json.dumps(dict(status=status, output=str(args.out), qualification=qualification, **aggregate)))
        return int(status == "FAIL")
    except Unavailable as error:
        return skip(args.out, str(error))
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        dump(args.out / "failure.json", dict(status="FAIL", error=str(error)))
        raise


if __name__ == "__main__":
    sys.exit(main())
