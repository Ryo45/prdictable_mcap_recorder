#!/usr/bin/env python3
"""Align durability intervals with host and recorder samples on CLOCK_MONOTONIC."""
import argparse
from bisect import bisect_left, bisect_right
import csv
import json
from pathlib import Path


def number(value):
    return int(value) if value not in (None, "") else None


def brackets(times, start, end):
    before = bisect_right(times, start) - 1
    after = bisect_left(times, end)
    return (before if before >= 0 else None, after if after < len(times) else None)


def window(rows, times, start, end):
    return rows[bisect_left(times, start):bisect_right(times, end)]


def maximum(rows, key):
    return max((row[key] for row in rows if row[key] is not None), default=None)


def delta(before, after, key):
    if before is None or after is None or before.get(key) is None or after.get(key) is None:
        return None
    return after[key] - before[key] if after[key] >= before[key] else None


def analyze(path):
    result = json.loads((path / "results.json").read_text())
    recorder = result["recorder"]
    measurement = recorder["measurement"]
    epoch = measurement["session_start_monotonic_ns"]
    durability = recorder["durability"]
    with (path / "host-timeline.csv").open(newline="") as file:
        host = [{key: number(value) for key, value in row.items()} for row in csv.DictReader(file)]
    times = [row["monotonic_ns"] - epoch for row in host]
    with (path / "run-metrics.csv").open(newline="") as file:
        monitor = {}
        for row in csv.DictReader(file):
            at = int(row["elapsed_ns"])
            current = monitor.setdefault(at, dict(queue=int(row["queue_depth"]),
                                                  submitted=int(row["in_flight"]), accumulated_losses={}))
            current["accumulated_losses"][row["source"]] = int(row["before_accept_loss"])
    monitor_times = sorted(monitor)
    monitor_rows = [monitor[time] for time in monitor_times]

    intervals = []
    for interval in durability.get("sync_intervals", []):
        start, end = interval["start_ns"], interval["end_ns"]
        during = window(host, times, start, end)
        before, after = brackets(times, start, end)
        left = host[before] if before is not None else None
        right = host[after] if after is not None else None
        inside = window(monitor_rows, monitor_times, start, end)
        a, b = brackets(monitor_times, start, end)
        losses = None
        if a is not None and b is not None:
            first, last = (monitor_rows[i]["accumulated_losses"] for i in (a, b))
            losses = {source: last[source] - first.get(source, 0) for source in last
                      if last[source] - first.get(source, 0) > 0}
        intervals.append(dict(
            **interval,
            duration_ns=end - start,
            journal_after_data_ns=(interval["journal_returned_ns"] - end
                                   if interval["journal_returned_ns"] is not None else None),
            host_samples=len(during),
            host_before_gap_ns=start - times[before] if before is not None else None,
            host_after_gap_ns=times[after] - end if after is not None else None,
            block_in_flight_peak=maximum(during, "block_in_flight"),
            block_idle_samples=sum(row["block_in_flight"] == 0 for row in during),
            dirty_peak_bytes=maximum(during, "dirty_bytes"),
            writeback_peak_bytes=maximum(during, "writeback_bytes"),
            bracketed_block_write_bytes=delta(left, right, "block_write_bytes"),
            bracketed_block_active_ms=delta(left, right, "block_active_ms"),
            bracketed_block_weighted_ms=delta(left, right, "block_weighted_ms"),
            bracketed_block_flushes=delta(left, right, "block_flushes"),
            bracketed_block_flush_ms=delta(left, right, "block_flush_ms"),
            bracketed_vm_written_pages=delta(left, right, "written_pages"),
            queue_peak=maximum(inside, "queue"),
            recorder_in_flight_peak=maximum(inside, "submitted"),
            bracketed_before_accept_losses=losses,
        ))
    return dict(trial=path.name, manifest=result["manifest"], rates=result["aggregate"],
                verifier=result["verifier"], losses=result["losses"],
                queue_peak=recorder["queue_peak"], writer_cpu_ns=recorder["writer"]["cpu_ns"],
                recorder_cpu_ns=measurement["recorder_cpu_ns"],
                bridge_cpu_ns=sum(row.get("bridge_cpu_ns") or 0 for row in result["sources"]),
                recorder_peak_rss_bytes=recorder["peak_rss_bytes"],
                host_timeline=result["telemetry"]["timeline"],
                durability_backpressure_ns=durability["backpressure_ns"],
                omitted_intervals=durability.get("sync_intervals_omitted", 0),
                sources=result["sources"], intervals=intervals)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+")
    args = parser.parse_args()
    print(json.dumps([analyze(path) for path in args.runs], indent=2))


if __name__ == "__main__":
    main()
