#!/usr/bin/env python3
"""Retrieve the same installed Image schema, then replace this process with its C++ receiver."""

import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ros2_raw_bridge import definitions


def main():
    topic, kind, qos, bound = sys.argv[1:]
    if kind != "sensor_msgs/msg/Image":
        raise ValueError("the benchmark native bridge only accepts sensor_msgs/msg/Image")
    schema = definitions(kind)
    if not 0 < len(schema) <= 32768:
        raise ValueError("unsupported native bridge schema length")
    executable = os.environ["RECORDER_NATIVE_IMAGE_BRIDGE"]
    os.execv(executable, [executable, topic, kind, qos, bound, schema.decode("utf-8")])


if __name__ == "__main__":
    main()
