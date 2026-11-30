#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
root=$PWD
cargo build --locked --release --target-dir "$root/target"
out=$(mktemp -d "$root/target/live-e2e.XXXXXX")
printf 'Results: %s/run/results.json and results.csv\n' "$out"

export ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST
export ROS_DOMAIN_ID=57

if python3 -c 'import rclpy, ament_index_python, rosidl_runtime_py; from std_msgs.msg import String; from sensor_msgs.msg import Image' >/dev/null 2>&1; then
    printf 'Running with the host ROS 2 environment\n'
    exec python3 -B tools/run_real_source_validation.py --out "$out/run" --require-all
fi

image=mcap-player-dev:rust-1.91.1-jazzy
if command -v docker >/dev/null && docker image inspect "$image" >/dev/null 2>&1; then
    printf 'Running with the local Jazzy image and host vcan0\n'
    exec docker run --rm --pull=never --network host --user "$(id -u):$(id -g)" \
        --env HOME=/tmp --env ROS_AUTOMATIC_DISCOVERY_RANGE --env ROS_DOMAIN_ID \
        --mount "type=bind,source=$root,target=/workspace,readonly" \
        --mount "type=bind,source=$out,target=/results" \
        --workdir /workspace --entrypoint /bin/bash "$image" -lc \
        'source /opt/ros/jazzy/setup.bash && exec python3 -B tools/run_real_source_validation.py --out /results/run --require-all'
fi

printf 'ROS 2 and the local Jazzy image are unavailable. Running available tests.\n' >&2
exec python3 -B tools/run_real_source_validation.py --out "$out/run" --require-all
