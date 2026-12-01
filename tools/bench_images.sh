#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
cargo build --release --locked --target-dir target

layer=direct
next_layer=false
publisher=false
for arg in "$@"; do
    if $next_layer; then
        layer=$arg
        next_layer=false
    else
        case "$arg" in
            --layer) next_layer=true ;;
            --layer=*) layer=${arg#*=} ;;
            --publisher|--publisher=*) publisher=true ;;
        esac
    fi
done

image=mcap-player-dev:rust-1.91.1-jazzy
if [[ $layer != direct && -z ${AMENT_PREFIX_PATH:-} ]] && ! $publisher &&
    command -v docker >/dev/null && docker image inspect "$image" >/dev/null 2>&1; then
    network=none
    if [[ $layer == mixed ]]; then
        network=host
    fi
    exec docker run --rm --pull=never --network "$network" --user "$(id -u):$(id -g)" \
        --env HOME=/tmp --env ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST \
        --env "ROS_DOMAIN_ID=${ROS_DOMAIN_ID:-59}" \
        --mount "type=bind,source=$PWD,target=$PWD,readonly" \
        --mount "type=bind,source=$PWD/target,target=$PWD/target" \
        --workdir "$PWD" --entrypoint /bin/bash "$image" -lc '
            source /opt/ros/jazzy/setup.bash &&
            cmake -S tools/ros_image_bench -B target/ros-image-container -DCMAKE_BUILD_TYPE=Release &&
            cmake --build target/ros-image-container -j2 &&
            exec python3 -B tools/bench_images.py --publisher target/ros-image-container/image_bench "$@"
        ' bench-images "$@"
fi
exec python3 -B tools/bench_images.py "$@"
