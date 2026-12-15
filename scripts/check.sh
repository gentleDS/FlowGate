#!/bin/sh
# Run from the repository root. All generated files stay outside the checkout.
set -eu
build_dir=${BUILD_DIR:-/tmp/flowgate-build}
cmake -G Ninja -S . -B "$build_dir" -DCMAKE_BUILD_TYPE="${BUILD_TYPE:-Release}" "$@"
cmake --build "$build_dir" -j "${JOBS:-4}"
ctest --test-dir "$build_dir" --output-on-failure
