#!/bin/sh
# Run inside the profiling image after building a gateway with frame pointers.
set -eu
gateway="$1"
output="$2"
python3 tests/cpu_profile.py "$gateway" /tmp/gateway.prof
google-pprof --text "$gateway" /tmp/gateway.prof > /tmp/top.txt
head -15 /tmp/top.txt
google-pprof --collapsed "$gateway" /tmp/gateway.prof > "$output/cpu.folded"
test -s "$output/cpu.folded"
/opt/flamegraph/flamegraph.pl --title 'FlowGate CPU samples (gperftools)' --countname samples \
    "$output/cpu.folded" > "$output/cpu.svg"
git -C /opt/flamegraph rev-parse HEAD
