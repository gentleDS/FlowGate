#!/bin/sh
# Run inside the profiling image after building a gateway with frame pointers.
set -eu
gateway="$1"
output="$2"
mkdir -p "$output"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
backend=${FG_PROFILER:-auto}
case "$backend" in
    auto|perf)
        if perf stat -e cpu-clock:u -- true > /dev/null 2>"$work/probe"; then
            backend=perf
        elif [ "$backend" = perf ]; then
            cat "$work/probe" >&2
            exit 1
        else
            echo 'perf unavailable for this process, selecting gperftools' >&2
            backend=gperftools
        fi ;;
    gperftools) ;;
    *) echo 'FG_PROFILER must be auto, perf or gperftools' >&2; exit 2 ;;
esac

if [ "$backend" = perf ]; then
    python3 tests/cpu_profile.py "$gateway" "$work/perf.data" --perf
    perf script -i "$work/perf.data" > "$work/stacks"
    /opt/flamegraph/stackcollapse-perf.pl "$work/stacks" > "$work/cpu.folded"
else
    python3 tests/cpu_profile.py "$gateway" "$work/gateway.prof"
    google-pprof --text "$gateway" "$work/gateway.prof" > "$work/top.txt"
    head -15 "$work/top.txt"
    google-pprof --collapsed "$gateway" "$work/gateway.prof" > "$work/cpu.folded"
fi

test -s "$work/cpu.folded"
/opt/flamegraph/flamegraph.pl --title "FlowGate CPU samples ($backend)" --countname samples \
    "$work/cpu.folded" > "$work/cpu.svg"
test -s "$work/cpu.svg"
cp "$work/cpu.folded" "$work/cpu.svg" "$output/"
printf '%s\n' "$backend" > "$output/profiler.txt"
git -C /opt/flamegraph rev-parse HEAD
