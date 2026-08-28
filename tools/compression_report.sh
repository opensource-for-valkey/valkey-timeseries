#!/usr/bin/env bash

# Builds and runs the `compression_report` binary, which writes an
# encoding x workload x timestamp-model x chunk-size compression matrix to
# target/bench-reports/.
#
#   tools/compression_report.sh                    # write the report
#   tools/compression_report.sh --check            # fail if ratios regressed >5%
#   tools/compression_report.sh --save-baseline    # write, then record as baseline
#   tools/compression_report.sh --baseline p.csv --check
#   tools/compression_report.sh --by-workload      # extra pivot: rows workload/ts_model,
#                                                  # columns encoding, cells = ratio
#   tools/compression_report.sh --by-workload samples-per-chunk   # or bytes-per-sample
#   tools/compression_report.sh --summary          # bytes/sample, ratio and samples/chunk
#                                                  # per encoding x chunk size, on stdout
#   tools/compression_report.sh --chunk-sizes 1k,4k,8k,16k        # sweep these budgets
#
# The `test-utils` feature exposes src/tests (data generators, chunk helpers) to
# the binary; `enable-system-alloc` is required by every target that links the
# crate's global allocator outside a running Valkey.

set -euo pipefail

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$REPO_ROOT"

FEATURES="enable-system-alloc,test-utils"
CSV="target/bench-reports/compression.csv"
MD="target/bench-reports/compression.md"
BASELINE="benches/baselines/compression_baseline.csv"
CHECK=false
SAVE_BASELINE=false
BY_WORKLOAD=""
SUMMARY=false
CHUNK_SIZES=""

usage() {
    sed -n '3,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
    case "$1" in
        --check)
            CHECK=true
            ;;
        --save-baseline)
            SAVE_BASELINE=true
            ;;
        --summary)
            SUMMARY=true
            ;;
        --chunk-sizes)
            if [ $# -lt 2 ]; then
                echo "error: --chunk-sizes requires a comma-separated list, e.g. 1k,4k,8k,16k" >&2
                exit 1
            fi
            CHUNK_SIZES="$2"
            shift
            ;;
        --baseline)
            if [ $# -lt 2 ]; then
                echo "error: --baseline requires a path" >&2
                exit 1
            fi
            BASELINE="$2"
            shift
            ;;
        --by-workload)
            # Optional metric argument; the binary defaults to `ratio`.
            if [ $# -ge 2 ] && [ "${2#--}" = "$2" ]; then
                BY_WORKLOAD="$2"
                shift
            else
                BY_WORKLOAD="ratio"
            fi
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown option '$1'" >&2
            usage >&2
            exit 1
            ;;
    esac
    shift
done

if [ "$CHECK" = true ] && [ "$SAVE_BASELINE" = true ]; then
    echo "error: --check and --save-baseline are mutually exclusive" >&2
    exit 1
fi

REPORT_ARGS=(--baseline "$BASELINE")
if [ "$CHECK" = true ]; then
    if [ ! -f "$BASELINE" ]; then
        echo "error: --check needs a baseline; '$BASELINE' does not exist." >&2
        echo "       Generate one first with: $0 --save-baseline" >&2
        exit 2
    fi
    REPORT_ARGS+=(--check)
fi
if [ -n "$BY_WORKLOAD" ]; then
    REPORT_ARGS+=(--by-workload "$BY_WORKLOAD")
fi
# The binary names its output files after the canonical metric id, not the alias
# that was typed, so resolve aliases here too or the paths echoed below are wrong.
case "$BY_WORKLOAD" in
    capacity|len|spc) BY_WORKLOAD_ID="samples-per-chunk" ;;
    bps) BY_WORKLOAD_ID="bytes-per-sample" ;;
    *) BY_WORKLOAD_ID="$BY_WORKLOAD" ;;
esac
if [ "$SUMMARY" = true ]; then
    REPORT_ARGS+=(--summary)
fi
if [ -n "$CHUNK_SIZES" ]; then
    REPORT_ARGS+=(--chunk-sizes "$CHUNK_SIZES")
fi

echo "Running compression report (release, features: $FEATURES)..."
cargo run --release --features "$FEATURES" --bin compression_report -- "${REPORT_ARGS[@]}"

if [ "$SAVE_BASELINE" = true ]; then
    mkdir -p "$(dirname "$BASELINE")"
    cp "$CSV" "$BASELINE"
    echo "Baseline saved to $BASELINE"
fi

echo "Report: $REPO_ROOT/$CSV"
echo "        $REPO_ROOT/$MD"
if [ "$SUMMARY" = true ]; then
    echo "        $REPO_ROOT/target/bench-reports/compression_summary.csv"
    echo "        $REPO_ROOT/target/bench-reports/compression_summary.md"
fi
if [ -n "$BY_WORKLOAD" ]; then
    echo "        $REPO_ROOT/target/bench-reports/compression_by_workload_$BY_WORKLOAD_ID.csv"
    echo "        $REPO_ROOT/target/bench-reports/compression_by_workload_$BY_WORKLOAD_ID.md"
fi
