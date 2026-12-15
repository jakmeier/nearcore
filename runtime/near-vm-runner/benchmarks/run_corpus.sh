#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
repo=$(cd -- "$script_dir/../../.." && pwd -P)

usage() {
    echo "Usage: $0 --build"
    echo "       $0 (--full | --limit N) CORPUS_ROOT SNAPSHOT OUTPUT_DIR WASMTIME_VERSION [WASMTIME_VERSION ...]"
}

count=
case "${1:-}" in
    --build)
        cd -- "$repo"
        # Embed provenance now, not from a possibly different checkout at run time.
        NEAR_BENCH_REVISION=$(git describe --always --abbrev=40 --dirty --match '')
        NEAR_BENCH_WASMTIME_VERSIONS=$(cargo tree --locked -p near-vm-runner \
            --features bench_contracts_compilation --edges normal --depth 1 --prefix none \
            | awk '$1 == "wasmtime" { print substr($2, 2) }' | sort -u | paste -sd,)
        [[ -n "$NEAR_BENCH_WASMTIME_VERSIONS" ]] || { echo 'No Wasmtime dependencies found' >&2; exit 1; }
        export NEAR_BENCH_REVISION NEAR_BENCH_WASMTIME_VERSIONS
        exec cargo build --locked --release -p near-vm-runner \
            --features bench_contracts_compilation --bin bench-contracts-compilation
        ;;
    --full) shift ;;
    --limit)
        count=${2:-}
        if [[ ! "$count" =~ ^[1-9][0-9]*$ ]]; then
            echo '--limit requires a positive integer' >&2
            exit 2
        fi
        shift 2
        ;;
    --help|-h) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
esac
if [[ $# -lt 4 ]]; then
    usage >&2
    exit 2
fi

root=$(realpath -e -- "$1")
snapshot=$2
output_dir=$3
shift 3
versions=("$@")
if [[ -z "$snapshot" || "$snapshot" == */* || "$snapshot" == . || "$snapshot" == .. ]]; then
    echo 'SNAPSHOT must be a directory name under CORPUS_ROOT/snapshots' >&2
    exit 2
fi
declare -A seen_versions=()
for version in "${versions[@]}"; do
    if [[ ! "$version" =~ ^[1-9][0-9]*$ ]]; then
        echo "Invalid Wasmtime major version: $version" >&2
        exit 2
    fi
    if [[ -n "${seen_versions[$version]:-}" ]]; then
        echo "Duplicate Wasmtime version: $version" >&2
        exit 2
    fi
    seen_versions[$version]=1
done

bench=$(realpath -m -- "${BENCH_BIN:-$repo/target/release/bench-contracts-compilation}")
if [[ ! -f "$bench" || ! -x "$bench" ]]; then
    echo "Benchmark binary not found: $bench (see benchmarks/README.md for the build command)" >&2
    exit 1
fi

manifest="snapshots/$snapshot/modules.tsv"
if [[ ! -f "$root/$manifest" ]]; then
    echo "Manifest not found: $root/$manifest" >&2
    exit 1
fi
sandbox_manifest="/corpus/$manifest"
manifest_mount=()
run_label=full
selection='full snapshot'
if [[ -n "$count" ]]; then
    pilot=$(mktemp)
    trap 'rm -f -- "$pilot"' EXIT
    # Keep the header and the first N hashes in manifest order.
    awk -v count="$count" 'NR > count + 1 { exit } { print }' "$root/$manifest" > "$pilot"
    picked=$(awk 'END { print (NR > 0 ? NR - 1 : 0) }' "$pilot")
    if [[ "$picked" != "$count" ]]; then
        echo "Requested $count modules, but $root/$manifest has only $picked" >&2
        exit 2
    fi
    sandbox_manifest=/pilot.tsv
    manifest_mount=(--ro-bind "$pilot" "$sandbox_manifest")
    run_label="pilot-$count"
    selection="$count modules"
fi

mkdir -p -- "$output_dir"
out=$(realpath -e -- "$output_dir")
protocol_version=${BENCH_PROTOCOL_VERSION:-}
protocol_args=()
if [[ -n "$protocol_version" ]]; then
    protocol_args=(--protocol-version "$protocol_version")
fi
results=()
for version in "${versions[@]}"; do
    result="$snapshot-$run_label-wasmtime-$version.jsonl"
    echo "Wasmtime $version: $selection -> $out/$result" >&2
    time bwrap --unshare-all --die-with-parent --new-session --clearenv \
        --ro-bind /usr /usr --symlink usr/lib /lib --symlink usr/lib64 /lib64 \
        --proc /proc --dev /dev --tmpfs /tmp \
        --ro-bind "$bench" /bench "${manifest_mount[@]}" \
        --ro-bind "$root" /corpus --bind "$out" /out \
        /bench manifest --manifest "$sandbox_manifest" --corpus-root /corpus \
        --results "/out/$result" --wasmtime "$version" "${protocol_args[@]}" \
        --threads 6 --timeout-secs 60 --memory-limit-mib 1024
    results+=("$out/$result")
done

for ((i = 1; i < ${#results[@]}; i++)); do
    echo "Wasmtime ${versions[i]} vs baseline ${versions[0]}:" >&2
    python3 "$script_dir/compare_runs.py" "${results[0]}" "${results[i]}"
done
