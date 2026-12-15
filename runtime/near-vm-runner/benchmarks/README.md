# Benchmark Wasmtime contract compilation

This Linux benchmark compares Wasmtime versions using nearcore's Wasm
preparation and compiler daemon engine settings. It never instantiates or runs
a contract and does not read or populate a node's contract cache.

## Input and build

Use a sealed `near-wasm-corpus` snapshot. The benchmark needs only `modules.tsv`
and the raw blobs it references, not the collector database or network access.
The manifest has four tab-separated columns (`sha256`, `byte_length`,
`relative_blob_path`, `cohort`), sorted by unique lowercase SHA-256. Blob paths
are relative to the corpus root. Each worker verifies length and hash before
preparation.

TODO(jakmeier): Document how to obtain or generate a sealed snapshot.

Build from the repository root:

```sh
runtime/near-vm-runner/benchmarks/run_corpus.sh --build
```

This embeds the nearcore commit (with a `-dirty` suffix for tracked changes)
and exact Wasmtime versions in the binary. Each JSONL run header records them
under `compiler_config.nearcore_revision` and `compiler_config.wasmtime_versions`.
These fields are null for binaries built directly with `cargo build`.

## Run with bubblewrap (recommended)

```sh
root=/path/to/near-wasm-corpus-data
snapshot=w2026-dec15-229128434-47c8c742146c  # Set to a snapshot under "$root/snapshots".
runner=runtime/near-vm-runner/benchmarks/run_corpus.sh

"$runner" --limit 100 "$root" "$snapshot" ./pilot-results 45 48
"$runner" --full      "$root" "$snapshot" ./full-results  45 48
```

`--limit N` uses the first N hashes in manifest order. `--full` uses the sealed
manifest unchanged.

Set `BENCH_PROTOCOL_VERSION` to override the binary's default protocol version,
or `BENCH_BIN` to use a different build.

Use a fresh output directory for a fresh measurement: existing
matching result files resume rather than rerunning completed modules.

The wrapper assumes a Linux host with bubblewrap and `/usr`-merged system
libraries. It disables network access and exposes a read-only corpus and a
**dedicated writable results directory**. Run as an unprivileged user. Do not
use your home directory, checkout, or a directory containing credentials as
the results directory.

## Run manually, without bubblewrap and helper script

```sh
target/release/bench-contracts-compilation manifest \
  --manifest "$root/snapshots/$snapshot/modules.tsv" \
  --corpus-root "$root" --results wasmtime-48.jsonl \
  --wasmtime 48 --protocol-version 89
```

Run this also with `--wasmtime 45 --results wasmtime-45.jsonl` for a baseline to
compare it against.

Afterwards, you may use the python script to create SVG plots comparing the results.

```sh
python3 runtime/near-vm-runner/benchmarks/compare_runs.py \
  wasmtime-45.jsonl wasmtime-48.jsonl
```

The comparison matches successful results by hash. It checks for incomplete
runs when the header records the manifest's module count; pass `--allow-partial`
to compare just the results recorded so far. Negative deltas mean the candidate
value was lower. The plots show every comparable module, plus
baseline and candidate max, 95th percentile, and median values. Deploy time
means preparation plus compilation wall time, not worker setup or an on-chain
deploy. The artifact percentage is relative to baseline artifact size, not to
baseline expansion over raw Wasm. Inspect non-success statuses separately:
rejects, timeouts, crashes, and infrastructure errors are not timing or size
samples. Re-running the comparison on the same JSONL files updates the SVGs
without recompiling contracts.
