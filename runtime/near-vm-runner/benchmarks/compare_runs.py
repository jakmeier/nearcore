#!/usr/bin/env python3
"""Compare two bench-contracts-compilation manifest runs."""

import argparse
import json
import statistics
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path


def read_run(path):
    with path.open(encoding="utf-8") as stream:
        header = json.loads(stream.readline())
        if (not isinstance(header, dict) or header.get("type") != "run" or
                header.get("schema_version") != 1 or
                not header.get("manifest_sha256")):
            raise ValueError(f"{path}: expected a schema v1 run header")
        modules = {}
        for number, line in enumerate(stream, 2):
            row = json.loads(line)
            if (not isinstance(row, dict) or row.get("type") != "module" or
                    not isinstance(row.get("sha256"), str)):
                raise ValueError(f"{path}:{number}: expected a module result")
            sha256 = row["sha256"]
            if sha256 in modules:
                raise ValueError(f"{path}:{number}: duplicate module {sha256}")
            modules[sha256] = row
    return header, modules


def metric_delta(before, after):
    if before is None or after is None:
        return None
    return after - before


def stage_wall_ns(row, stage):
    return (row.get(stage) or {}).get("wall_ns")


def deploy_wall_ns(row):
    prepare = stage_wall_ns(row, "prepare")
    compile_time = stage_wall_ns(row, "compile")
    if prepare is None or compile_time is None:
        return None
    return prepare + compile_time


def artifact_expansion(row):
    return metric_delta(row.get("raw_bytes"), row.get("artifact_bytes"))


def summary_values(deltas, baseline_total, unit, scale):
    if not deltas:
        return "N/A", "N/A", "N/A"
    worst = max(deltas)
    worst_formatted = f"{worst:+,d}" if scale == 1 else f"{worst / scale:+,.3f}"
    average = statistics.mean(deltas) / scale
    median = statistics.median(deltas) / scale
    relative = (f"{sum(deltas) / baseline_total:+.2%}"
                if baseline_total else "relative N/A")
    return (f"{worst_formatted} {unit}", f"{average:+,.3f} {unit} ({relative})",
            f"{median:+,.3f} {unit}")


def absolute_values(values, unit, scale):
    if not values:
        return "N/A", "N/A", "N/A"
    p95 = (statistics.quantiles(values, n=100, method="inclusive")[94]
           if len(values) > 1 else values[0])
    return tuple(
        f"{value / scale:,.3f} {unit}" for value in (max(values), p95,
                                                     statistics.median(values)))


def write_plot(path, label, unit, scale, points, summary, absolute_rows):
    width, height = 960, 656
    left, right, top, bottom = 130, 940, 80, 414
    svg = ET.Element(
        "svg", {
            "xmlns": "http://www.w3.org/2000/svg",
            "viewBox": f"0 0 {width} {height}",
            "width": str(width),
            "height": str(height),
            "role": "img",
        })

    def draw(tag, text=None, **attrs):
        element = ET.SubElement(
            svg, tag, {
                key.rstrip("_").replace("_", "-"): str(value)
                for key, value in attrs.items()
            })
        element.text = text
        return element

    draw("title", f"{label}: candidate minus baseline")
    draw(
        "style", """
        text { fill: #172033; font: 13px sans-serif; }
        .heading { font-size: 20px; font-weight: bold; }
        .table-heading { font-weight: bold; }
        .grid { stroke: #e1e6ed; }
        .axis { stroke: #606b7c; }
        .zero { stroke: #606b7c; stroke-dasharray: 5 4; }
        .module { fill: #1261a0; fill-opacity: .7; }
    """)
    draw("rect", width=width, height=height, fill="white")
    draw("text", label, x=left, y=31, class_="heading")
    draw("text",
         f"Candidate minus baseline ({unit}, n={len(points):,})",
         x=left,
         y=55)
    draw("text",
         "Module rank (sorted by delta)",
         x=(left + right) / 2,
         y=465,
         text_anchor="middle")
    if not points:
        draw("text",
             "No comparable measurements",
             x=(left + right) / 2,
             y=(top + bottom) / 2,
             text_anchor="middle")
    else:
        points = sorted(points)
        low, high = points[0][0], points[-1][0]
        if low == high:
            padding = max(1, abs(low) * 0.05)
            low, high = low - padding, high + padding

        def y(delta):
            return bottom - (delta - low) / (high - low) * (bottom - top)

        def x(rank):
            return left + (rank - 0.5) / len(points) * (right - left)

        for i in range(5):
            delta = low + (high - low) * i / 4
            position = y(delta)
            draw("line",
                 x1=left,
                 y1=position,
                 x2=right,
                 y2=position,
                 class_="grid")
            draw("text",
                 f"{delta / scale:,.8g}",
                 x=left - 8,
                 y=position + 4,
                 text_anchor="end")
        if low <= 0 <= high:
            draw("line", x1=left, y1=y(0), x2=right, y2=y(0), class_="zero")
        draw("line", x1=left, y1=top, x2=left, y2=bottom, class_="axis")
        draw("line", x1=left, y1=bottom, x2=right, y2=bottom, class_="axis")
        for rank in sorted({1, (len(points) + 1) // 2, len(points)}):
            draw("text",
                 f"{rank:,}",
                 x=x(rank),
                 y=bottom + 23,
                 text_anchor="middle")

        radius = 1.5 if len(points) > 500 else 2.8
        for rank, (delta, sha256) in enumerate(points, 1):
            dot = draw("circle",
                       cx=f"{x(rank):.3f}",
                       cy=f"{y(delta):.3f}",
                       r=radius,
                       class_="module")
            value = f"{delta:+,d}" if scale == 1 else f"{delta / scale:+,.6f}"
            ET.SubElement(dot, "title").text = f"{sha256}: {value} {unit}"

    def table(start_y, header, rows):
        row_height = 28
        column_width = (right - left) / len(header)
        end_y = start_y + (len(rows) + 1) * row_height
        draw("rect",
             x=left,
             y=start_y,
             width=right - left,
             height=row_height,
             fill="#edf2f7")
        draw("rect",
             x=left,
             y=start_y,
             width=right - left,
             height=end_y - start_y,
             fill="none",
             class_="grid")
        for i in range(1, len(header)):
            edge = left + i * column_width
            draw("line", x1=edge, y1=start_y, x2=edge, y2=end_y, class_="grid")
        for i, row in enumerate((header, *rows)):
            if i:
                edge = start_y + i * row_height
                draw("line", x1=left, y1=edge, x2=right, y2=edge, class_="grid")
            for j, value in enumerate(row):
                draw("text",
                     value,
                     x=left + (j + 0.5) * column_width,
                     y=start_y + i * row_height + 18,
                     text_anchor="middle",
                     class_="table-heading" if i == 0 else "table-value")

    table(482, ("Delta", "Worst", "Average", "Median"),
          [("Candidate − baseline", *summary)])
    table(552, ("Measured values", "Max", "95th percentile", "Median"),
          absolute_rows)

    ET.ElementTree(svg).write(path, encoding="utf-8", xml_declaration=True)


def warn_on_config_differences(baseline, candidate):
    # Engine version, executable and build provenance are expected to differ.
    keys = ("vm_config_hash", "compiler_thread_stack_bytes", "timeout_secs",
            "target_arch", "target_os", "cpu_model", "cpu_flags",
            "cpus_allowed")
    before = baseline.get("compiler_config", {})
    after = candidate.get("compiler_config", {})
    different = [key for key in keys if before.get(key) != after.get(key)]
    for key in ("protocol_version", "threads", "memory_limit_mib"):
        if before.get("compiler", {}).get(key) != after.get("compiler",
                                                            {}).get(key):
            different.append(key)
    if different:
        print(f"Warning: runs differ in {', '.join(different)}.",
              file=sys.stderr)


def compare(baseline_path,
            candidate_path,
            plot_dir=None,
            *,
            allow_partial=False):
    baseline_header, baseline = read_run(baseline_path)
    candidate_header, candidate = read_run(candidate_path)
    if baseline_header["manifest_sha256"] != candidate_header[
            "manifest_sha256"]:
        raise ValueError("the runs use different manifests")
    expected_counts = {
        header["module_count"]
        for header in (baseline_header, candidate_header)
        if "module_count" in header
    }
    if not expected_counts:
        print(
            "Warning: legacy headers lack a module count; cannot verify run completeness.",
            file=sys.stderr)
    else:
        if len(expected_counts) != 1:
            raise ValueError("the runs disagree on the manifest's module count")
        expected = expected_counts.pop()
        if max(len(baseline), len(candidate)) > expected:
            raise ValueError(
                f"too many results for a {expected}-module manifest")
        if len(baseline) != expected or len(candidate) != expected:
            message = (f"incomplete runs: baseline {len(baseline)}/{expected}, "
                       f"candidate {len(candidate)}/{expected}")
            if not allow_partial:
                raise ValueError(
                    f"{message} (use --allow-partial to compare recorded results)"
                )
            print(f"Warning: {message}.", file=sys.stderr)
    warn_on_config_differences(baseline_header, candidate_header)

    metrics = [
        ("prepare-time", "Preparation time (wall)",
         lambda row: stage_wall_ns(row, "prepare"), "ms", 1_000_000),
        ("compile-time", "Compilation time (wall)",
         lambda row: stage_wall_ns(row, "compile"), "ms", 1_000_000),
        ("deploy-time", "Deploy time (prepare + compile wall)", deploy_wall_ns,
         "ms", 1_000_000),
        ("compiler-memory", "Compiler memory (peak RSS)",
         lambda row: row.get("compiler_peak_rss_bytes"), "B", 1),
        ("artifact-expansion", "Artifact expansion (artifact minus raw Wasm)",
         artifact_expansion, "B", 1),
    ]
    samples = [[] for _ in metrics]
    paired = baseline.keys() & candidate.keys()
    skipped_statuses = Counter()
    for sha256 in paired:
        before, after = baseline[sha256], candidate[sha256]
        if before["raw_bytes"] != after["raw_bytes"]:
            raise ValueError(f"mismatched raw Wasm size for {sha256}")
        statuses = before["status"], after["status"]
        if statuses != ("ok", "ok"):
            skipped_statuses[statuses] += 1
            continue
        for (_, _, measure, _, _), sample in zip(metrics, samples):
            baseline_value, candidate_value = measure(before), measure(after)
            if baseline_value is not None and candidate_value is not None:
                sample.append((sha256, baseline_value, candidate_value))

    baseline_only = len(baseline) - len(paired)
    candidate_only = len(candidate) - len(paired)
    if baseline_only or candidate_only:
        print(
            f"Skipped unpaired results: {baseline_only} baseline-only, "
            f"{candidate_only} candidate-only.",
            file=sys.stderr)
    for (before_status,
         after_status), count in sorted(skipped_statuses.items()):
        print(
            f"Skipped {count} pairs: baseline {before_status} -> candidate {after_status}.",
            file=sys.stderr)
    plot_dir = candidate_path.parent if plot_dir is None else plot_dir
    plot_dir.mkdir(parents=True, exist_ok=True)
    for (name, label, _, unit, scale), sample in zip(metrics, samples):
        changes = [(after - before, sha256) for sha256, before, after in sample]
        # For the expansion percentage, use baseline artifact size rather than
        # the (possibly zero or negative) size expansion.
        total = sum(baseline[sha256]["artifact_bytes"] if name ==
                    "artifact-expansion" else before
                    for sha256, before, _ in sample)
        summary = summary_values([delta for delta, _ in changes], total, unit,
                                 scale)
        worst, average, median = summary
        print(
            f"{label}: worst {worst}, average {average}, median {median} (n={len(changes)})"
        )
        absolute_rows = [
            ("Baseline", *absolute_values([before for _, before, _ in sample],
                                          unit, scale)),
            ("Candidate",
             *absolute_values([after for _, _, after in sample], unit, scale)),
        ]
        write_plot(plot_dir / f"{candidate_path.stem}.{name}.svg", label, unit,
                   scale, changes, summary, absolute_rows)


def main():
    parser = argparse.ArgumentParser(
        description=
        "Summarize candidate-minus-baseline changes for matching successful modules."
    )
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument(
        "--plot-dir",
        type=Path,
        help="SVG output directory (default: next to candidate JSONL)")
    parser.add_argument("--allow-partial",
                        action="store_true",
                        help="Compare unfinished runs")
    args = parser.parse_args()
    try:
        compare(args.baseline,
                args.candidate,
                args.plot_dir,
                allow_partial=args.allow_partial)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
