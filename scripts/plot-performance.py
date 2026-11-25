#!/usr/bin/env python3
"""Summarize the three README experiment runs and render the performance plot."""

import argparse
from collections import defaultdict
import csv
import io
import math
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt

REPS = (1, 2, 3)
GROUPS = ("moving", "unaffected")
PHASES = ("baseline", "add")
OPS = ("SET", "GET")
PATHS = ("direct", "routed")


def nearest_rank(sorted_values, percentile):
    return sorted_values[math.ceil(percentile * len(sorted_values)) - 1]


def latency(root):
    results = defaultdict(list)
    for rep in REPS:
        path = root / f"latency-{rep}" / "requests.csv"
        samples = defaultdict(list)
        windows = {}
        late = defaultdict(int)
        with path.open(newline="") as source:
            for row in csv.DictReader(source):
                phase, group = row["phase"], row["group"]
                start, end, width = (int(row[k]) for k in ("start_ns", "end_ns", "window_ns"))
                if (phase not in PHASES or group not in GROUPS or not 0 <= start < width
                        or end < start or width != windows.setdefault(phase, width)):
                    raise ValueError(f"{path}: invalid sample window: {row}")
                samples[phase, group].append((end - start) / 1e6)
                late[phase, group] += end >= width
        for phase in PHASES:
            for group in GROUPS:
                values = sorted(samples[phase, group])
                if not values:
                    raise ValueError(f"{path}: no samples for {phase}/{group}")
                p50, p99 = (nearest_rank(values, p) for p in (0.50, 0.99))
                results[phase, group, "p50"].append(p50)
                results[phase, group, "p99"].append(p99)
                print(f"run {rep} {phase:8} {group:10} {windows[phase] / 1e6:8.3f} ms"
                      f" n={len(values):5} p50={p50:.3f} p99={p99:.3f} max={values[-1]:.3f}"
                      f" ms; >=10 ms={sum(v >= 10 for v in values)}, late={late[phase, group]}")
    return results


def throughput(root):
    results = defaultdict(list)
    for rep in REPS:
        for op in OPS:
            rates = []
            for mode in PATHS:
                path = root / "throughput" / f"{rep}-{mode}-{op}.csv"
                with path.open(newline="") as source:
                    row, = csv.DictReader(source)
                command = f"{op} bench-key" + (" " + "v" * 1024 if op == "SET" else "")
                rate = float(row["rps"])
                if row["test"] != command or not math.isfinite(rate) or rate <= 0:
                    raise ValueError(f"{path}: unexpected command or rate")
                rates.append(rate)
                results[mode, op].append(rate / 1000)
            print(f"run {rep} {op}: direct={rates[0]:.0f}, routed={rates[1]:.0f} ops/s"
                  f"; loss={100 * (1 - rates[1] / rates[0]):.1f}%")
    return results


def bars(ax, labels, series):
    for offset, (name, color, values) in zip((-0.18, 0.18), series):
        center = [median(v) for v in values]
        error = [[m - min(v) for m, v in zip(center, values)],
                 [max(v) - m for m, v in zip(center, values)]]
        ax.bar([i + offset for i in range(len(labels))], center, width=0.34,
               yerr=error, capsize=3, label=name, color=color)
    ax.set_xticks(range(len(labels)), labels)
    ax.legend(loc="upper left", frameon=False)
    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)


def render(output, latencies, rates):
    blue, orange = "#0072B2", "#D55E00"
    plt.rcParams.update({"svg.hashsalt": "keyshift", "svg.fonttype": "none", "font.size": 10})
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(9, 3.4), layout="constrained")
    labels = ["Moving\np50", "Moving\np99", "Unaffected\np50", "Unaffected\np99"]
    bars(ax, labels, [
        (name, color, [latencies[phase, group, pct] for group in GROUPS for pct in ("p50", "p99")])
        for phase, name, color in zip(PHASES, ("No change", "During add"), (blue, orange))
    ])
    ax.set(title="Live join: client GET latency", ylabel="Milliseconds")
    bars(bx, OPS, [
        (name, color, [rates[mode, op] for op in OPS])
        for mode, name, color in zip(PATHS, ("Direct Micro-Redis", "Via Keyshift router"), (blue, orange))
    ])
    bx.set(title="One-node throughput", ylabel="Thousands of ops/s")
    bx.margins(y=0.30)
    svg = io.StringIO()
    fig.savefig(svg, format="svg", metadata={"Date": None})
    output.write_text("\n".join(line.rstrip() for line in svg.getvalue().splitlines()) + "\n",
                      encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("plot", type=Path)
    args = parser.parse_args()
    render(args.plot, latency(args.results), throughput(args.results))


if __name__ == "__main__":
    main()
