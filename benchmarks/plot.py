# /// script
# dependencies = ["matplotlib"]
# ///
"""Plots one or more client.sh results directories as throughput.png and
latency.png (and conflict.png when the conflict suite ran).

    uv run plot.py RESULTS_DIR [RESULTS_DIR...]

Several directories (say Hamilton and Postgres) go on the same axes.
"""

import csv
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SUITES = ["read_only", "read_heavy", "write_heavy", "update_only", "insert_only"]
P99 = {"read_only": "read", "read_heavy": "read", "write_heavy": "update",
       "update_only": "update", "insert_only": "insert"}


def rows(path):
    with (path / "summary.csv").open() as f:
        return list(csv.DictReader(f))


def num(v):
    return float(v) if v not in ("", None) else None


def main():
    dirs = [Path(d) for d in sys.argv[1:]]
    if not dirs:
        sys.exit(__doc__)
    runs = {d.name: rows(d) for d in dirs}
    out = dirs[0] if len(dirs) == 1 else Path(".")
    suites = [s for s in SUITES if any(r["suite"] == s for rs in runs.values() for r in rs)]

    for name, ylabel, value in [
        ("throughput", "ops/s", lambda r, s: num(r["ops_per_s"])),
        ("latency", "p99 latency (ms)", lambda r, s: num(r[f"{P99[s]}_p99_ms"])),
    ]:
        fig, axes = plt.subplots(1, len(suites), figsize=(4.5 * len(suites), 4), squeeze=False)
        for ax, s in zip(axes[0], suites):
            for label, rs in runs.items():
                pts = sorted((int(r["threads"]), value(r, s)) for r in rs if r["suite"] == s)
                pts = [(t, v) for t, v in pts if v is not None]
                if pts:
                    ax.plot(*zip(*pts), marker="o", label=label)
            ax.set_xscale("log", base=2)
            threads = sorted({int(r["threads"]) for rs in runs.values() for r in rs if r["suite"] == s})
            ax.set_xticks(threads, [str(t) for t in threads])
            ax.minorticks_off()
            ax.set_title(s if name == "throughput" else f"{s} ({P99[s]} p99)")
            ax.set_xlabel("client threads")
            ax.set_ylabel(ylabel)
            ax.grid(alpha=0.3)
            ax.set_ylim(bottom=0)
        axes[0][0].legend()
        fig.tight_layout()
        fig.savefig(out / f"{name}.png", dpi=120)
        print(out / f"{name}.png")

    if any(r["suite"] == "conflict" for rs in runs.values() for r in rs):
        fig, (a, b) = plt.subplots(1, 2, figsize=(10, 4))
        for label, rs in runs.items():
            pts = sorted((int(r["hot"]), num(r["ops_per_s"]), num(r["failed_pct"]))
                         for r in rs if r["suite"] == "conflict")
            if pts:
                hot, tps, failed = zip(*pts)
                a.plot(hot, tps, marker="o", label=label)
                b.plot(hot, failed, marker="o", label=label)
        for ax, title in ((a, "committed transfers/s"), (b, "failed after retries (%)")):
            ax.set_xscale("log")
            ax.set_xlabel("hot accounts (fewer = more conflicts)")
            ax.set_title(title)
            ax.grid(alpha=0.3)
            ax.set_ylim(bottom=0)
        a.legend()
        fig.tight_layout()
        fig.savefig(out / "conflict.png", dpi=120)
        print(out / "conflict.png")


if __name__ == "__main__":
    main()
