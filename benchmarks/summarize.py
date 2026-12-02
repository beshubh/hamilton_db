#!/usr/bin/env python3
"""Turns a client.sh results directory into summary.md and summary.csv.

    python3 summarize.py RESULTS_DIR [SERVER_MONITOR_DIR]

With the directory `server.sh monitor` wrote, it also reports commits per log
sync for each run: the group-commit batch size.
"""

import csv
import json
import re
import sys
from pathlib import Path

OPS = ("READ", "UPDATE", "INSERT")


def ycsb_result(path):
    """The final JSON summary go-ycsb prints, keyed by operation."""
    for line in reversed(path.read_text(errors="replace").splitlines()):
        if line.startswith("[{"):
            return {row["Operation"]: row for row in json.loads(line)}
    return None


def pgbench_result(path):
    text = path.read_text(errors="replace")

    def num(pattern):
        m = re.search(pattern, text)
        return float(m.group(1)) if m else None

    return {
        "processed": num(r"transactions actually processed: (\d+)"),
        "failed": num(r"number of failed transactions: (\d+)"),
        "retried": num(r"number of transactions retried: (\d+)"),
        "retries": num(r"total number of retries: (\d+)"),
        "latency_ms": num(r"latency average = ([\d.]+) ms"),
        "tps": num(r"tps = ([\d.]+)"),
        "invariant": (re.search(r"invariant: sum\(balance\) = (\S+)", text) or [None, "?"])[1],
    }


def load_syncs(monitor_dir):
    """Per-second fdatasync counts from `server.sh monitor`, keyed by epoch."""
    if not monitor_dir:
        return None
    syncs = {}
    for row in csv.reader((Path(monitor_dir) / "fdatasync.csv").open()):
        if row and row[0].isdigit():
            syncs[int(row[0])] = syncs.get(int(row[0]), 0) + int(float(row[1] or 0))
    return syncs


def syncs_between(syncs, start, end):
    if syncs is None:
        return None
    # Skip the edge seconds, which the run only partly covers.
    return sum(syncs.get(t, 0) for t in range(start + 1, end))


def us(row, key):
    return f"{int(row[key]) / 1000:.2f}" if row else ""


def main():
    out = Path(sys.argv[1])
    syncs = load_syncs(sys.argv[2] if len(sys.argv) > 2 else None)
    runs = list(csv.reader((out / "manifest.tsv").open(), delimiter="\t"))

    flat = []
    md = [f"# {out.name}", "", "```", (out / "env.txt").read_text().strip(), "```", ""]

    ycsb_runs = [r for r in runs if r[0] == "ycsb"]
    by_suite = {}
    for kind, suite, threads, _, start, end, file in ycsb_runs:
        res = ycsb_result(out / file)
        if res is None:
            md.append(f"**{file}: no summary found (run killed?)**\n")
            continue
        total = res.get("TOTAL", {})
        writes = sum(int(res[o]["Count"]) for o in ("UPDATE", "INSERT") if o in res)
        errors = {k: int(v["Count"]) for k, v in res.items() if k.endswith("_ERROR")}
        n_syncs = syncs_between(syncs, int(start), int(end))
        row = {
            "suite": suite,
            "threads": int(threads),
            "ops_per_s": float(total.get("OPS", 0)),
            "seconds": float(total.get("Takes(s)", 0)),
            "errors": sum(errors.values()),
            "error_kinds": " ".join(f"{k}={v}" for k, v in errors.items()),
            "log_syncs": n_syncs,
            "commits_per_sync": round(writes / n_syncs, 2) if n_syncs else None,
        }
        for op in OPS:
            r = res.get(op)
            row[f"{op.lower()}_ops_per_s"] = float(r["OPS"]) if r else None
            for p, key in (("p50", "50th(us)"), ("p99", "99th(us)"), ("p999", "99.9th(us)")):
                row[f"{op.lower()}_{p}_ms"] = us(r, key)
        by_suite.setdefault(suite, []).append(row)
        flat.append(row)

    if by_suite:
        all_threads = sorted({r["threads"] for rows in by_suite.values() for r in rows})
        md += ["## Throughput (ops/s) by client threads", ""]
        md.append("| workload | " + " | ".join(str(t) for t in all_threads) + " |")
        md.append("|---|" + "---:|" * len(all_threads))
        for suite, rows in by_suite.items():
            cells = {r["threads"]: f"{r['ops_per_s']:,.0f}" for r in rows}
            md.append(f"| {suite} | " + " | ".join(cells.get(t, "") for t in all_threads) + " |")
        md.append("")

        for suite, rows in by_suite.items():
            ops = [o for o in OPS if any(r[f"{o.lower()}_ops_per_s"] for r in rows)]
            md += [f"## {suite}", "", "Latencies in ms (p50 / p99 / p99.9).", ""]
            head = ["threads", "ops/s"] + [o.lower() for o in ops] + ["errors"]
            if syncs is not None:
                head.append("commits/sync")
            md.append("| " + " | ".join(head) + " |")
            md.append("|" + "---:|" * len(head))
            for r in rows:
                cells = [str(r["threads"]), f"{r['ops_per_s']:,.0f}"]
                for o in ops:
                    o = o.lower()
                    cells.append(f"{r[o + '_p50_ms']} / {r[o + '_p99_ms']} / {r[o + '_p999_ms']}")
                cells.append(r["error_kinds"] or "0")
                if syncs is not None:
                    cells.append(str(r["commits_per_sync"] or ""))
                md.append("| " + " | ".join(cells) + " |")
            md.append("")

    conflict = [r for r in runs if r[0] == "pgbench"]
    if conflict:
        md += [
            "## Conflicting transfers (pgbench, transfer.sql)",
            "",
            "`hot` is how many accounts the transfers pick from: fewer means more conflicts.",
            "`failed` gave up after the max tries; `retried` hit at least one 40001 (including those that later failed).",
            "",
            "| hot | clients | commits/s | failed | retried | retries per commit | avg latency ms | sum(balance) |"
            + (" commits/sync |" if syncs is not None else ""),
            "|---:|---:|---:|---:|---:|---:|---:|---:|" + ("---:|" if syncs is not None else ""),
        ]
        for kind, suite, clients, hot, start, end, file in conflict:
            p = pgbench_result(out / file)
            done = p["processed"] or 0
            attempted = done + (p["failed"] or 0)
            n_syncs = syncs_between(syncs, int(start), int(end))
            row = {
                "suite": "conflict",
                "threads": int(clients),
                "hot": int(hot),
                "ops_per_s": p["tps"],
                "failed_pct": round(100 * (p["failed"] or 0) / attempted, 2) if attempted else None,
                "retried_pct": round(100 * (p["retried"] or 0) / attempted, 2) if attempted else None,
                "retries_per_commit": round((p["retries"] or 0) / done, 2) if done else None,
                "latency_ms": p["latency_ms"],
                "invariant": p["invariant"],
                "log_syncs": n_syncs,
                "commits_per_sync": round(done / n_syncs, 2) if n_syncs else None,
            }
            flat.append(row)
            md.append(
                f"| {hot} | {clients} | {p['tps'] or 0:,.0f} | {row['failed_pct']}% | {row['retried_pct']}% "
                f"| {row['retries_per_commit']} | {p['latency_ms']} | {p['invariant']} |"
                + (f" {row['commits_per_sync'] or ''} |" if syncs is not None else "")
            )
        md.append("")

    (out / "summary.md").write_text("\n".join(md))
    keys = list(dict.fromkeys(k for r in flat for k in r))
    with (out / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(flat)
    print((out / "summary.md").read_text())


if __name__ == "__main__":
    main()
