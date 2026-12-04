#!/usr/bin/env python3
"""Medians of run.sh's raw `go test` output, one row per client count and pooler.

    ./summarize.py results-*.txt

Resident memory is the exception: it is taken from the first pass only. A
process keeps what it grew to, so in later passes the one-client row would
report the memory of the three-thousand-client row before it. The sweep runs
in ascending order, so the first pass reports each pooler's peak so far.
"""
import re
import statistics
import sys
from collections import defaultdict

LINE = re.compile(r"^BenchmarkThroughput/clients=(\d+)/(\S+?)-\d+\s+\d+\s+(.*)$")
METRICS = [
    ("queries/s", "q/s", "{:,.0f}"),
    ("p50-µs", "p50 µs", "{:,.0f}"),
    ("p99-µs", "p99 µs", "{:,.0f}"),
    ("proxy-cpu-µs/query", "CPU µs/q", "{:.1f}"),
    ("proxy-rss-MiB", "RSS MiB, 1st pass", "{:.1f}"),
]


def main(paths):
    samples = defaultdict(lambda: defaultdict(list))
    order = []
    for path in paths:
        with open(path) as f:
            for line in f:
                m = LINE.match(line.strip())
                if not m:
                    continue
                key = (int(m.group(1)), m.group(2))
                if key not in samples:
                    order.append(key)
                fields = m.group(3).split()
                for value, unit in zip(fields[::2], fields[1::2]):
                    samples[key][unit].append(float(value))

    print("| clients | pooler | " + " | ".join(h for _, h, _ in METRICS) + " | passes |")
    print("| ---: | :--- | " + " | ".join("---:" for _ in METRICS) + " | ---: |")
    for key in sorted(order, key=lambda k: (k[0], order.index(k))):
        cells = []
        for unit, _, fmt in METRICS:
            values = samples[key].get(unit)
            if values and unit == "proxy-rss-MiB":
                values = values[:1]
            cells.append(fmt.format(statistics.median(values)) if values else "")
        passes = len(samples[key]["queries/s"])
        print(f"| {key[0]} | {key[1]} | " + " | ".join(cells) + f" | {passes} |")


if __name__ == "__main__":
    main(sys.argv[1:])
