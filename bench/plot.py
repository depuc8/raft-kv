#!/usr/bin/env python3
"""Render bench/results/*.csv as static SVG charts (no dependencies).

    python3 bench/plot.py            # writes bench/charts/*.svg
"""
import csv
import math
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(ROOT, "results")
OUT = os.path.join(ROOT, "charts")

# Reference categorical palette, fixed order (slot 1 blue, slot 2 orange).
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
TEXT, TEXT2, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
FONT = "font-family='-apple-system,Segoe UI,Helvetica,Arial,sans-serif'"

W, H = 640, 340
ML, MR, MT, MB = 64, 20, 56, 48


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def nice_max(v):
    if v <= 0:
        return 1
    e = 10 ** math.floor(math.log10(v))
    for m in (1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10):
        if m * e >= v:
            return m * e
    return 10 * e


def fmt(v):
    if v == 0:
        return "0"
    if v >= 1000:
        return f"{v/1000:.1f}k".replace(".0k", "k")
    if v >= 10:
        return f"{v:.0f}"
    return f"{v:.1f}"


def frame(title, subtitle, ylabel, ymax):
    s = [f"<svg xmlns='http://www.w3.org/2000/svg' width='{W}' height='{H}' viewBox='0 0 {W} {H}' {FONT}>",
         f"<rect width='{W}' height='{H}' fill='{SURFACE}'/>",
         f"<text x='{ML}' y='22' font-size='15' font-weight='600' fill='{TEXT}'>{esc(title)}</text>",
         f"<text x='{ML}' y='40' font-size='12' fill='{TEXT2}'>{esc(subtitle)}</text>"]
    ph = H - MT - MB
    for i in range(5):
        v = ymax * i / 4
        y = MT + ph - ph * i / 4
        s.append(f"<line x1='{ML}' x2='{W-MR}' y1='{y:.1f}' y2='{y:.1f}' stroke='{GRID}' stroke-width='1'/>")
        s.append(f"<text x='{ML-8}' y='{y+4:.1f}' font-size='11' fill='{TEXT2}' text-anchor='end'>{fmt(v)}</text>")
    s.append(f"<text transform='translate(14,{MT+ph/2}) rotate(-90)' font-size='11' fill='{TEXT2}' "
             f"text-anchor='middle'>{esc(ylabel)}</text>")
    return s


def legend(s, names):
    x = W - MR
    items = []
    for i, n in reversed(list(enumerate(names))):
        w = 7 * len(n) + 24
        x -= w
        items.append(f"<rect x='{x}' y='14' width='10' height='10' rx='2' fill='{SERIES[i]}'/>"
                     f"<text x='{x+15}' y='23' font-size='12' fill='{TEXT}'>{esc(n)}</text>")
    s.extend(items)


def bar_chart(path, title, subtitle, ylabel, groups, series, values, label_fmt=fmt):
    """values[(group, series)] -> number; grouped vertical bars, 2px gaps, rounded tops."""
    ymax = nice_max(max(values.values()) * 1.1)
    s = frame(title, subtitle, ylabel, ymax)
    if len(series) > 1:
        legend(s, series)
    pw, ph = W - ML - MR, H - MT - MB
    gw = pw / len(groups)
    bw = min(48, (gw * 0.7 - 2 * (len(series) - 1)) / len(series))
    for gi, g in enumerate(groups):
        total = bw * len(series) + 2 * (len(series) - 1)
        x0 = ML + gi * gw + (gw - total) / 2
        for si, sname in enumerate(series):
            v = values.get((g, sname))
            if v is None:
                continue
            h = ph * v / ymax
            x = x0 + si * (bw + 2)
            y = MT + ph - h
            r = min(4, h / 2, bw / 2)
            # rounded top, square at the baseline
            s.append(f"<path d='M{x:.1f},{MT+ph:.1f} V{y+r:.1f} Q{x:.1f},{y:.1f} {x+r:.1f},{y:.1f} "
                     f"H{x+bw-r:.1f} Q{x+bw:.1f},{y:.1f} {x+bw:.1f},{y+r:.1f} V{MT+ph:.1f} Z' "
                     f"fill='{SERIES[si]}'><title>{esc(sname)}, {esc(g)}: {label_fmt(v)}</title></path>")
            s.append(f"<text x='{x+bw/2:.1f}' y='{y-5:.1f}' font-size='11' fill='{TEXT}' "
                     f"text-anchor='middle'>{label_fmt(v)}</text>")
        s.append(f"<text x='{ML+gi*gw+gw/2:.1f}' y='{MT+ph+20}' font-size='12' fill='{TEXT2}' "
                 f"text-anchor='middle'>{esc(g)}</text>")
    s.append(f"<line x1='{ML}' x2='{W-MR}' y1='{MT+ph}' y2='{MT+ph}' stroke='{TEXT2}' stroke-width='1'/>")
    s.append("</svg>")
    write(path, s)


def line_chart(path, title, subtitle, ylabel, xs, ys, xlabel):
    """Single series over log2 x."""
    ymax = nice_max(max(ys) * 1.1)
    s = frame(title, subtitle, ylabel, ymax)
    pw, ph = W - ML - MR - 10, H - MT - MB
    lx = [math.log2(x) for x in xs]
    span = (lx[-1] - lx[0]) or 1
    pts = [(ML + 5 + pw * (a - lx[0]) / span, MT + ph - ph * y / ymax) for a, y in zip(lx, ys)]
    s.append(f"<polyline points='{' '.join(f'{x:.1f},{y:.1f}' for x, y in pts)}' fill='none' "
             f"stroke='{SERIES[0]}' stroke-width='2' stroke-linejoin='round'/>")
    for (x, y), xv, yv in zip(pts, xs, ys):
        s.append(f"<circle cx='{x:.1f}' cy='{y:.1f}' r='4' fill='{SERIES[0]}' stroke='{SURFACE}' stroke-width='2'>"
                 f"<title>{xv} clients: {fmt(yv)}</title></circle>")
        s.append(f"<text x='{x:.1f}' y='{MT+ph+18}' font-size='11' fill='{TEXT2}' text-anchor='middle'>{xv}</text>")
    # label the last point and the peak only
    peak = max(range(len(ys)), key=lambda i: ys[i])
    for i in sorted({peak, len(ys) - 1}):
        x, y = pts[i]
        s.append(f"<text x='{x:.1f}' y='{y-9:.1f}' font-size='11' fill='{TEXT}' text-anchor='middle'>{fmt(ys[i])}</text>")
    s.append(f"<text x='{ML+pw/2:.1f}' y='{H-8}' font-size='11' fill='{TEXT2}' text-anchor='middle'>{esc(xlabel)}</text>")
    s.append(f"<line x1='{ML}' x2='{W-MR}' y1='{MT+ph}' y2='{MT+ph}' stroke='{TEXT2}' stroke-width='1'/>")
    s.append("</svg>")
    write(path, s)


def dot_strip(path, title, subtitle, ylabel, groups, values):
    """values[group] -> list of numbers; one column of dots per group with a median tick."""
    ymax = nice_max(max(v for vs in values.values() for v in vs) * 1.15)
    s = frame(title, subtitle, ylabel, ymax)
    pw, ph = W - ML - MR, H - MT - MB
    gw = pw / len(groups)
    for gi, g in enumerate(groups):
        cx = ML + gi * gw + gw / 2
        vs = sorted(values[g])
        for i, v in enumerate(vs):
            x = cx + ((i % 5) - 2) * 10
            y = MT + ph - ph * v / ymax
            s.append(f"<circle cx='{x:.1f}' cy='{y:.1f}' r='5' fill='{SERIES[0]}' stroke='{SURFACE}' stroke-width='2'>"
                     f"<title>{esc(g)}: {v:.0f} ms</title></circle>")
        med = vs[len(vs) // 2]
        y = MT + ph - ph * med / ymax
        s.append(f"<line x1='{cx-34:.1f}' x2='{cx+34:.1f}' y1='{y:.1f}' y2='{y:.1f}' stroke='{TEXT}' stroke-width='2'/>")
        s.append(f"<text x='{cx+40:.1f}' y='{y+4:.1f}' font-size='11' fill='{TEXT}'>median {med:.0f} ms</text>")
        s.append(f"<text x='{cx:.1f}' y='{MT+ph+20}' font-size='12' fill='{TEXT2}' text-anchor='middle'>{esc(g)}</text>")
    s.append(f"<line x1='{ML}' x2='{W-MR}' y1='{MT+ph}' y2='{MT+ph}' stroke='{TEXT2}' stroke-width='1'/>")
    s.append("</svg>")
    write(path, s)


def write(path, lines):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, path), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("wrote", os.path.join("bench", "charts", path))


def rows(name):
    p = os.path.join(RES, name + ".csv")
    if not os.path.exists(p):
        return None
    with open(p) as f:
        return list(csv.DictReader(f))


def grouped(name, title, sub):
    rs = rows(name)
    if not rs:
        return
    series = list(dict.fromkeys(r["variant"] for r in rs))
    groups = list(dict.fromkeys(f"{r['clients']} client" + ("s" if r["clients"] != "1" else "") for r in rs))
    key = lambda r: f"{r['clients']} client" + ("s" if r["clients"] != "1" else "")
    tput = {(key(r), r["variant"]): float(r["throughput"]) for r in rs}
    p99 = {(key(r), r["variant"]): float(r["p99_ms"]) for r in rs}
    p50 = {(key(r), r["variant"]): float(r["p50_ms"]) for r in rs}
    bar_chart(f"{name}-throughput.svg", f"{title}: throughput", sub, "ops / s", groups, series, tput)
    bar_chart(f"{name}-p50.svg", f"{title}: median latency", sub, "p50 ms", groups, series, p50)
    bar_chart(f"{name}-p99.svg", f"{title}: p99 latency", sub, "p99 ms", groups, series, p99)


def main():
    grouped("cluster", "Cluster size", "writes, fsync on, batch 64")
    grouped("fsync", "fsync on vs off", "3 nodes, writes, batch 64")
    grouped("batching", "Batching", "3 nodes, writes, fsync on; entries per AppendEntries and per fsync")
    grouped("reads", "Read path", "3 nodes, reads; through the log vs ReadIndex")
    grouped("batchcap", "Batch cap at peak load", "3 nodes, writes, fsync on; max entries per fsync")
    rs = rows("load")
    if rs:
        xs = [int(r["clients"]) for r in rs]
        line_chart("load-throughput.svg", "Throughput vs concurrent clients", "3 nodes, writes, fsync on, batch 64",
                   "ops / s", xs, [float(r["throughput"]) for r in rs], "concurrent clients (one request in flight each)")
        line_chart("load-p99.svg", "p99 latency vs concurrent clients", "3 nodes, writes, fsync on, batch 64",
                   "p99 ms", xs, [float(r["p99_ms"]) for r in rs], "concurrent clients (one request in flight each)")
    rs = rows("failover")
    if rs:
        vals = {}
        for r in rs:
            vals.setdefault(f"{r['nodes']} nodes", []).append(float(r["unavailable_ms"]))
        dot_strip("failover.svg", "Write unavailability after kill -9 of the leader",
                  "16 clients writing; time between last write before and first write after the kill",
                  "ms without a successful write", list(vals), vals)


if __name__ == "__main__":
    sys.exit(main())
