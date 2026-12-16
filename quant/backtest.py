"""V2 geçmiş testi (YektaQuant-V2.zip içindeki analiz/backtest.mjs karşılığı).

Kullanım: python -m quant.backtest <v2data klasörü> [başlangıç=2025-01-01] [maliyet çarpanı=1]
"""
import json
import math
import os
import sys
from datetime import datetime, timezone

from .engine import BAR, SYMBOLS, fresh, step

END = int(datetime(2026, 12, 16, tzinfo=timezone.utc).timestamp())


def load(folder):
    data = {}
    for s in SYMBOLS:
        rows = {}
        for i in range(11):
            path = os.path.join(folder, f"{s}.{i}")
            if os.path.exists(path):
                with open(path) as f:
                    for t, o, c in json.load(f):
                        rows[t] = (o, c)
        data[s] = rows
    return data


def run(data, begin, mult=1, end=END):
    S = fresh()
    S["historical"] = True
    h = {s: [] for s in SYMBOLS}
    start = int(datetime.fromisoformat(begin).replace(tzinfo=timezone.utc).timestamp())
    t = start - 40 * BAR
    while t < end:
        q = {}
        for s in SYMBOLS:
            p = data[s].get(t)
            prev = data[s].get(t - BAR)
            if prev:
                h[s].append(prev[1])
                if len(h[s]) > 40:
                    h[s].pop(0)
            else:
                h[s] = []
            if p:
                q[s] = {"ask": p[0] * (1 + 0.0005 * mult), "bid": p[0] * (1 - 0.0005 * mult)}
        if t >= start:
            step(S, h, q, t, mult)
        t += BAR
    out = []
    for b in S["books"]:
        x = [10000.0] + [p[1] for p in b["line"]]
        ret = [math.log(x[i + 1] / x[i]) for i in range(len(x) - 1)]
        daily = [sum(ret[i * 6:i * 6 + 6]) for i in range(len(ret) // 6)]
        mu = sum(daily) / len(daily)
        sd = math.sqrt(sum((r - mu) ** 2 for r in daily) / (len(daily) - 1))
        out.append({"name": b["name"], "net": b["net"], "dd": b["dd"], "count": b["closed"],
                    "profitFactor": b["profit"] / b["loss"] if b["loss"] else None,
                    "sharpe": mu / sd * math.sqrt(365) if sd else None, "halt": b["halt"]})
    return out


if __name__ == "__main__":
    folder = sys.argv[1]
    begin = sys.argv[2] if len(sys.argv) > 2 else "2025-01-01"
    mult = float(sys.argv[3]) if len(sys.argv) > 3 else 1
    for r in run(load(folder), begin, mult):
        print(json.dumps(r, ensure_ascii=False))
