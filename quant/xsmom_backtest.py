"""Momentum-3 geçmiş testi. Kullanım: python -m quant.xsmom_backtest <v2data klasörü> [başlangıç] [bitiş] [taraf başı maliyet]

Günlük kapanış = 20:00 UTC başlangıçlı 4 saatlik mumun kapanışı (24:00 UTC).
İşlem fiyatı = karar günü kapanışı. Maliyet: taraf başına %0,20 (komisyon %0,10 + spread %0,05 + kayma %0,05).
"""
import math
import sys
from datetime import datetime, timezone

from .backtest import load
from .engine import SYMBOLS
from .xsmom import REBALANCE_DAYS, targets


def to_daily(data):
    out = {}
    for s, rows in data.items():
        o = {t for t in rows if t % 86400 == 0}
        out[s] = {t - 72000: c for t, (_, c) in rows.items() if t % 86400 == 72000 and t - 72000 in o}
    return out


def ts(d):
    return int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())


def run(daily, start, end, cost=0.002, symbols=SYMBOLS):
    days = sorted(set().union(*[set(daily[s]) for s in symbols]))
    C = {s: [daily[s].get(t) for t in days] for s in symbols}
    i0, i1 = days.index(ts(start)), days.index(ts(end))
    eq, pos, curve = 1.0, {}, []
    for i in range(i0, i1):
        if (i - i0) % REBALANCE_DAYS == 0:
            tg = targets({s: C[s][:i + 1] for s in symbols})
            for s in set(tg) | set(pos):
                eq *= 1 - cost * abs(tg.get(s, 0) - pos.get(s, 0))
            pos = dict(tg)
        g, npos = 0.0, {}
        for s, w in pos.items():
            a, b = C[s][i], C[s][i + 1]
            r = 0 if a is None or b is None else b / a - 1
            g += w * r
            npos[s] = w * (1 + r)
        eq *= 1 + g
        pos = {s: v / (1 + g) for s, v in npos.items()} if 1 + g > 0 else {}
        curve.append(eq)
    rets = [curve[0] - 1] + [curve[j] / curve[j - 1] - 1 for j in range(1, len(curve))]
    mu = sum(rets) / len(rets)
    sd = math.sqrt(sum((r - mu) ** 2 for r in rets) / (len(rets) - 1))
    pk, dd = 1.0, 0.0
    for v in curve:
        pk = max(pk, v)
        dd = max(dd, 1 - v / pk)
    return {"ret": eq - 1, "sharpe": mu / sd * math.sqrt(365) if sd else 0.0, "dd": dd}


if __name__ == "__main__":
    folder = sys.argv[1]
    start = sys.argv[2] if len(sys.argv) > 2 else "2025-01-01"
    end = sys.argv[3] if len(sys.argv) > 3 else "2026-12-15"
    cost = float(sys.argv[4]) if len(sys.argv) > 4 else 0.002
    r = run(to_daily(load(folder)), start, end, cost)
    print(f"getiri {r['ret'] * 100:.1f}%  sharpe {r['sharpe']:.2f}  azami düşüş {r['dd'] * 100:.1f}%")
