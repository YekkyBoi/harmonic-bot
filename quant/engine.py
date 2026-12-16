"""Yekta Quant V2 motoru: YektaQuant-V2.zip içindeki analiz/engine.js dosyasının birebir Python karşılığı.

Strateji mantığı değiştirilmedi. Geçmiş testte kârlı değildir (bkz. README).
"""
import math

SYMBOLS = "BTC ETH XRP ZEC SOL NEAR LTC XLM TAO ALGO SUI ENA PEPE DOGE ADA LINK TRX STRK AVAX ARB AAVE DOT UNI HBAR ICP ZRO BNB BCH INJ ATOM".split()
NAMES = ["V2", "Trend", "Dönüş", "Kırılım", "Momentum"]
BAR = 14400
FEE = 0.004
SLIP = 0.0005
RISK_PER_TRADE = 2.0  # USDT, hedef risk
MAX_NOTIONAL = 2000.0
MAX_POSITIONS = 5


def fresh():
    return {
        "start": 0, "last": 0, "weights": [0.0] * 6, "train": [], "samples": 0,
        "books": [{
            "name": n, "cash": 10000.0, "peak": 10000.0, "dd": 0.0, "day": 0, "week": 0,
            "d0": None, "w0": None, "halt": "", "positions": {}, "log": [], "line": [],
            "net": 10000.0, "closed": 0, "profit": 0.0, "loss": 0.0, "wins": 0,
        } for n in NAMES],
        "paused": False, "scan": [], "pending": [], "historical": False,
    }


def mean(x):
    s = 0.0
    for v in x:
        s += v
    return s / len(x)


def clamp(x, lo, hi):
    return min(hi, max(lo, x))


def sig(w, f):
    a = 0.0
    for i, v in enumerate(w):
        a += v * f[i]
    return 1 / (1 + math.exp(-a))


def features(s, c):
    n = len(c)
    p = c[-1]
    m = mean(c[-30:])
    fast = mean(c[-10:])
    r = p / c[-13] - 1
    prior = c[-31:-1]
    last24 = c[-24:]
    v = max(0.001, math.sqrt(mean([(x / c[n - 25 + i] - 1) ** 2 for i, x in enumerate(last24)])))
    z = (p / m - 1) / (v * math.sqrt(10))
    regime = "Yükseliş" if fast > m * 1.012 else "Düşüş" if fast < m * 0.988 else "Yatay"
    pmax = max(prior)
    flags = [fast > m * 1.012 and p > fast and z < 2, regime == "Yatay" and z < -1.25, p > pmax, r > 0.025 and p > m]
    x = [clamp(y, -3, 3) for y in [1, r / (v * 3), z, (fast / m - 1) / (v * 2), 1 if p > pmax else 0, 100 * v]]
    return {"s": s, "p": p, "r": r, "v": v, "z": z, "m": m, "fast": fast, "regime": regime, "flags": flags, "x": x}


def signals(S, h, t):
    rows = [features(s, c) for s, c in h.items() if len(c) >= 40]
    rows.sort(key=lambda r: -r["r"])
    keep = []
    for e in S["train"]:
        if e["t"] + 6 * BAR > t:
            keep.append(e)
            continue
        c = h.get(e["s"])
        p = c[-1] if c else None
        if p and t == e["t"] + 6 * BAR:
            d = float(p / e["p"] > 1.010) - sig(S["weights"], e["x"])
            S["weights"] = [w * 0.9998 + 0.008 * d * e["x"][i] for i, w in enumerate(S["weights"])]
            S["samples"] += 1
    S["train"] = keep
    for i, r in enumerate(rows):
        r["flags"][3] = r["flags"][3] and i < 4
        r["score"] = sig(S["weights"], r["x"])
        r["rank"] = r["score"] + 0.035 * sum(1 for f in r["flags"] if f)
        S["train"].append({"s": r["s"], "p": r["p"], "t": t, "x": r["x"]})
    return rows


def value(b, q, mult=1):
    total = b["cash"]
    for s, o in b["positions"].items():
        bid = (q.get(s) or {}).get("bid") or o["bid"]
        total += o["qty"] * bid * (1 - SLIP * mult) * (1 - FEE * mult)
    return total


def risk(b, t, net):
    d = math.floor(t / 86400)
    w = math.floor((d + 3) / 7)
    if d != b["day"]:
        b["day"] = d
        b["d0"] = b["net"]
        if b["halt"] == "Günlük sınır":
            b["halt"] = ""
    if w != b["week"]:
        b["week"] = w
        b["w0"] = b["net"]
        if b["halt"] == "Haftalık sınır":
            b["halt"] = ""
    b["peak"] = max(b["peak"], net)
    b["dd"] = max(b["dd"], 1 - net / b["peak"])
    if b["dd"] >= 0.10:
        b["halt"] = "Azami düşüş"
    elif b["w0"] is not None and net <= b["w0"] - 500:
        b["halt"] = "Haftalık sınır"
    elif b["d0"] is not None and net <= b["d0"] - 200 and not b["halt"]:
        b["halt"] = "Günlük sınır"


def step(S, h, q, now, mult=1, max_log=None, max_line=2500):
    t = math.floor(now / BAR) * BAR
    is_new = bool(h) and t > S["last"]
    if is_new:
        S["scan"] = signals(S, h, t)
        S["last"] = t
        S["start"] = S["start"] or now
    rows = S["scan"]
    by = {r["s"]: r for r in rows}
    pending, events = [], []
    for index, b in enumerate(S["books"]):
        trades, sold = [], set()
        for s, o in b["positions"].items():
            if s in q:
                o["bid"] = q[s]["bid"]
        risk(b, now, value(b, q, mult))
        for s in list(b["positions"].keys()):
            o = b["positions"][s]
            r = by.get(s)
            p = (q.get(s) or {}).get("bid")
            if S["paused"]:
                why = "Acil durdurma"
            else:
                why = b["halt"] or o.get("exit") or ""
                if not why:
                    if p and p <= o["stop"]:
                        why = "Zarar kes"
                    elif p and p >= o["target"]:
                        why = "Kâr al"
                    elif is_new and r and ((o["rule"] == 1 and r["p"] >= r["m"]) or (o["rule"] != 1 and r["p"] < r["m"])):
                        why = "Sinyal sona erdi"
                    elif now - o["t"] >= BAR * 36:
                        why = "Süre sınırı"
            if not why:
                continue
            if not p:
                o["exit"] = why
                pending.append({"book": b["name"], "s": s, "why": why})
                continue
            fill = p * (1 - SLIP * mult)
            amount = o["qty"] * fill * (1 - FEE * mult)
            pnl = amount - o["cost"]
            b["cash"] += amount
            b["closed"] += 1
            b["profit"] += max(0.0, pnl)
            b["loss"] += max(0.0, -pnl)
            if pnl > 0:
                b["wins"] += 1
            trades.append({"t": now, "s": s, "side": "Sat", "fill": fill, "qty": o["qty"], "pnl": pnl, "why": why, "rule": o["rule"]})
            del b["positions"][s]
            sold.add(s)
        if is_new and not b["halt"] and not S["paused"]:
            for r in sorted(rows, key=lambda r: -r["rank"]):
                s = r["s"]
                quote = q.get(s)
                rule = index - 1 if index else (r["flags"].index(True) if True in r["flags"] else -1)
                if (rule < 0 or not r["flags"][rule] or s in sold or s in b["positions"] or not quote
                        or quote["ask"] / quote["bid"] > 1.003 or len(b["positions"]) >= MAX_POSITIONS):
                    continue
                if not index and S["samples"] >= 300 and r["score"] < 0.48:
                    continue
                fill = quote["ask"] * (1 + SLIP * mult)
                unit = fill * (1 + FEE * mult)
                dist = clamp(2.5 * r["v"], 0.02, 0.08)
                stop = fill * (1 - dist)
                unit_risk = unit - stop * (1 - SLIP * mult) * (1 - FEE * mult)
                qty = min(RISK_PER_TRADE / unit_risk, MAX_NOTIONAL / unit, b["cash"] / unit)
                if qty * unit < 25:
                    continue
                cost = qty * unit
                why = NAMES[rule + 1] + " · " + r["regime"]
                b["cash"] -= cost
                b["positions"][s] = {"qty": qty, "fill": fill, "stop": stop, "target": fill * (1 + 2 * dist), "cost": cost,
                                     "bid": quote["bid"], "rule": rule, "t": now, "why": why}
                trades.append({"t": now, "s": s, "side": "Al", "fill": fill, "qty": qty, "why": why, "rule": rule})
        b["net"] = value(b, q, mult)
        risk(b, now, b["net"])
        if is_new or trades:
            b["line"].append([now, b["net"]])
            if not S["historical"] and len(b["line"]) > max_line:
                del b["line"][0]
        b["log"].extend(trades)
        if max_log and len(b["log"]) > max_log:
            del b["log"][:-max_log]
        events.extend({**e, "book": b["name"]} for e in trades)
    S["pending"] = pending
    return events
