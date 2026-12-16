"""Momentum-3 canlı SANAL işlem. Gerçek emir göndermez."""
import json
import logging
import os
import threading
import time

import requests

from . import live
from .engine import SYMBOLS
from .xsmom import cycle, targets

log = logging.getLogger("quant")
STATE_PATH = os.getenv("XSMOM_STATE_PATH", "data/xsmom_state.json")
FEE, SLIP, START, MIN_TRADE, HIST_DAYS = 0.001, 0.0005, 10000.0, 10.0, 60
_lock = threading.Lock()


def fresh():
    return {"cash": START, "qty": {}, "bid": {}, "cycle": None, "paused": False, "peak": START, "dd": 0.0,
            "net": START, "target": {}, "log": [], "line": [], "start": 0}


def load():
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH) as f:
            return json.load(f)
    return fresh()


def save(S):
    os.makedirs(os.path.dirname(STATE_PATH) or ".", exist_ok=True)
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(S, f, ensure_ascii=False)
    os.replace(tmp, STATE_PATH)


def fetch_daily(today):
    """Bugünden önceki HIST_DAYS günün kapanışları (eksik gün None); son eleman = dünün kapanışı."""
    want = [(today - HIST_DAYS + k) * 86400 for k in range(HIST_DAYS)]
    hist = {}
    for s in SYMBOLS:
        try:
            r = requests.get(f"{live.BASE}/api/v3/klines", params={"symbol": s + "USDT", "interval": "1d",
                                                                   "endTime": today * 86400 * 1000 - 1, "limit": HIST_DAYS}, timeout=15)
            r.raise_for_status()
            got = {int(k[0]) // 1000: float(k[4]) for k in r.json()}
        except Exception as e:
            log.warning("1d klines %s: %s", s, e)
            got = {}
        hist[s] = [got.get(t) for t in want]
    return hist


def value(S, q):
    return S["cash"] + sum(qty * ((q.get(s) or {}).get("bid") or S["bid"].get(s, 0)) * (1 - SLIP) * (1 - FEE)
                           for s, qty in S["qty"].items())


def _sell(S, s, qty, q, now, why, out):
    bid = q[s]["bid"]
    fill = bid * (1 - SLIP)
    amount = qty * fill * (1 - FEE)
    S["cash"] += amount
    S["qty"][s] -= qty
    if S["qty"][s] <= 1e-12:
        del S["qty"][s]
    out.append({"t": now, "s": s, "side": "Sat", "fill": fill, "qty": qty, "amount": amount, "why": why})


def _buy(S, s, amount, q, now, why, out):
    fill = q[s]["ask"] * (1 + SLIP)
    qty = amount / (fill * (1 + FEE))
    S["cash"] -= amount
    S["qty"][s] = S["qty"].get(s, 0) + qty
    out.append({"t": now, "s": s, "side": "Al", "fill": fill, "qty": qty, "amount": amount, "why": why})


def rebalance(S, tg, q, now, why):
    out = []
    eq = value(S, q)
    for s in list(S["qty"]):
        if s not in q:
            continue  # fiyat yoksa satılamaz, sonraki dengelemede denenir
        have = S["qty"][s] * q[s]["bid"]
        want = eq * tg.get(s, 0)
        if s not in tg:
            _sell(S, s, S["qty"][s], q, now, why, out)
        elif have - want > MIN_TRADE:
            _sell(S, s, (have - want) / q[s]["bid"], q, now, why, out)
    for s, w in tg.items():
        if s not in q:
            continue
        have = S["qty"].get(s, 0) * q[s]["bid"]
        amount = min(eq * w - have, S["cash"])
        if amount > MIN_TRADE:
            _buy(S, s, amount, q, now, why, out)
    return out


def tick(now=None):
    now = now or time.time()
    with _lock:
        S = load()
        S["start"] = S["start"] or now
        q = live.fetch_quotes()
        for s in S["qty"]:
            if s in q:
                S["bid"][s] = q[s]["bid"]
        today = int(now // 86400)
        c = cycle(today - 1)
        trades = []
        if S["paused"]:
            if S["qty"]:
                trades = rebalance(S, {}, q, now, "Acil durdurma")
        elif S["cycle"] is None or c > S["cycle"]:
            tg = targets(fetch_daily(today))
            why = "Haftalık dengeleme · " + ("ilk 3: " + ", ".join(tg) if tg else "BTC 50g ortalama altında → nakit")
            trades = rebalance(S, tg, q, now, why)
            S["cycle"], S["target"] = c, tg
        for s in S["qty"]:
            if s in q:
                S["bid"][s] = q[s]["bid"]
        S["net"] = value(S, q)
        S["peak"] = max(S["peak"], S["net"])
        S["dd"] = max(S["dd"], 1 - S["net"] / S["peak"])
        if trades or not S["line"] or now - S["line"][-1][0] >= 14400:
            S["line"].append([now, S["net"]])
            del S["line"][:-2500]
        S["log"].extend(trades)
        del S["log"][:-1000]
        save(S)
    if live._notify:
        for e in trades:
            sign = "🟢 AL" if e["side"] == "Al" else "🔴 SAT"
            live._notify(f"{sign} [Momentum-3] {e['s']}/USDT @ {e['fill']:.6g} · {e['amount']:.2f} USDT · {e['why']} (SANAL)")
    return trades


def set_paused(paused):
    with _lock:
        S = load()
        S["paused"] = paused
        if not paused:
            S["cycle"] = None  # devam edince hemen güncel hedefe dengele
        save(S)
    return tick()


def status():
    with _lock:
        S = load()
    pos = [{"s": s, "qty": qty, "bid": S["bid"].get(s), "value": qty * S["bid"].get(s, 0)} for s, qty in S["qty"].items()]
    return {"name": "Momentum-3", "net": S["net"], "cash": S["cash"], "dd": S["dd"], "paused": S["paused"],
            "target": S["target"], "positions": pos, "log": S["log"][-25:], "line": S["line"][-500:]}
