"""V2 canlı SANAL işlem döngüsü. Gerçek emir göndermez; yalnızca Binance herkese açık piyasa verisini okur."""
import json
import logging
import math
import os
import threading
import time

import requests

from .engine import BAR, SYMBOLS, fresh, step

log = logging.getLogger("quant")
BASE = os.getenv("BINANCE_BASE", "https://data-api.binance.vision")
STATE_PATH = os.getenv("STATE_PATH", "data/v2_state.json")
TICK_SECONDS = int(os.getenv("TICK_SECONDS", "60"))
_lock = threading.Lock()
_notify = None


def set_notifier(fn):
    global _notify
    _notify = fn


def load_state():
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH) as f:
            return json.load(f)
    return fresh()


def save_state(S):
    os.makedirs(os.path.dirname(STATE_PATH) or ".", exist_ok=True)
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(S, f, ensure_ascii=False)
    os.replace(tmp, STATE_PATH)


def fetch_quotes():
    symbols = json.dumps([s + "USDT" for s in SYMBOLS], separators=(",", ":"))
    r = requests.get(f"{BASE}/api/v3/ticker/bookTicker", params={"symbols": symbols}, timeout=15)
    r.raise_for_status()
    q = {}
    for row in r.json():
        bid, ask = float(row["bidPrice"]), float(row["askPrice"])
        if bid > 0 and ask > 0:
            q[row["symbol"][:-4]] = {"bid": bid, "ask": ask}
    return q


def fetch_history(t):
    """t anından önce kapanmış, kesintisiz en fazla 40 adet 4 saatlik kapanış (geçmiş testteki h ile aynı)."""
    h = {}
    for s in SYMBOLS:
        try:
            r = requests.get(f"{BASE}/api/v3/klines", params={"symbol": s + "USDT", "interval": "4h",
                                                              "endTime": t * 1000 - 1, "limit": 40}, timeout=15)
            r.raise_for_status()
            rows = [(int(k[0]) // 1000, float(k[4])) for k in r.json()]
        except Exception as e:  # tek paritenin hatası döngüyü durdurmasın
            log.warning("klines %s: %s", s, e)
            rows = []
        closes, expect = [], t - BAR
        for ot, c in reversed(rows):
            if ot != expect:
                break
            closes.append(c)
            expect -= BAR
        h[s] = list(reversed(closes))
    return h


def _fmt(e):
    if e["side"] == "Al":
        return f"🟢 [{e['book']}] AL {e['s']}/USDT @ {e['fill']:.6g} · {e['qty'] * e['fill']:.2f} USDT · {e['why']} (SANAL)"
    return f"🔴 [{e['book']}] SAT {e['s']}/USDT @ {e['fill']:.6g} · K/Z {e['pnl']:+.2f} USDT · {e['why']} (SANAL)"


def tick(now=None):
    with _lock:
        S = load_state()
        now = now or time.time()
        t = math.floor(now / BAR) * BAR
        h = fetch_history(t) if t > S["last"] else None
        q = fetch_quotes()
        halts = {b["name"]: b["halt"] for b in S["books"]}
        events = step(S, h, q, now, max_log=1000)
        save_state(S)
    if _notify:
        for e in events:
            _notify(_fmt(e))
        for b in S["books"]:
            if b["halt"] and b["halt"] != halts.get(b["name"]):
                _notify(f"⛔ [{b['name']}] işlemler durdu: {b['halt']}")
    return events


def set_paused(paused):
    with _lock:
        S = load_state()
        S["paused"] = paused
        save_state(S)
    if not paused:
        return []
    return tick()  # açık pozisyonları hemen kapat


def status():
    with _lock:
        S = load_state()
    books = []
    for b in S["books"]:
        books.append({
            "name": b["name"], "net": b["net"], "cash": b["cash"], "dd": b["dd"], "halt": b["halt"],
            "closed": b["closed"], "wins": b["wins"],
            "profitFactor": b["profit"] / b["loss"] if b["loss"] else None,
            "positions": [{"s": s, **{k: o[k] for k in ("qty", "fill", "stop", "target", "cost", "bid", "why", "t")},
                           "pnl": o["qty"] * o["bid"] - o["cost"]} for s, o in b["positions"].items()],
            "log": b["log"][-25:],
        })
    return {"paused": S["paused"], "lastBar": S["last"], "samples": S["samples"], "pending": S["pending"],
            "books": books, "virtual": True}


def loop():
    from . import xsmom_live
    while True:
        for fn in (xsmom_live.tick, tick):
            try:
                fn()
            except Exception as e:
                log.exception("tick hatası: %s", e)
        time.sleep(TICK_SECONDS)


def start_background():
    threading.Thread(target=loop, name="v2-loop", daemon=True).start()
