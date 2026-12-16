"""Momentum-3: haftalık kesitsel momentum, yalnızca alım (spot), BTC trend filtresi.

Kural (2022-07 → 2024-12 verisiyle 22 aday arasından seçildi, 2025-2026 bu seçimde kullanılmadı):
  - 7 günde bir, gün kapanışında: BTC kapanışı 50 günlük ortalamanın üstündeyse
    son 28 günde en çok yükselen 3 pariteye eşit ağırlık (1/3); değilse tamamen nakit.
  - Arada stop yok; bir sonraki haftalık dengelemeye kadar tutulur.
"""
import math
from datetime import datetime, timezone

K, LOOKBACK, FILTER, REBALANCE_DAYS = 3, 28, 50, 7
ANCHOR_DAY = int(datetime(2025, 1, 1, tzinfo=timezone.utc).timestamp()) // 86400


def _tail_ok(c, n):
    return len(c) >= n and all(v is not None for v in c[-n:])


def targets(hist):
    """hist: {sembol: günlük kapanışlar (son eleman = karar günü kapanışı, eksik gün None)} → {sembol: ağırlık}"""
    btc = hist.get("BTC") or []
    r = {}
    for s, c in hist.items():
        if _tail_ok(c, LOOKBACK + 1):
            r[s] = c[-1] / c[-1 - LOOKBACK] - 1
    if len(r) < 2 * K:
        return {}
    if not _tail_ok(btc, FILTER) or btc[-1] <= sum(btc[-FILTER:]) / FILTER:
        return {}
    top = sorted(r, key=lambda s: -r[s])[:K]
    return {s: 1 / K for s in top}


def cycle(day):
    """Karar günü (UTC gün numarası) için haftalık dengeleme döngüsü numarası."""
    return math.floor((day - ANCHOR_DAY) / REBALANCE_DAYS)
