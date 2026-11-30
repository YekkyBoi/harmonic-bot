"""The engine: Telegram messages -> parsed actions -> validated plans -> orders.

Flow per (chat, sender, forum topic): the listener calls
:meth:`Engine.on_messages_ready` after a debounce; the engine parses the
unconsumed recent messages, and for each action either executes it on every
broker, asks the owner (anything uncertain), or ignores it. Owner decisions
arrive through the :class:`~copytrader.interfaces.EngineControl` methods.

Forum topics (``telegram.topics`` non-empty): only messages of a topic whose
title matches a :class:`~copytrader.config.TopicRoute` are read (others are
consumed unread). A new trade is opened only on its route's brokers
(``TradePlan.route`` / ``broker_names``), and management messages of a topic
only ever see and touch trades of the same route. With no routes configured
everything behaves as before (one stream per chat and sender).

Safety rules kept here:
* Source messages are marked consumed BEFORE orders are sent, so a crash or
  restart can never execute the same signal twice.
* Every position write for a trade happens under that trade's lock (shared
  with the monitor).
* Anything doubtful becomes a confirmation; unanswered confirmations expire
  without trading. The outcome of every confirmation is remembered per source
  message: a later action built on a rejected / expired / pending / already
  decided message is asked again, never executed automatically.
* Order flows (open / manage) run as shielded "critical" tasks: cancelling the
  caller never interrupts them, and shutdown waits for them before closing
  the brokers.
* Adapter problems (``pos.error``, a position without a stop) are always
  reported to the owner, whatever ``notify_on_execution`` says. So is a
  position whose size was limited (``risk.max_size_multiple``).
* No broker can abort or hold up a flow. Every broker call that fails, also with an
  ``asyncio.CancelledError`` nobody asked for (:func:`stray_cancel`), ends as that broker's own
  error outcome. When a new trade is opened, a broker that has not answered within
  ``LEG_DEADLINE_SEC`` (an optional broker, e.g. a friend's account: ``OPTIONAL_LEG_GRACE_SEC``) is
  reported as "late": the flow finishes with the others (locks released) and the late leg is booked
  and reported when it answers. It is never cancelled (its order may already be at the broker), and
  until then that broker takes no second open.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import math
import re
import secrets
import time
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Coroutine, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, TypeVar

from ..brokers.base import (OUTCOME_UNKNOWN_MARK, Broker, BrokerError, BrokerUnavailableError, OrderOutcomeUnknownError,
                            outcome_unknown)
from ..config import (AppConfig, RiskConfig, TopicRoute, effective_risk, fold_ascii, is_friend_account, match_topic,
                      risk_currency,
                      route_thresholds)
from ..errors import ParserError
from ..interfaces import (
    NO_CORRECTION_FRIEND_TEXT,
    NO_CORRECTION_TEXT,
    SHUTDOWN_TEXT,
    STARTING_TEXT,
    Notifier,
    SignalParser,
    Storage,
)
from ..models import (
    ActionType,
    BrokerPosition,
    ConfirmationStatus,
    EntryType,
    ManagementPlan,
    MarketType,
    OpenRequest,
    ParseContext,
    ParsedAction,
    PendingConfirmation,
    PositionStatus,
    Quote,
    Severity,
    Side,
    SizingResult,
    StoredMessage,
    TakeProfit,
    TradePlan,
    TradeRecord,
    TradeStatus,
    ValidationIssue,
    instrument_label,
)
from ..parsing import prefilter, validator
from ..parsing.symbols import FIAT_CURRENCIES, canonical_asset, fx_like, normalize_symbol
from ..risk import guards, sizing
from ..telegram import formatting as fmt
from ..telegram.formatting import esc, fmt_price
from .monitor import (
    ACTIVE_POSITION,
    ACTIVE_TRADE,
    CLOSE_RETRY_BACKOFF_SEC,
    CLOSE_WANTED,
    INITIAL_RISK,
    MANAGE_WANTED,
    VENUE_BELOW_RECORD,
    VENUE_FLAT_SEEN,
    Monitor,
    close_retry_delay,
    close_wanted,
    closing_summary_text,
    entry_remainder_resting,
    is_live_ccxt,
    is_virtual_pending,
    manage_wanted,
    note_unknown,
    _result_incomplete,
    position_result_r,
    protection_problem,
    rollup_status,
    trade_closing,
    unknown_open_brokers,
    unprotected_alert_text,
    utc,
)
from .prices import PriceOracle, ReferencePriceOracle, stray_cancel

logger = logging.getLogger(__name__)

T = TypeVar("T")
ConfKind = Literal["open", "manage", "incomplete"]
# (chat_id, sender_id) or, in a forum topic, (chat_id, sender_id, topic_id): one message stream each.
_Key = tuple[int, ...]


def stream_key(chat_id: int, sender_id: int | None, topic_id: int | None = None) -> _Key:
    """Key of a (chat, sender[, forum topic]) message stream; without a topic it is (chat, sender) as before."""
    return (chat_id, sender_id) if topic_id is None else (chat_id, sender_id, topic_id)  # type: ignore[return-value]


def _key_parts(key: _Key) -> tuple[int, int | None, int | None]:
    return key[0], key[1], (key[2] if len(key) > 2 else None)


def _when(raw: object) -> datetime | None:
    """An ISO time stored by the engine (UTC), else None."""
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return utc(datetime.fromisoformat(raw))
    except ValueError:
        return None

MANAGEMENT_ACTIONS = frozenset({ActionType.MOVE_SL, ActionType.MOVE_TP, ActionType.CLOSE, ActionType.CANCEL})
# Arguments this version of validator.build_open_plan takes: optional ones are passed only when it knows them.
_OPEN_PLAN_PARAMS = frozenset(inspect.signature(validator.build_open_plan).parameters)
# Waits before the retries of a transient parse failure (Claude overloaded / unreachable): the last try starts 400 s
# after the first. A signal opened that late is still checked against the live price like any other.
TRANSIENT_PARSE_RETRY_DELAYS: tuple[float, ...] = (10.0, 30.0, 60.0, 120.0, 180.0)
# A "none" reading this unsure (or with ambiguities) is shown to the owner instead of being dropped.
NONE_ASK_BELOW_CONFIDENCE = 0.6
CONNECT_TIMEOUT_SEC = 180.0
READ_TIMEOUT_SEC = 20.0
OPTIONAL_RETRY_SEC = 300.0     # an optional broker that could not connect is retried this often
# A required broker that could not connect is retried sooner: after this, then after twice as long each time,
# until the wait is OPTIONAL_RETRY_SEC (30 s, 60 s, 120 s, 240 s, 300 s, 300 s ...).
REQUIRED_RETRY_FIRST_SEC = 30.0
EXCERPT_CHARS = 300
_PENDING_CODES = frozenset({"pending_confirmation", "duplicate_pending_signal"})
# A management message that refers to a trade in one of these states has nothing left to do: ignored, never asked.
_DONE_TRADE = frozenset({TradeStatus.CLOSED, TradeStatus.CANCELLED, TradeStatus.FAILED})
_DONE_TRADE_TR = {
    TradeStatus.CLOSED: "zaten kapanmış",
    TradeStatus.CANCELLED: "zaten iptal edilmiş",
    TradeStatus.FAILED: "hiçbir hesapta açılamamıştı",
}
SHUTDOWN_GRACE_SEC = 45.0          # shutdown waits this long for running order flows before closing brokers
LEG_DEADLINE_SEC = 30.0            # an open flow waits this long for each broker; a slower one is reported as "late"
# An optional broker (config ``optional: true``, e.g. a friend's account) is waited for only this long, counted from
# the start of the open / management flow (never longer than LEG_DEADLINE_SEC): after that its leg goes on in the
# background as a "late" one and the flow, its locks and the next signal no longer wait for it. (A route whose
# brokers are all optional keeps LEG_DEADLINE_SEC for its opens.)
OPTIONAL_LEG_GRACE_SEC = 3.0
# Engine.start() waits for an optional broker's connect at most this long, counted from the start of connecting
# (the owner's brokers are always waited for; this only keeps an optional broker that connects at once in the one
# start-up message): a slower one connects in the background and is skipped (like a broker that is down) until it
# is connected; the owner is told then.
OPTIONAL_CONNECT_GRACE_SEC = 1.0
# STARTING_TEXT (interfaces.py): the answer to an owner action that would trade while the engine is still
# connecting its brokers at start-up (the confirmation stays pending, like with SHUTDOWN_TEXT).
_CONNECTING = "bağlantı sürüyor (bot başlarken)"
BUSY_WAIT_SHARE = 0.9              # share of the deadline a new leg waits for the same broker's unanswered (late) leg
OPEN_LOCK_ALERT_SEC = 60.0         # the owner is told when one signal has blocked new trades for this long
MONITOR_RESTART_DELAY_SEC = 5.0    # a monitor task that ended on its own is started again after this
MONITOR_ALERT_THROTTLE_SEC = 1800.0  # ... and the owner is not told about it again within this
VIRTUAL_RETRY_MAX = 5              # retries of a triggered virtual entry that failed BEFORE any order was sent
VIRTUAL_REGISTER_PRICE_TIMEOUT_SEC = 5.0     # the market price read when a virtual entry is registered waits this long
# Failures that used to be in the log only (a background job of the engine that died, an order flow that failed
# after its caller was cancelled, a message whose topic is unknown): the owner is told, the same kind of
# failure at most once in this time (the log has every occurrence).
LOST_NOTICE_THROTTLE_SEC = 600.0
# Background jobs of the engine by the prefix of their task name: what a failure of that job means (Turkish).
_JOB_TR = (
    ("parse-retry-", "okunamayan bir sinyalin yeniden denenmesi"),
    ("incomplete-", "eksik gelen bir sinyalin devamının beklenmesi"),
    ("expire-", "bir onay sorusunun süresinin takibi"),
    ("retry-", "bağlanamayan bir hesaba yeniden bağlanma denemeleri"),
    ("monitor-restart", "pozisyon takibinin yeniden başlatılması"),
    ("owed-", "yeniden bağlanan bir hesaba bekleyen değişikliklerin uygulanması"),
    ("catch-up-", "yeniden bağlanan bir hesabın kaçırdığı sinyallerin değerlendirilmesi"),
)
_FLOW_TR = (
    ("open-", "yeni işlem açma"),
    ("manage-", "açık işlemde değişiklik / kapatma"),
    ("late-", "geç yanıt veren brokerın sonucunun işlenmesi"),
)
_MINUTE_MS = 60_000
# The parts of MANAGE_WANTED (monitor.py) and the management action each one comes from.
_OWED_PARTS = ("sl", "tp", "reduce")
_OWED_PART = {ActionType.MOVE_SL: "sl", ActionType.MOVE_TP: "tp", ActionType.CLOSE: "reduce"}
# A partial close on a MetaTrader-family account (native MT5, MetaApi: not an exchange account) whose request went out
# and whose answer was lost (base.outcome_unknown) may still execute after the next venue read (an IPC error returns
# at once while the request may sit in the terminal; a MetaApi trade timeout may still be processed). Its owed retry
# ("reduce" of MANAGE_WANTED, marked with _LOST_AT = when the answer was lost) is held this long, so that the venue
# reads after it show what really happened before anything is sent again; a new partial close of that position meanwhile
# is merged into the owed one (owed, not sent). A lost stop / target move is still retried at once (the same level
# again is harmless). The same floor as the exchange adapter's for its lost closes (ccxt _LOST_ORDER_MIN_AGE_MS).
_LOST_REDUCE_HOLD_SEC = 60.0
_LOST_AT = "lost_at"
# An owed partial close on an exchange account that waits because the adapter still holds an earlier lost close of
# ours (Engine._venue_reduce_check "wait" with a reason) for longer than this since it was first owed: the owner is
# told once (MANAGE_WANTED[_LOST_WAIT_TOLD]); the wait itself goes on (nothing is sent), the flag goes when it ends.
_LOST_WAIT_NOTICE_SEC = 300.0
_LOST_WAIT_TOLD = "lost_wait_told"
# ``data[VENUE_BELOW_RECORD]`` of a position on an exchange account (ccxt): the engine's own note that a venue read
# (Engine._venue_reduce_check, or the read after a partial close) showed less open there than the bot's record - an
# earlier close of the bot went through but is not booked (yet: its answer was lost). While it is set, every partial
# close of that position reads the venue first and is sized from what the venue holds, as one made while an earlier
# partial close is still owed; a read that shows the record again clears it, and so does a sync whose booking brings
# the record down to what the venue showed (Monitor._sync_position). {"venue": size, "record": size, "at": time}.
# Written by the engine only (the adapters carry the key along like any data key); the key itself is defined in
# monitor.py (imported above), which clears the note.
# ``data[_UNCONFIRMED_CLOSES]`` of a position on an exchange account: the ccxt adapter's record of its exit orders
# whose result it does not know yet (CcxtBroker._settle_unconfirmed). An entry without "order_id" is a close whose
# request got no answer and that the venue has not shown yet: the adapter looks it up by its client id on every sync
# and books it once it shows up, or drops it once the venue has answered often enough that it has no such order.
_UNCONFIRMED_CLOSES = "unconfirmed_closes"
_LATE_KEY = "late_open_legs"       # storage state: legs that were waiting for their broker (restart notice)
# Catch-up of a signal an optional broker (a friend's account) missed because it was not connected or its link was
# known down (nothing was sent to it: BrokerOutcome.unavailable, or it was in ``optional_down``). Kept in storage
# (_MISSED_KEY: "<trade id>:<broker>" -> what Engine._remember_missed stored) until that broker is healthy again
# (connected, or a heartbeat check it passed); then, when the conditions hold, it is opened there after all
# (Engine._catch_up_check): at once in mode "otomatik" (the default) or after the owner's (or the friend's) "Evet" in
# mode "sor" (the owner's /sonradan; _CATCH_UP_MODE_KEY) - or told once why it is not.
_MISSED_KEY = "missed_optional_legs"
CATCH_UP_MAX_AGE_SEC = 900.0       # only a signal at most this old (15 min) is offered, and opened on "Evet"
CATCH_UP_ASK_SEC = 300.0           # the question expires after this (never later than the signal's maximum age)
CATCH_UP_MIN_ANSWER_SEC = 60.0     # less time than this left for an answer before that age: not asked
# Stored misses older than this are dropped (silently) when the engine starts and whenever a new miss is stored: a
# broker that never comes back does not grow the list. (A broker that comes back is told about every miss it has.)
MISSED_KEEP_SEC = 86400.0
# The catch-up questions themselves are kept under this storage key, NOT in the confirmations table: an older version
# of the bot validates every pending row of that table at its start and does not know the kind "catch_up" (a rollback
# with ``guncelle.py --geri-al`` after a crash with a question open would not start). Same record as the table's.
_CATCH_UP_KEY = "catch_up_questions"
_FRIEND_KEY = "friend_chat_id"     # storage state: the owner's friend's chat (``/arkadas``), or absent
# How a missed signal is caught up once its optional broker is back (owner's /sonradan, kept in storage): "otomatik"
# opens it at once when every condition of the "Evet" path holds (the same checks, the same open); "sor" asks
# ✅ Evet / ❌ Hayır first. Nothing stored: CATCH_UP_DEFAULT_MODE.
_CATCH_UP_MODE_KEY = "catch_up_mode"
CATCH_UP_MODES = ("otomatik", "sor")
CATCH_UP_DEFAULT_MODE = "otomatik"
CATCH_UP_UNFORGOTTEN = "kayıt silinemedi; iki kez açılmaması için açılmadı"     # (otomatik: see _forget_missed)
CATCH_UP_STOPPED = "bot kapandığı için emir gönderilmedi"
CATCH_UP_STOP_NOTICE_SEC = 3.0     # the best-effort notice of a catch-up the stop interrupted waits at most this
AUTO_APPROVAL = "otomatik; şartlar uygundu"     # how the open's own notice names who decided, in "otomatik"
CATCH_UP_QUESTION_KEEP_SEC = 86400.0     # answered / expired questions are kept this long (a late tap is answered)
CLOSE_QUESTION_WAIT_SEC = 5.0            # stop(): a question being answered right now is waited for this long at most
# Broker outcomes of an open flow that mean "this broker of the route has not taken the trade".
_NOT_OPENED = frozenset({"skipped", "unsupported", "error", "filtered", "late"})
_CANCELLED_BEFORE_ORDER = "broker bağlantısı yanıt vermeden kesildi; emir gönderilmedi, bu hesapta işlem açılmadı"
_CANCELLED_AFTER_ORDER = ("emir gönderildi ama broker bağlantısı yanıt vermeden kesildi; pozisyon açılmış olabilir, "
                          "brokerda elle kontrol edin")
_CANCELLED_CONNECT = "bağlantı isteği yanıt gelmeden kesildi"
EDIT_REPROCESS_MAX_AGE_SEC = 900.0  # an edit turning a non-signal message into a signal is re-read this long
SYNC_WAIT_AFTER_CONNECT_SEC = 30.0  # _owed_after_connect waits this long for one trade's sync of an optional broker
MSG_OUTCOME_MAX = 2000              # remembered confirmation outcomes per chat
MSG_OUTCOME_TTL_DAYS = 14
TP_MATCH_REL_TOL = 0.005            # a broker's filled TP price (tick-rounded) vs the trade's level

_CONF_STATUS_TR = {
    ConfirmationStatus.PENDING: "beklemede",
    ConfirmationStatus.APPROVED: "onaylandı",
    ConfirmationStatus.REJECTED: "iptal edildi",
    ConfirmationStatus.EXPIRED: "süresi doldu",
    ConfirmationStatus.SUPERSEDED: "yerine düzeltilmiş hali gönderildi",
}
_POS_STATUS_TR = {
    PositionStatus.PENDING: "bekleyen emir",
    PositionStatus.OPEN: "açık",
    PositionStatus.CLOSED: "kapalı",
    PositionStatus.CANCELLED: "iptal",
    PositionStatus.FAILED: "hata",
}
_ACTIVE_TRADE_TR = {
    TradeStatus.OPENING: "gönderiliyor",
    TradeStatus.PENDING: "bekleyen emir",
    TradeStatus.OPEN: "açık",
}


# --------------------------------------------------------------------------- #
# Small value types
# --------------------------------------------------------------------------- #
@dataclass
class Evaluation:
    """What the engine would do with one parsed action."""

    kind: ConfKind
    action: ParsedAction
    plan: TradePlan | ManagementPlan | None
    issues: list[ValidationIssue]
    market_price: float | None = None
    trade: TradeRecord | None = None
    ignored: str | None = None     # management for a trade that is already over: why it is ignored (Turkish)
    # open: every issue is a doubt about the signal's own reading (low confidence, no target...), none about existing
    # trades or questions (a repost, the same message): an account set to confirm_open: false may take it at once
    reading_doubt_only: bool = False

    @property
    def automatic(self) -> bool:
        return self.plan is not None and not self.issues and self.kind != "incomplete"


@dataclass
class BrokerOutcome:
    broker: str
    # partial: applied, adapter reported a problem. late: the broker has not answered within LEG_DEADLINE_SEC
    # (its leg goes on in the background). filtered: the broker's allowed_assets does not list the asset.
    kind: Literal["ok", "partial", "unsupported", "skipped", "error", "late", "filtered"]
    text: str                                # HTML line for the owner
    position: BrokerPosition | None = None
    benign: bool = False                     # an intended skip (e.g. no-hedge rule): not an alarming failure
    sent: bool = False                       # an order request went to the broker (it may exist there, whatever came back)
    size_capped: bool = False                # larger than the planned size, but limited (risk.max_size_multiple)
    busy: bool = False                       # not tried: the account's earlier order was still unanswered
    # management: the change could not be applied now and is remembered on the position (MANAGE_WANTED); the bot
    # applies it later (when the broker is connected / answers again) and tells the owner then
    deferred: bool = False
    # open: the order request went out and its answer was lost - the order may or may not exist at the broker
    unknown: bool = False
    # deferred: why it could not be applied now - "not_connected", "no_answer" (no answer / the answer was lost),
    # "refused" (the broker answered with a refusal) or "error" (something else): the owner is told which
    deferred_why: str | None = None
    # unknown, and cut off at a point nobody knows (a cancelled leg task): its order request may or may not have gone
    # out ("emir gönderilmiş olabilir", never "emir gönderildi"); ``sent`` stays True (it may exist there)
    cut_off: bool = False
    # open: the adapter refused the call before sending anything because the account is not connected or its link
    # is known down (BrokerUnavailableError): nothing exists there (an optional broker's miss may be caught up)
    unavailable: bool = False
    # management: deliberately not applied as the trader wrote it (tp_at_r: his close held while the position waits
    # for its fixed target) - the instruction counts as handled; the report says what was kept
    held: bool = False


@dataclass
class _OpenFlow:
    """Shared by the broker legs of one open (or management) flow. ``released``: the flow has finished and no
    longer holds the trade lock for its legs; a leg that is still running (a late one) takes the lock itself to
    write. ``blocked``: brokers whose leg waits for an earlier leg of the same account that is already late
    (it cannot answer within any grace either: the flow does not wait for it)."""

    released: bool = False
    blocked: set[str] = field(default_factory=set)


class _IntoEnded(Exception):
    """An approval was to add the other accounts to the early accounts' trade (confirm_open: false), and that trade has
    ended meanwhile (found under its lock, right before the orders): nothing was sent."""

    def __init__(self, trade: TradeRecord | None) -> None:
        super().__init__(f"trade {trade.id if trade is not None else '?'} ended")
        self.trade = trade


@dataclass
class _Fire:
    """Why a waiting virtual entry is sent now (:meth:`Engine._virtual_fire`), and its texts for the owner (HTML).
    ``mode``: "touch" (the reference exchange touched the level), "reference" (the reference account's leg
    filled), "price" (the reference account has no waiting entry in the trade: its own live price reached the
    level)."""

    mode: str
    what: str               # what happened ("tetik seviyesine gelindi (Binance 73000)"): the paused notice
    busy_what: str          # ... in the notice that the account is still busy with another order
    busy_tail: str          # what happens once it has answered
    done: str               # start of the "not opened" / "answer lost" notices
    seen: str               # start of the "account unreachable, tried again" notice
    retry_tail: str         # how it is tried again
    head: str               # the "opened" headline after "—"
    ref_price: float | None = None      # the reference exchange's reading it triggered on (touch)
    log: dict[str, Any] = field(default_factory=dict)


@dataclass
class _LateLeg:
    """One broker's part of an open flow that had not answered by its deadline (LEG_DEADLINE_SEC; an optional
    broker: OPTIONAL_LEG_GRACE_SEC)."""

    trade_id: int
    broker: str
    label: str                               # "#12 EUR LONG" (plain text)
    task: asyncio.Task[Any]                  # the leg itself: never cancelled
    announced: asyncio.Event = field(default_factory=asyncio.Event)   # the flow's own report has been sent
    close_on_arrival: str | None = None      # Turkish reason: close / cancel its position as soon as it is known
    # changes made to the trade meanwhile that no broker took (not applied to this leg either), in plain Turkish
    missed: list[str] = field(default_factory=list)
    # changes made to the trade meanwhile (applied to its other brokers, or owed to them): applied to this leg's
    # position as soon as it is known (see _book_late_leg)
    missed_plans: list[ManagementPlan] = field(default_factory=list)
    catch_up: asyncio.Task[Any] | None = None    # the task applying ``missed_plans`` (started by _book_late_leg)
    # an optional broker's position closed on arrival: the task closing it (started by _book_late_leg, under that
    # position's lock only), why, and the position it closes
    closer: asyncio.Task[BrokerOutcome] | None = None
    closer_why: str = ""
    closer_pos: BrokerPosition | None = None
    # the open of a missed signal on an optional broker that the owner approved afterwards (Engine catch-up): it is
    # watched like a late leg from the start (changes of the trade meanwhile reach it), reported in its own words
    reopen: bool = False
    approval: str = "onayınızla"             # a reopen: who approved it, as its notice says
    raw_symbol: str | None = None            # the signal's symbol as written (a miss of this leg is caught up with it)


@dataclass
class _LateManage:
    """One optional broker's part of a management flow that had not answered within OPTIONAL_LEG_GRACE_SEC."""

    trade_id: int
    broker: str
    label: str                               # "#12 EUR LONG" (plain text)
    task: asyncio.Task[Any]                  # the leg itself: never cancelled
    flow_ok: bool                            # the flow applied the plan on another broker (trade fields updated)
    announced: asyncio.Event = field(default_factory=asyncio.Event)   # the flow's own report has been sent
    what: str = ""                           # the instruction in plain Turkish (the plan's summary)


@dataclass
class _IncompleteWatch:
    chat_id: int
    action: ParsedAction
    message_ids: list[int]
    deadline: datetime
    task: asyncio.Task[None] | None = None
    route: TopicRoute | None = None


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def asset_of(action: ParsedAction) -> tuple[str | None, str | None, MarketType | None]:
    """Canonical (base, quote, market_type) of an action, like the validator derives them."""
    base = canonical_asset(action.base_asset) if action.base_asset and action.base_asset.strip() else None
    quote = action.quote_asset.strip().upper() if action.quote_asset and action.quote_asset.strip() else None
    market_type = action.market_type
    if action.symbol:
        s_base, s_quote, s_type = normalize_symbol(action.symbol)
        if base is None:
            base = s_base
        if s_base is not None and s_base == base:
            quote = quote or s_quote
            market_type = market_type or s_type
    return base, quote, market_type


def managed_asset(action: ParsedAction) -> tuple[str | None, str | None, MarketType | None]:
    """:func:`asset_of` for a management instruction. The open-trades context gives the model a trade's base
    asset and its quote separately (``TradeRecord.summary``), but the trader writes the pair as one word and
    the model may return that word as ``base_asset`` ("GBPUSD"): it is split into base and quote here. Only a
    name that normalises to a forex / CFD pair is split; every other name (a coin, "BTCUSDT") is left exactly
    as :func:`asset_of` gives it."""
    base, quote, market_type = asset_of(action)
    if base:
        p_base, p_quote, p_type = normalize_symbol(base)
        if p_base and p_quote and p_base != base and p_type in (MarketType.FOREX, MarketType.CFD):
            return p_base, quote or p_quote, market_type or p_type
    return base, quote, market_type


def merge_issues(*groups: list[ValidationIssue]) -> list[ValidationIssue]:
    """Concatenate, dropping exact duplicates (same code + text)."""
    seen: set[tuple[str, str]] = set()
    out: list[ValidationIssue] = []
    for group in groups:
        for issue in group:
            key = (issue.code, issue.message_tr)
            if key not in seen:
                seen.add(key)
                out.append(issue)
    return out


def _issue(code: str, text: str, blocking: bool = False) -> ValidationIssue:
    return ValidationIssue(code=code, message_tr=text, blocking=blocking)


def _same_price(a: float, b: float) -> bool:
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12)


def _distance_pct(a: float, ref: float) -> float:
    return abs(a - ref) / ref * 100.0 if ref else math.inf


def near_entry(price: float, entry: float, stop: float | None, risk: Any) -> bool:
    """Is ``price`` close enough to ``entry`` to enter at market? The validator's rule for market entries
    (``validator._near_entry``; kept in step by a test): within ``risk.market_entry_tolerance_pct`` percent of
    the entry or, when ``risk.market_entry_tolerance_r`` is set and the stop is known, within that fraction of
    the entry-to-stop distance."""
    if _distance_pct(price, entry) <= risk.market_entry_tolerance_pct:
        return True
    tolerance_r = getattr(risk, "market_entry_tolerance_r", None)
    if tolerance_r is None or stop is None:
        return False
    return abs(price - entry) <= tolerance_r * abs(entry - stop) * (1.0 + 1e-9)


def _qty(x: float | None) -> str:
    return fmt_price(x) if x is not None else "—"


def _money(x: float) -> str:
    return f"{x:,.2f}".replace(",", " ")


def _over_limit_figures(limit: float, total: float) -> tuple[str, str, str]:
    """(limit, total, excess = total - limit) as money texts for a refusal (``total`` is above ``limit``), with the
    fewest decimals - at least 2 - at which the limit and the total differ and the excess does not read 0. A
    refusal must never read "sınır 300.00 ... = 300.00": 9 999.99 USD at 3 % is 299.9997, so it reads 299.9997 and
    300.0000 (0.0003 over)."""
    excess = total - limit
    texts = (_money(limit), _money(total), _money(excess))
    for places in range(2, 9):
        texts = tuple(f"{x:,.{places}f}".replace(",", " ") for x in (limit, total, excess))   # type: ignore[assignment]
        if texts[0] != texts[1] and float(texts[2].replace(" ", "")) > 0:
            break
    return texts


def _accounts(names: list[str]) -> str:
    """HTML: "binance hesabında", "binance ve breakout hesaplarında", "a, b ve c hesaplarında"."""
    shown = [esc(n) for n in dict.fromkeys(names)]
    if len(shown) == 1:
        return f"{shown[0]} hesabında"
    return f"{', '.join(shown[:-1])} ve {shown[-1]} hesaplarında"


def _names(names: list[str]) -> str:
    """HTML: "tickmill", "fx ve tickmill", "a, b ve c"."""
    shown = [esc(n) for n in dict.fromkeys(names)]
    return shown[0] if len(shown) == 1 else f"{', '.join(shown[:-1])} ve {shown[-1]}"


def _unknown_open_text(names: list[str], maybe: list[str] | None = None) -> str:
    """HTML: an order request of these brokers went out and its answer was lost (BrokerOutcome.unknown): never
    "açılmadı" / "açılamadı", nobody knows whether the order exists. Brokers also in ``maybe`` were cut off where the
    request may or may not have gone out (a cancelled leg task, BrokerOutcome.cut_off): "emir gönderilmiş olabilir"."""
    cut = [n for n in dict.fromkeys(maybe or []) if n in names]
    sent = [n for n in dict.fromkeys(names) if n not in cut]
    parts = [f"emir gönderildi ama sonucu alınamadı; {_accounts(sent)} açılıp açılmadığı bilinmiyor, kontrol edin"
             ] if sent else []
    if cut:
        parts.append(f"emir gönderilmiş olabilir; {_accounts(cut)} açılıp açılmadığı bilinmiyor, kontrol edin")
    return "; ".join(parts)


def _unknown_of(outcomes: list[BrokerOutcome]) -> tuple[list[str], list[str]]:
    """(brokers whose open outcome is unknown, those of them that may not even have sent the order)."""
    return ([o.broker for o in outcomes if o.unknown], [o.broker for o in outcomes if o.unknown and o.cut_off])


def _note_kind(o: BrokerOutcome) -> str:
    """How a broker's open outcome is kept in the trade's note: "unknown" (the order went out and its answer was
    lost: it may exist there), "maybe" (cut off where it may or may not have gone out), else the outcome kind."""
    if o.unknown:
        return "maybe" if o.cut_off else "unknown"
    return o.kind


def _note_unknown(note: str | None) -> tuple[list[str], list[str]]:
    """From a trade's note: (brokers whose open outcome is unknown, those of them that may not have sent it).
    (monitor.note_unknown: the closing summary reads the note too.)"""
    return note_unknown(note)


class _LevelRefused(BrokerError):
    """The engine itself refused a stop level (none known, or on the wrong side of the live price): a decision on the
    price of that moment, not an outage. Not remembered for a later try (MANAGE_WANTED) when it comes with the
    trader's instruction; a later try of an owed change that meets it is tried again later."""


class _ReduceHeld(BrokerError):
    """The engine itself did not send a partial close to an exchange account: an earlier one may have gone through and
    the venue cannot tell now (see Engine._venue_reduce_check). Owed and tried again after the next venue read."""


# A broker call that got no answer (as opposed to an answer that refused it): its error type or one of its causes...
_NO_ANSWER_TYPES = frozenset({"TimeoutError", "TimeoutException", "TerminalTimeoutError", "NetworkError",
                              "RequestTimeout", "CancelledError", "NotSynchronizedException", "NotConnectedException"})
# ... or the adapters' own words for it (a MetaApi error re-raised without its cause, the link check before a call)
_NO_ANSWER_MARKS = ("yanıt vermedi", "yanıt gelmedi", "yanıt alınamadı", "yanıt vermeden", "timed out", "timeout",
                    "zaman aşımı", "bağlantı kopuk", "bağlantısı kopuk", "bağlantısı yok")
# The venue's clear refusals that ccxt files under NetworkError because they can be retried: a request stamped outside
# the venue's time window (InvalidNonce: binance -1021) and a rate limit or ban (DDoSProtection: ccxt 4.5.92 raises it
# for binance's HTTP 418 / 429, -1003 / -1015). The same two classes (and their subclasses) that the binance adapter
# words "reddedildi" (ccxt_broker._unclear); in the error's chain they make it a refusal, never "no answer".
_REFUSAL_TYPES = frozenset({"InvalidNonce", "DDoSProtection"})


def no_answer(exc: BaseException) -> bool:
    """True when the broker gave no answer to the call (a timeout, a link that broke on the way, an answer that was
    lost) rather than an answer that refused it: read from the error's type and causes, the MetaApi adapter's
    ``no_answer`` flag, base.outcome_unknown and the adapters' wording. An adapter's own OrderOutcomeUnknownError in
    the chain is always "no answer"; otherwise a refusal of the venue in the chain (_REFUSAL_TYPES) wins over every
    other sign, as in the adapter's wording."""
    chain: list[BaseException] = []
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        chain.append(cur)
        cur = cur.__cause__ or cur.__context__
    if any(isinstance(c, OrderOutcomeUnknownError) for c in chain):
        return True
    if any(k.__name__ in _REFUSAL_TYPES for c in chain for k in type(c).__mro__):
        return False
    if any(getattr(c, "no_answer", False) or any(k.__name__ in _NO_ANSWER_TYPES for k in type(c).__mro__)
           for c in chain):
        return True
    text = str(exc).lower()
    return outcome_unknown(exc) or any(mark in text for mark in _NO_ANSWER_MARKS)


def _owed_why(exc: BaseException) -> str:
    """BrokerOutcome.deferred_why of a change that is owed because of ``exc``."""
    if isinstance(exc, _ReduceHeld):
        return "error"                      # (the bot held it itself: neither a refusal nor a lost answer)
    if no_answer(exc):
        return "no_answer"
    return "refused" if isinstance(exc, BrokerError) else "error"


def is_transient_parse_error(err: BaseException) -> bool:
    """Network / timeout / rate-limit / 5xx: worth retrying. Uses ``err.transient`` if present,
    else the chained cause (llm_parser raises ParserError ``from`` the SDK exception)."""
    flag = getattr(err, "transient", None)
    if isinstance(flag, bool):
        return flag
    cause = err.__cause__ or err.__context__
    if cause is None:
        return False
    try:
        import anthropic

        if isinstance(cause, (anthropic.APIConnectionError, anthropic.RateLimitError, anthropic.InternalServerError)):
            return True       # APITimeoutError is an APIConnectionError
        if isinstance(cause, anthropic.APIStatusError):
            return int(getattr(cause, "status_code", 0) or 0) >= 500
    except ImportError:  # pragma: no cover
        pass
    return isinstance(cause, (TimeoutError, asyncio.TimeoutError, ConnectionError))


def _excerpt(msgs: list[StoredMessage]) -> str:
    parts: list[str] = []
    for m in msgs:
        text = (m.text or "").strip()
        if m.media_path or m.media_type:
            text = ("[görsel] " + text).strip()
        if text:
            parts.append(text)
    joined = " | ".join(parts) or "(boş)"
    return joined if len(joined) <= EXCERPT_CHARS else joined[: EXCERPT_CHARS - 1] + "…"


def broker_risk_amount(broker: Broker, equity: float, plan: TradePlan) -> float:
    """Money to risk at the stop on ``broker``: a fixed ``risk_usd`` per R when the broker sets one,
    otherwise risk_pct of equity; both scaled by the broker's risk_multiplier."""
    multiplier = float(getattr(broker.config, "risk_multiplier", 1.0) or 1.0)
    fixed = getattr(broker.config, "risk_usd", None)
    if fixed:
        return float(fixed) * plan.risk_r * multiplier
    return sizing.risk_amount(equity, plan.risk_pct, multiplier)


DEFAULT_MAX_SIZE_MULTIPLE = 2.0        # RiskConfig.max_size_multiple when the config does not carry the field


def rounding_headroom(broker: Broker) -> float:
    """How much more than its target risk a size of ``broker`` may lose at the stop through its lot rounding:
    1 for "down" (the default: never more), LOT_ROUNDING_MAX_OVERSHOOT for "nearest" (sizing.round_quantity)."""
    if str(getattr(broker.config, "lot_rounding", "down") or "down") == "nearest":
        return sizing.LOT_ROUNDING_MAX_OVERSHOOT
    return 1.0


def max_rounded_risk(broker: Broker, amount: float) -> float:
    """The most a size of ``broker`` sized for ``amount`` may lose at the stop through its lot rounding: ``amount``
    for "down", x LOT_ROUNDING_MAX_OVERSHOOT for "nearest", + lot_rounding_max_over for "up"."""
    if (str(getattr(broker.config, "lot_rounding", "down") or "down") == "up"
            or getattr(broker.config, "size_from_signal_entry", False) is True):
        # ("up", and a size from the signal's own entry: at most lot_rounding_max_over above, see _signal_entry_size)
        over = getattr(broker.config, "lot_rounding_max_over", None)
        over = float(over) if isinstance(over, (int, float)) and math.isfinite(over) and over >= 0 \
            else sizing.DEFAULT_LOT_ROUNDING_MAX_OVER
        return amount + over
    return amount * rounding_headroom(broker)


def market_sizing_entry(
    side: Side, live_entry: float, stop: float, signal_entry: float | None,
    max_multiple: Any = DEFAULT_MAX_SIZE_MULTIPLE,
) -> tuple[float, bool]:
    """(entry price to SIZE a market order with, was the size limited?).

    A size is risk / |entry - stop|: sized on a live price that has moved most of the way from the signal's
    entry to the stop, the position would be many times the planned one. So it is never larger than
    ``max_multiple`` times the size implied by the signal's own entry-to-stop distance: when the live price is
    closer to the stop than that distance / ``max_multiple``, the size is computed as if the entry were exactly
    that far from the stop, on the entry side (the money really at risk is then below the target).
    Unchanged (the live price) without a signal entry and whenever the live price is not that close.
    A ``max_multiple`` that is not a positive number counts as the default, one below 1 as 1 (the size the
    signal's own distance implies always stands), like the MetaTrader adapters read it."""
    try:
        k = float(max_multiple)
    except (TypeError, ValueError):
        k = DEFAULT_MAX_SIZE_MULTIPLE
    k = max(1.0, k) if math.isfinite(k) and k > 0 else DEFAULT_MAX_SIZE_MULTIPLE
    if not signal_entry:
        return live_entry, False
    floor = abs(signal_entry - stop) / k
    # The tiny factor keeps a price exactly on the edge from counting as "closer" through float rounding.
    if not floor > 0 or abs(live_entry - stop) >= floor * (1.0 - 1e-9):
        return live_entry, False
    return (stop + floor if side is Side.LONG else stop - floor), True


def size_cap_warning(risk_amount: float, live_entry: float, sizing_entry: float, stop: float, currency: str,
                     *, real: float | None = None, target: float | None = None) -> str:
    """Owner text for a size limited by :func:`market_sizing_entry`, with about what is really at risk: ``real``
    when the caller knows it (the engine: :func:`capped_real_risk`, the quantity really sent), else ``risk_amount``
    scaled from the sizing entry to the live one. ``target``: the planned risk (default ``risk_amount``), only to
    say whether the real risk is below it."""
    if real is None:
        real = risk_amount * abs(live_entry - stop) / abs(sizing_entry - stop)
    goal = risk_amount if target is None else target
    money = f"{_money(real)} {currency}".strip()
    where = "hedefin altında" if real < goal * (1.0 - 1e-9) else f"hedef {_money(goal)} {currency}".strip()
    return f"Fiyat stopa çok yakın olduğu için miktar sınırlandı; gerçek risk ~{money} ({where})."


def capped_real_risk(size: SizingResult, contract_size: float, quote: str | None, currency: str | None,
                     live_entry: float, sizing_entry: float, stop: float) -> float:
    """What the quantity really sent (``size``, sized as if entered at ``sizing_entry``, see
    :func:`market_sizing_entry`) loses at its stop when entered at ``live_entry``. ``size.est_loss_at_sl`` is that
    quantity's loss from ``sizing_entry`` (rounded down to the broker's step, the broker's fee estimate included when
    it counts fees): the price move between the two entries is taken off, in the account currency when the
    instrument is quoted in it (exact up to the fee estimate's own dependence on the price); otherwise the loss is
    scaled by the two stop distances. Without a loss from the sizer: the target, scaled the same way."""
    loss = size.est_loss_at_sl
    if not (math.isfinite(loss) and loss > 0):
        loss = size.risk_amount
    if (quote and currency and quote.strip().upper() == currency.strip().upper()
            and math.isfinite(contract_size) and contract_size > 0):
        real = loss - size.quantity * contract_size * abs(sizing_entry - live_entry)
        if real > 0:
            return real
    return loss * abs(live_entry - stop) / abs(sizing_entry - stop)


def initial_risk_basis(size: SizingResult, contract_size: float, quote: str | None, currency: str | None,
                       live_entry: float, sizing_entry: float, stop: float) -> dict[str, float] | None:
    """What goes into ``pos.data[INITIAL_RISK]`` at the open (read by monitor.position_result_r for the closing
    headline only; nothing that sizes, checks or sends an order reads it): {"loss": the money the quantity really
    sent loses at the stop it was sized for, by the price move alone, "quantity": that quantity}; None when the
    sizer gave no such figure (then the position has no result in R: the target ``risk_amount`` is never used
    instead).

    The loss is the broker's own ``est_loss_at_sl`` - the quantity after the rounding to the lot step, a raise to
    the minimum lot or a cut for margin, in the account currency as the broker converts it - without the fee
    estimate the broker counts into it (``est_fees_at_sl``): the trader's R is a price distance, and the fees
    really paid are in the realized result it is compared with (counted on both sides, a clean 2R would read
    less than +2R). It is brought from the sizing entry to the live one when the engine limited the size, the
    way the owner's warning about that is computed (:func:`capped_real_risk`). Never raises."""
    try:
        loss, fees, quantity = float(size.est_loss_at_sl), float(size.est_fees_at_sl), float(size.quantity)
        if not (math.isfinite(loss) and loss > 0 and math.isfinite(quantity) and quantity > 0
                and math.isfinite(fees) and 0 <= fees < loss):
            return None
        by_price = size.model_copy(update={"est_loss_at_sl": loss - fees})
        real = float(capped_real_risk(by_price, contract_size, quote, currency, live_entry, sizing_entry, stop))
        if not (math.isfinite(real) and real > 0):
            return None
        return {"loss": real, "quantity": quantity}
    except Exception:           # (a figure for a text: it must never stand in the way of saving an opened position)
        logger.exception("Initial risk of the opened position could not be computed")
        return None


def price_multiplier(extra: dict[str, Any] | None) -> float:
    """Exchange price / signal price (1000 when the signal says PEPE and the venue trades 1000PEPE)."""
    try:
        m = float((extra or {}).get("price_multiplier") or 1.0)
    except (TypeError, ValueError):
        return 1.0
    return m if math.isfinite(m) and m > 0 else 1.0


def shift_price(price: float, offset: dict[str, Any] | None) -> float:
    """Signal-scale-adjusted ``price`` moved onto an offset broker: additive ``+ value`` / ratio ``* value``."""
    if not offset:
        return price
    value = float(offset["value"])
    return price * value if offset.get("mode") == "ratio" else price + value


def unshift_price(price: float, offset: dict[str, Any] | None) -> float:
    """Inverse of :func:`shift_price` (broker price -> the signal's chart price)."""
    if not offset:
        return price
    value = float(offset["value"])
    if offset.get("mode") == "ratio":
        return price / value if value else price
    return price - value


def stored_offset(data: dict[str, Any] | None) -> dict[str, Any] | None:
    """The price offset kept on a broker position (``data["price_offset"]``) or None; never raises."""
    off = (data or {}).get("price_offset")
    if not isinstance(off, dict) or off.get("mode") not in ("additive", "ratio"):
        return None
    try:
        v = float(off["value"])
    except (KeyError, TypeError, ValueError):
        return None
    return {"mode": off["mode"], "value": v} if math.isfinite(v) else None


def offset_text(offset: dict[str, Any]) -> str:
    v = round(float(offset["value"]), 6)
    return f"fark {v:+} uygulandı" if offset["mode"] == "additive" else f"oran x{v} uygulandı"


def shifted_take_profits(tps: list[TakeProfit], offset: dict[str, Any] | None) -> list[TakeProfit]:
    if not offset:
        return tps
    return [TakeProfit(price=shift_price(tp.price, offset), close_fraction=tp.close_fraction) for tp in tps]


def scaled_take_profits(tps: list[TakeProfit], m: float) -> list[TakeProfit]:
    return [TakeProfit(price=tp.price * m, close_fraction=tp.close_fraction) for tp in tps]


def filled_tp_prices(pos: BrokerPosition) -> list[float]:
    """Take-profit prices (signal scale) that already filled on this broker position, from adapter data:
    ccxt ``tp_order_ids`` / paper ``tps`` (status "filled"), MetaTrader legs closed by their TP and
    emulated netting TPs marked done."""
    d = pos.data or {}
    raw: list[Any] = []
    for key in ("tp_order_ids", "tps"):
        for tp in d.get(key) or []:
            if isinstance(tp, dict) and tp.get("status") == "filled":
                raw.append(tp.get("price"))
    for leg in d.get("legs") or []:
        if isinstance(leg, dict) and leg.get("state") == "closed" and leg.get("reason") == "tp":
            raw.append(leg.get("tp"))
    for e in d.get("emulated_tps") or []:
        if isinstance(e, dict) and e.get("done"):
            raw.append(e.get("price"))
    mult = price_multiplier(d)
    offset = stored_offset(d)
    out: list[float] = []
    for p in raw:
        try:
            v = float(p)
        except (TypeError, ValueError):
            continue
        if math.isfinite(v) and v > 0:
            out.append(unshift_price(v, offset) / mult)
    return out


def _match_levels(levels: list[float], filled: list[float]) -> list[bool]:
    """Which of ``levels`` filled: each filled price marks its nearest level (within TP_MATCH_REL_TOL)."""
    hit = [False] * len(levels)
    for f in filled:
        best: int | None = None
        for i, lv in enumerate(levels):
            if lv > 0 and abs(lv - f) / lv <= TP_MATCH_REL_TOL and (best is None or abs(lv - f) < abs(levels[best] - f)):
                best = i
        if best is not None:
            hit[best] = True
    return hit


def tp_progress(trade: TradeRecord, positions: list[BrokerPosition]) -> tuple[list[bool], float | None]:
    """(hit flag per current TP level on any broker, share of the filled size still open or None)."""
    filled = [f for p in positions for f in filled_tp_prices(p)]
    hit = _match_levels([tp.price for tp in trade.current_take_profits], filled)
    shares = [p.remaining_quantity / p.filled_quantity for p in positions
              if p.status is PositionStatus.OPEN and p.filled_quantity > 0]
    return hit, (max(shares) if shares else None)


_REF_LABELS = {"binanceusdm": "Binance", "binance": "Binance", "bybit": "Bybit", "okx": "OKX", "bitget": "Bitget"}
VIRTUAL_NOTE_THROTTLE_SEC = 1800.0     # same reference-outage warning is not repeated within this
# A reference_broker account's price that could not be read (not connected, no such symbol, no quote) is not read
# again for this long by the same waiting entry (the owner's own account: no call into it on every 2 s look then)
REFERENCE_PRICE_RETRY_SEC = 60.0


def ref_label(ref_id: str) -> str:
    return _REF_LABELS.get(ref_id.lower(), ref_id)


def pos_status_text(pos: BrokerPosition) -> str:
    """Turkish position status; a waiting virtual entry is "bekleyen (sanal tetik)"."""
    if is_virtual_pending(pos):
        return "bekleyen (sanal tetik)"
    return _POS_STATUS_TR.get(pos.status, pos.status.value)


def is_crypto_plan(plan: TradePlan, route_kind: str | None = None) -> bool:
    """Is ``plan`` a crypto plan, i.e. one the price offset and the virtual trigger apply to (its levels come
    from a chart of the reference exchange)? Decided by the kind of the plan's forum route (``route_kind``):
    "fx": never; "crypto": always, unless the plan itself says forex / CFD; "any" (a topic of coins, currency
    pairs, metals and indices): a perpetual plan, or an untyped / spot one that is not a currency / metal /
    index (:func:`fx_like`: an untyped "EUR" or "XAU" uses its levels as they are, "XAU" quoted in USDT comes
    from a crypto exchange's chart and is shifted); no route (None): only an untyped or perpetual plan."""
    if route_kind == "fx":
        return False
    if route_kind == "crypto":
        return plan.market_type not in (MarketType.FOREX, MarketType.CFD)
    if route_kind == "any":
        return plan.market_type is MarketType.PERP or (
            plan.market_type in (None, MarketType.SPOT) and not fx_like(plan.base_asset, None, plan.quote_asset))
    return plan.market_type in (None, MarketType.PERP)


def virtual_entry_wanted(broker: Broker, plan: TradePlan, route_kind: str | None = None) -> bool:
    """True when ``plan`` is a crypto LIMIT entry on a broker set to ``entry_trigger: reference_touch``.
    ``route_kind``: kind of the plan's forum route ("crypto" / "fx" / "any"; None: no route), see
    :func:`is_crypto_plan`."""
    cfg = broker.config
    return (
        getattr(cfg, "entry_trigger", "broker_limit") == "reference_touch"
        and bool(getattr(cfg, "reference_exchange", None))
        and plan.entry_type is EntryType.LIMIT
        and bool(plan.entry_price)
        and is_crypto_plan(plan, route_kind)
    )


def own_touch_wanted(broker: Broker, plan: TradePlan) -> bool:
    """True when ``plan`` is a LIMIT entry (crypto or forex / CFD alike) on a MetaTrader broker set to
    ``entry_trigger: own_touch``: no broker order; the entry waits for that account's OWN live price to reach the
    level (a virtual entry carrying ``data["reference_broker"]`` = the account itself, see _reference_broker_check)."""
    return (
        getattr(broker.config, "entry_trigger", "broker_limit") == "own_touch"
        and plan.entry_type is EntryType.LIMIT
        and bool(plan.entry_price)
    )


def own_touch_entry(pos: BrokerPosition) -> bool:
    """A waiting virtual entry that watches its own account's price (``entry_trigger: own_touch``)."""
    return str((pos.data or {}).get("reference_broker") or "") == pos.broker


def broker_virtual_wanted(broker: Broker, plan: TradePlan, route_kind: str | None = None) -> bool:
    """True when ``plan`` is a forex / CFD LIMIT entry (not a crypto plan for its route, :func:`is_crypto_plan`) on a
    broker with ``reference_broker``: no broker order; the entry waits for that other account's leg of the trade to
    fill (a virtual entry carrying ``data["reference_broker"]``)."""
    cfg = broker.config
    return (
        bool(getattr(cfg, "reference_broker", None))
        and plan.entry_type is EntryType.LIMIT
        and bool(plan.entry_price)
        and not is_crypto_plan(plan, route_kind)
    )


FIXED_TP = "fixed_tp"      # BrokerPosition.data: the basis of a tp_at_r account's targets (see fixed_r_targets)
CLOSE_HELD = "close_held"  # BrokerPosition.data: the trader's close was held there (tp_at_r_from): over for him


def fixed_r_basis(cfg: Any, side: Side, entry: float, size: SizingResult, sizing_entry: float, sizing_stop: float,
                  signal_entry: float | None, signal_stop: float | None) -> dict[str, float] | None:
    """``tp_at_r``: what this account's targets are measured in (venue scale and offset), or None (not set / nothing
    usable). R is MONEY, the account's own (the owner, 24.11: "R miktarını hesabın bakiyesine göre ölç"): ``money`` =
    the risk amount the size was computed for (fx2: 1,000 USD), ``unit`` = what the quantity really sent makes per
    1.0 of price (its loss at the stop by the price move alone / that distance), ``fees`` = the broker's fee estimate
    for it (counted, so that the balance gains the full R). Which of the trader's targets are moved is decided in
    HIS R, on his chart (``sig_entry`` / ``sig_dist``: the signal's entry and stop; without an entry this account's)."""
    r = getattr(cfg, "tp_at_r", None)
    if not r:
        return None
    dist = abs(sizing_entry - sizing_stop)
    try:
        money, fees = float(size.risk_amount), float(size.est_fees_at_sl)
        loss = float(size.est_loss_at_sl) - fees
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(entry) and entry > 0 and math.isfinite(dist) and dist > 0 and math.isfinite(money)
            and money > 0 and math.isfinite(loss) and loss > 0 and math.isfinite(fees) and fees >= 0):
        return None
    basis = {"r": float(r), "from": float(getattr(cfg, "tp_at_r_from", None) or 0.0), "entry": float(entry),
             "money": money, "unit": loss / dist, "fees": fees, "long": 1.0 if side is Side.LONG else 0.0,
             "sig_entry": float(entry), "sig_dist": float(dist)}
    if signal_entry and signal_stop and math.isfinite(signal_entry) and abs(signal_entry - signal_stop) > 0:
        basis.update(sig_entry=float(signal_entry), sig_dist=float(abs(signal_entry - signal_stop)))
    return basis


def fixed_r_price(basis: dict[str, Any]) -> float:
    """The ``tp_at_r`` target's price of ``basis``: where the position has made ``r`` x its R in money, fees paid."""
    move = (float(basis["r"]) * float(basis["money"]) + float(basis.get("fees") or 0.0)) / float(basis["unit"])
    return float(basis["entry"]) + (move if basis.get("long") else -move)


def fixed_r_targets(tps: list[TakeProfit], basis: dict[str, Any]) -> list[TakeProfit]:
    """The trader's targets ``tps`` (venue scale) for a ``tp_at_r`` account: each at ``from`` R or farther in HIS R is
    moved to the ``r`` R target (its share kept: as many targets as he gives, so that a later change of his maps onto
    the same legs of a MetaTrader account); nearer ones stay. Nearest first. None given: that one target alone."""
    target = fixed_r_price(basis)
    if not tps:
        return [TakeProfit(price=target, close_fraction=1.0)]
    long = bool(basis.get("long"))
    ref, dist, low = float(basis["sig_entry"]), float(basis["sig_dist"]), float(basis.get("from") or 0.0)
    out: list[TakeProfit] = []
    for tp in tps:
        r = (tp.price - ref) / dist if long else (ref - tp.price) / dist
        out.append(TakeProfit(price=target if r >= low - 1e-9 else tp.price, close_fraction=tp.close_fraction))
    return sorted(out, key=lambda tp: tp.price if long else -tp.price)


def fixed_r_on(pos: BrokerPosition, basis: dict[str, Any]) -> float | None:
    """The price of ``pos``'s target that is its ``tp_at_r`` target (as the venue rounded it), or None."""
    target = fixed_r_price(basis)
    tol = 0.01 * abs(target - float(basis["entry"]))
    near = [tp.price for tp in pos.take_profits if abs(tp.price - target) <= tol]
    return near[0] if near else None


def position_r(pos: BrokerPosition, basis: dict[str, Any], quote: Quote) -> float | None:
    """How many R (money: the account's R, fees counted) ``pos`` would make if it closed now (a long at the bid, a
    short at the ask), for the size it was opened with; None when unknown."""
    entry = pos.avg_entry_price or float(basis.get("entry") or 0.0)
    unit, money = float(basis.get("unit") or 0.0), float(basis.get("money") or 0.0)
    if not (entry and unit > 0 and money > 0):
        return None
    exit_px = quote.bid if pos.side is Side.LONG else quote.ask
    if not (math.isfinite(exit_px) and exit_px > 0):
        return None
    move = exit_px - entry if pos.side is Side.LONG else entry - exit_px
    return (move * unit - float(basis.get("fees") or 0.0)) / money


def close_held(pos: BrokerPosition) -> bool:
    """The trader's close was held on this still active position (tp_at_r_from)."""
    return pos.status in ACTIVE_POSITION and isinstance((pos.data or {}).get(CLOSE_HELD), dict)


def reference_leg_filled(pos: BrokerPosition) -> bool:
    """A leg of the reference account (``reference_broker``) whose entry has filled: open, a part of it filled, or
    closed after a fill."""
    return (pos.status is PositionStatus.OPEN or pos.filled_quantity > 0
            or (pos.status is PositionStatus.CLOSED and pos.avg_entry_price is not None))


def reference_leg_never_placed(pos: BrokerPosition, ref: str) -> bool:
    """A position of the reference account ``ref`` that ended FAILED with nothing filled: that account never held the
    trade (its order was refused / could not be completed), i.e. it has no leg in it."""
    return pos.broker == ref and pos.status is PositionStatus.FAILED and not reference_leg_filled(pos)


def leg_never_held(pos: BrokerPosition) -> bool:
    """A position of an account that never held the trade, with nothing filled: its order was refused / could not be
    completed (FAILED), or it was a waiting virtual entry that ended (cancelled / failed) on its own rules - stop or
    first target passed, expiry, a refused fire. Such a row never tells another account's waiting entry that the
    trade has ended. (A resting broker limit that expired or was cancelled is CANCELLED without the virtual flag: it
    still counts.)"""
    if reference_leg_filled(pos):
        return False
    if pos.status is PositionStatus.FAILED:
        return True
    return pos.status is PositionStatus.CANCELLED and bool((pos.data or {}).get("virtual_trigger"))


def waiting_entry_text(pos: BrokerPosition, *, owner: bool) -> str:
    """What a waiting virtual entry waits for (HTML, one phrase for /pozisyonlar). ``owner`` False (the friend's view
    of his account): the reference account is never named."""
    d = pos.data or {}
    mult = price_multiplier(d)
    trig = d.get("trigger_price")
    level = fmt_price(trig / mult if trig else None)
    ref_id = str(d.get("reference_exchange") or "")
    if ref_id:
        return f"{esc(ref_label(ref_id))} fiyatı {level} seviyesine değince"
    ref = str(d.get("reference_broker") or "")
    if own_touch_entry(pos):
        return f"giriş {level} · {esc(ref)} fiyatı seviyeye gelince"
    where = (f"{esc(ref)} hesabındaki giriş dolunca (emri yoksa {esc(ref)} fiyatı seviyeye gelince)" if owner
             else "referans hesaptaki giriş dolunca ya da fiyat seviyeye gelince")
    return f"giriş {level} · {where}"


OPEN_UNKNOWN = "open_unknown"     # position data: its open order's answer was lost (it may be open at the broker)
_OUTCOME_KINDS = frozenset({"ok", "partial", "unsupported", "skipped", "error", "late", "filtered"})


def _moved(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return a is not b
    return abs(a - b) > 1e-9 * max(1.0, abs(a), abs(b))


def friend_position_events(before: BrokerPosition | None, after: BrokerPosition) -> list[str]:
    """What changed for the account's owner between two saves of a position (pure): "opened", "pending", "filled",
    "failed", "closed", "cancelled", "stop", "tp", "partial". [] for a save that changed nothing of that (a sync)."""
    active = (PositionStatus.PENDING, PositionStatus.OPEN)
    if before is None:
        return {PositionStatus.OPEN: ["opened"], PositionStatus.PENDING: ["pending"],
                PositionStatus.FAILED: ["failed"], PositionStatus.CLOSED: ["opened", "closed"]}.get(after.status, [])
    if before.status in active and after.status is PositionStatus.CLOSED:
        return ["closed"]
    if (before.status is PositionStatus.CLOSED and after.status is PositionStatus.CLOSED
            and after.realized_pnl is not None and _moved(before.realized_pnl, after.realized_pnl)):
        return ["result"]           # (the rest of a result booked after the close: the figure he was told changed)
    if before.status is PositionStatus.PENDING and after.status is PositionStatus.CANCELLED:
        return ["cancelled"]
    if before.status is PositionStatus.PENDING and after.status is PositionStatus.FAILED:
        return ["failed"]
    if before.status is PositionStatus.OPEN and after.status is PositionStatus.FAILED:
        return ["broken"]
    if after.status not in active:
        return []
    events = []
    if before.status is PositionStatus.PENDING and after.status is PositionStatus.OPEN:
        # (the fill says its own stop and targets: a virtual entry's levels move to the broker's scale right then,
        # which is no change of the trader's)
        return ["filled"]
    if _moved(before.stop_loss, after.stop_loss):
        events.append("stop")
    if [round(tp.price, 10) for tp in before.take_profits] != [round(tp.price, 10) for tp in after.take_profits]:
        events.append("tp")
    if (before.status is PositionStatus.OPEN and after.status is PositionStatus.OPEN
            and after.remaining_quantity < before.remaining_quantity * (1.0 - 1e-9)):
        events.append("partial")
    return events


def friend_position_text(trade: TradeRecord, before: BrokerPosition | None, after: BrokerPosition,
                         events: list[str], currency: str = "") -> str:
    """The friend's message about HIS position (HTML): this account only, never another one."""
    label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()}"
    name = esc(after.broker)
    tps = " / ".join(fmt_price(tp.price) for tp in after.take_profits) or "yok"
    lines: list[str] = []
    for event in events:
        if event == "opened":
            size = after.remaining_quantity if after.status is PositionStatus.OPEN else after.quantity
            lines.append(f"✅ {label} {name} hesabınızda açıldı: {_qty(size)} {esc(after.broker_symbol)}"
                         + (f", giriş ~{fmt_price(after.avg_entry_price)}" if after.avg_entry_price else "")
                         + f", stop {fmt_price(after.stop_loss)}, hedef {tps}")
        elif event == "pending":
            lines.append(f"⏳ {label} {name} hesabınızda bekliyor ({pos_status_text(after)}): stop "
                         f"{fmt_price(after.stop_loss)}, hedef {tps}")
        elif event == "filled":
            lines.append(f"✅ {label} {name}: giriş emri doldu"
                         + (f", giriş ~{fmt_price(after.avg_entry_price)}" if after.avg_entry_price else "")
                         + f", stop {fmt_price(after.stop_loss)}, hedef {tps}")
        elif event == "failed" and ((after.data or {}).get(OPEN_UNKNOWN)
                                    or OUTCOME_UNKNOWN_MARK in str(after.error or "")):
            lines.append(f"⚠️ {label} {name}: açılış emri gönderildi ama sonucu bilinmiyor; emir açılmış olabilir. "
                         "Hesabınızda kontrol edin.")
        elif event == "failed":
            reason = after.error if after.error and after.error not in _OUTCOME_KINDS else None
            lines.append(f"⚠️ {label} {name} hesabınızda açılamadı" + (f": {esc(reason)}" if reason else ""))
        elif event == "broken":
            lines.append(f"🚨 {label} {name}: pozisyonunuz hata durumunda"
                         + (f" ({esc(after.error)})" if after.error else "") + ". Hesabınızda kontrol edin.")
        elif event == "stop":
            lines.append(f"🔧 {label} {name}: stop {fmt_price(before.stop_loss if before else None)} → "
                         f"{fmt_price(after.stop_loss)}")
        elif event == "tp":
            lines.append(f"🎯 {label} {name}: hedef {tps}")
        elif event == "partial":
            lines.append(f"✂️ {label} {name}: pozisyonun bir kısmı kapandı, kalan {_qty(after.remaining_quantity)}")
        elif event == "cancelled":
            lines.append(f"❌ {label} {name}: bekleyen giriş emri iptal edildi")
        elif event == "result":
            r = None if _result_incomplete(after) else position_result_r(after, trade.plan.risk_r)
            lines.append(f"🏁 {label} {name}: sonuç güncellendi, K/Z {after.realized_pnl:+.2f}"
                         + (f" {esc(currency)}" if currency else "") + (f" ({r:+.1f}R)" if r is not None else ""))
        elif event == "closed":
            r = position_result_r(after, trade.plan.risk_r)
            money = (f"K/Z {after.realized_pnl:+.2f}" + (f" {esc(currency)}" if currency else "")
                     if after.realized_pnl is not None else "K/Z bilinmiyor")
            if after.realized_pnl is not None and _result_incomplete(after):
                money += " (kısmi; sonucun tamamı henüz bilinmiyor)"
                r = None
            lines.append(f"🏁 {label} {name} hesabınızda kapandı. {money}" + (f" ({r:+.1f}R)" if r is not None else ""))
    return "\n".join(lines)


class _AccountNotifier:
    """The notifier an account's adapter talks through when the account is the friend's: every notice goes to the
    owner as before and the same text to the friend (the adapter's notices are about that one account only)."""

    def __init__(self, notifier: Any, name: str, note: Callable[[str, str], Coroutine[Any, Any, None]]) -> None:
        self._notifier, self._name, self._note = notifier, name, note

    async def notify(self, text: str, severity: Severity = Severity.INFO) -> None:
        await self._notifier.notify(text, severity)
        await self._note(self._name, text)

    def __getattr__(self, item: str) -> Any:        # (anything else the adapter may use: the owner's notifier's)
        return getattr(self._notifier, item)


@dataclass
class AccountCloseTarget:
    """One account of a /pozkapat command: the trades whose position on it the command means."""

    broker: str
    matches: list[tuple[int, str]]      # (trade id, label)
    what: str = ""                       # the filter as typed ("" = every position)
    notes: list[str] = field(default_factory=list)   # HTML: what the bot cannot close there (an unknown open)
    every: bool = False                  # "hepsi": every position of it, without asking which


class _VirtualEntryOps:
    """Stands in for a broker while managing a waiting virtual entry: no venue order exists, so stop /
    take-profit changes and cancellation only edit the stored position."""

    async def update_stop_loss(self, pos: BrokerPosition, sl: float) -> BrokerPosition:
        new = pos.model_copy(deep=True)
        new.stop_loss = sl
        return new

    async def update_take_profits(self, pos: BrokerPosition, tps: list[TakeProfit]) -> BrokerPosition:
        new = pos.model_copy(deep=True)
        new.take_profits = list(tps)
        return new

    async def cancel_entry(self, pos: BrokerPosition) -> BrokerPosition:
        new = pos.model_copy(deep=True)
        new.status = PositionStatus.CANCELLED
        new.data["virtual_state"] = "cancelled"
        return new


# Dollar quotes that name one and the same price for an instrument ("BTC/USD" is traded as BTC/USDT).
_DOLLAR_QUOTES = frozenset({"USD", "USDT", "USDC", "BUSD", "FDUSD"})


def _quote_key(quote: str | None) -> str | None:
    q = (quote or "").strip().upper()
    if not q:
        return None
    return "USD" if q in _DOLLAR_QUOTES else q


def same_pair(a: TradePlan, b: TradePlan) -> bool:
    """Do two plans name the same pair: the same base asset and the same quote (USDJPY and USDCAD share only
    the base). A plan without a quote matches any quote."""
    if a.base_asset.strip().upper() != b.base_asset.strip().upper():
        return False
    qa, qb = _quote_key(a.quote_asset), _quote_key(b.quote_asset)
    return qa is None or qb is None or qa == qb


def _price_problem(side: Side, quote: Quote, stop: float, tp1: float | None) -> str | None:
    """Live price already beyond the stop (or beyond TP1 when given)? Turkish text or None."""
    long = side is Side.LONG
    if (long and quote.bid <= stop) or (not long and quote.ask >= stop):
        return f"anlık fiyat ({fmt_price(quote.bid if long else quote.ask)}) stop seviyesini ({fmt_price(stop)}) geçmiş"
    if tp1 is not None and ((long and quote.ask >= tp1) or (not long and quote.bid <= tp1)):
        return f"anlık fiyat ({fmt_price(quote.ask if long else quote.bid)}) ilk hedefi ({fmt_price(tp1)}) geçmiş"
    return None


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #
class Engine:
    """Implements :class:`copytrader.interfaces.EngineControl`."""

    def __init__(
        self,
        config: AppConfig,
        db: Storage,
        parser: SignalParser,
        brokers: list[Broker],
        notifier: Notifier,
        price_oracle: PriceOracle | Any | None = None,
        *,
        reference_prices: ReferencePriceOracle | Any | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """``price_oracle``: anything with ``async price(base, quote, market_type, raw_symbol, *, fresh=False)``.
        ``reference_prices``: anything with ``async mid(exchange_id, base, *, fresh=False)`` (price-offset brokers).
        ``clock``: returns "now" (tests)."""
        self.config = config
        self.db = db
        self.parser = parser
        self.notifier = notifier
        self.configured_brokers: list[Broker] = list(brokers)
        self.brokers: list[Broker] = list(brokers)       # connected ones after start()
        self.failed_brokers: dict[str, str] = {}
        # Optional brokers (config ``optional: true``) that are not connected right now: name -> reason.
        # Their trades are skipped (with a short notice), never queued; they are retried in the background.
        self.optional_down: dict[str, str] = {}
        self.optional_retry_sec = OPTIONAL_RETRY_SEC
        self.required_retry_first_sec = REQUIRED_RETRY_FIRST_SEC
        self._retry_failed = False                 # start(): brokers that cannot connect are retried in the background
        self._retrying: set[str] = set()           # names of the brokers a background retry is running for
        self._connecting: set[str] = set()         # optional brokers whose start-up connect goes on in the background
        self._starting = False                     # start() is connecting the owner's brokers: owner actions wait
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._own_oracle = price_oracle is None
        self.prices: Any = price_oracle if price_oracle is not None else PriceOracle(
            lambda: self.brokers, config.price_source_exchange
        )
        self._own_reference = reference_prices is None
        self.reference_prices: Any = reference_prices if reference_prices is not None else ReferencePriceOracle()
        self.retry_delays: tuple[float, ...] = TRANSIENT_PARSE_RETRY_DELAYS
        self._sender_locks: dict[_Key, asyncio.Lock] = {}
        self._conf_locks: dict[str, asyncio.Lock] = {}
        self._trade_locks: dict[int, asyncio.Lock] = {}
        self._open_lock = asyncio.Lock()           # guards + execution of new trades are atomic
        self._expiry_tasks: dict[str, asyncio.Task[None]] = {}
        self._incomplete: dict[_Key, _IncompleteWatch] = {}
        self._retry_tasks: dict[_Key, asyncio.Task[None]] = {}
        # Transient parse failures per (chat, sender): message id -> failed attempts so far. A retry reloads
        # exactly these messages (however old they are by then); each message gets its own retry budget.
        self._failed_ids: dict[_Key, dict[int, int]] = {}
        self._parse_failures: dict[_Key, int] = {}      # most attempts of a pending message (0 / absent: none)
        self._tasks: set[asyncio.Task[Any]] = set()
        self._currency: dict[str, str] = {}
        self.monitor = Monitor(config, db, lambda: self.brokers, notifier,
                               trade_lock=self.trade_lock, clock=self._clock)
        self.monitor.virtual_hook = self._virtual_tick
        self.monitor.settling = self._has_late_open_leg
        self.monitor.rollup_deferred = self._late_manage_queued
        self.monitor.owed_hook = self._owed_tick
        self._virtual_warned: dict[tuple[int, str], float] = {}   # (trade, broker) -> monotonic time of last outage warning
        # A waiting reference_broker entry that watches that account's price: (trade, broker) -> the instrument there
        # (resolved once, not on every look) / monotonic time before which a failed read is not tried again
        self._ref_symbols: dict[tuple[int, str], Any] = {}
        self._ref_retry_at: dict[tuple[int, str], float] = {}
        self._ref_seen: dict[tuple[int, str], int] = {}       # ... -> the server ms its prices were looked at up to
        self._monitor_task: asyncio.Task[None] | None = None
        self._accepting = True                     # False once shutdown began: no new work is started
        self._brokers_closed = False
        self._critical: set[asyncio.Task[Any]] = set()   # running order flows (never cancelled)
        self._outcome_lock = asyncio.Lock()
        self.shutdown_grace_sec = SHUTDOWN_GRACE_SEC
        # broker -> the open that is in flight on it right now (a signal's leg task, or the marker of a virtual
        # entry that is being sent): no second open is started on that account until it is done
        self._leg_running: dict[str, asyncio.Future[Any]] = {}
        self._late_legs: dict[tuple[int, str], _LateLeg] = {}     # (trade, broker) -> leg that missed the deadline
        # (trade, broker) -> management legs of an optional broker that missed their grace and still run
        self._late_manages: dict[tuple[int, str], list[_LateManage]] = {}
        self._late_state_lock = asyncio.Lock()
        self._virtual_seen: dict[tuple[int, str], int] = {}       # (trade, broker) -> ms of the last full look at it
        self._monitor_alert_at: float | None = None               # monotonic time of the last "monitor restarted" notice
        self._lost_noticed: dict[str, float] = {}                 # kind -> monotonic time of its last throttled notice
        # Catch-up of signals an optional broker missed while it was not connected (see _MISSED_KEY): brokers with
        # stored misses, brokers whose misses are being looked at, misses this process has looked at already.
        self._missed_brokers: set[str] = set()
        self._catching_up: set[str] = set()
        self._missed_done: set[str] = set()
        self._missed_lock = asyncio.Lock()
        self._catch_up_lock = asyncio.Lock()
        self._friend_chat: int | None = None       # the owner's friend's chat (/arkadas), as handed to the notifier
        self.monitor.heartbeat.on_healthy = self._broker_healthy
        # The friend's own feed: what happens to HIS accounts' positions, told to him (never the owner's accounts;
        # he gets no copy of the owner's messages). Every saved position of his accounts is looked at here.
        self.monitor.heartbeat.account_note = self._friend_account_note
        add_hook = getattr(db, "add_position_hook", None)
        if callable(add_hook):
            add_hook(self._friend_position_saved, self._is_friend_name)

    # ------------------------------------------------------------------ utils
    def _now(self) -> datetime:
        return utc(self._clock())

    def trade_lock(self, trade_id: int) -> asyncio.Lock:
        return self._trade_locks.setdefault(trade_id, asyncio.Lock())

    def _sender_lock(self, key: _Key) -> asyncio.Lock:
        return self._sender_locks.setdefault(key, asyncio.Lock())

    def _conf_lock(self, conf_id: str) -> asyncio.Lock:
        return self._conf_locks.setdefault(conf_id, asyncio.Lock())

    def _spawn(self, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any]:
        task = asyncio.ensure_future(coro)
        task.set_name(name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            exc = task.exception()
            name = task.get_name()
            logger.error("Engine task %s failed", name, exc_info=exc)
            if self._accepting and name != "lost-notice":
                # A background job died: what it was looking after (the retry of an unread signal, a
                # question's expiry...) will not happen. Never only in the log.
                prefix, what = next(((p, w) for p, w in _JOB_TR if name.startswith(p)), (name, "arka plan işi"))
                self._spawn(self._notify_once(
                    f"job:{prefix}",
                    f"🚨 Botun arka plandaki bir işi beklenmeyen bir hatayla durdu: {what} "
                    f"(<code>{esc(str(exc) or type(exc).__name__)}</code>). Bir sinyal ya da onay işlenmemiş "
                    "olabilir; kaynak grubu ve açık işlemleri kontrol edin.",
                ), "lost-notice")

    async def _notify_once(self, kind: str, text: str, severity: Severity = Severity.ERROR) -> bool:
        """Owner notice for a failure that would otherwise be in the log only; the same ``kind`` at most
        once per LOST_NOTICE_THROTTLE_SEC. True if it was sent."""
        now = time.monotonic()
        last = self._lost_noticed.get(kind)
        if last is not None and now - last < LOST_NOTICE_THROTTLE_SEC:
            return False
        self._lost_noticed[kind] = now
        await self._notify(text, severity)
        return True

    async def _critical_section(self, coro: Coroutine[Any, Any, T], name: str) -> T:
        """Run an order flow so that cancelling the caller (shutdown, listener stop) never interrupts it
        half-way (e.g. after the entry filled but before the stop was placed). Shutdown waits for it."""
        if self._brokers_closed:
            coro.close()
            raise BrokerError("Bot kapanıyor; brokerlar kapatıldı, emir gönderilmedi.")
        task: asyncio.Task[T] = asyncio.ensure_future(coro)
        task.set_name(name)
        self._critical.add(task)
        task.add_done_callback(self._critical_done)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            if not task.done():
                logger.warning("%s: caller cancelled; the order flow continues until it completes", name)
                task.add_done_callback(self._orphan_done)
            raise

    def _critical_done(self, task: asyncio.Task[Any]) -> None:
        self._critical.discard(task)
        if not task.cancelled():
            task.exception()       # retrieved here; the awaiting caller (if any) reports it

    def _orphan_done(self, task: asyncio.Task[Any]) -> None:
        if not task.cancelled() and task.exception() is not None:
            exc = task.exception()
            name = task.get_name()
            logger.error("Order flow %s failed after its caller was cancelled", name, exc_info=exc)
            # Nobody is waiting for this flow's result any more: without this the owner would never hear of it.
            # Counted as a running order flow, so that a shutdown waits until the notice is out.
            what = next((w for p, w in _FLOW_TR if name.startswith(p)), "emir")
            notice = asyncio.ensure_future(self._notify_once(
                f"flow:{what}",
                f"🚨 Bir emir işlemi ({what}) beklenmeyen bir hatayla yarıda kaldı "
                f"(<code>{esc(str(exc) or type(exc).__name__)}</code>). Emirler gönderilmiş olabilir; açık "
                "pozisyonları ve emirleri /pozisyonlar ile ve borsada/brokerda kontrol edin.",
            ))
            notice.set_name("lost-notice")
            self._critical.add(notice)
            notice.add_done_callback(self._critical_done)

    @property
    def accepting(self) -> bool:
        return self._accepting

    def _broker(self, name: str) -> Broker | None:
        return next((b for b in self.brokers if b.name == name), None)

    async def _notify(self, text: str, severity: Severity = Severity.INFO) -> None:
        try:
            await self.notifier.notify(text, severity)
        except Exception:
            logger.exception("notify failed")

    async def _log(self, kind: str, payload: dict[str, Any]) -> None:
        try:
            await self.db.log_event(kind, payload)
        except Exception:
            logger.exception("log_event %s failed", kind)

    async def _is_paused(self) -> bool:
        return bool(await self.db.get_state("paused", False))

    # ------------------------------------------------------------------ monitor task supervision
    def _start_monitor(self) -> None:
        task: asyncio.Task[None] = asyncio.ensure_future(self.monitor.run())
        task.set_name("monitor")
        task.add_done_callback(self._monitor_done)
        self._monitor_task = task

    def _monitor_done(self, task: asyncio.Task[None]) -> None:
        """The monitor task ended. While the engine is not stopping that is a fault (an exception or a stray
        cancellation got out of its loop): no position would be synced any more. It is started again."""
        exc = None if task.cancelled() else task.exception()       # always retrieved
        if task is not self._monitor_task or not self._accepting or self._brokers_closed or self.monitor.stopping:
            return
        why = "CancelledError" if task.cancelled() else (repr(exc) if exc is not None else "run() returned")
        logger.error("Monitor task ended although nobody stopped it (%s); restarting in %.0fs",
                     why, MONITOR_RESTART_DELAY_SEC, exc_info=exc)
        self._spawn(self._restart_monitor(why), "monitor-restart")

    async def _restart_monitor(self, why: str) -> None:
        await asyncio.sleep(MONITOR_RESTART_DELAY_SEC)      # never a tight loop if it keeps dying
        if not self._accepting or self._brokers_closed or self.monitor.stopping:
            return
        if self._monitor_task is not None and not self._monitor_task.done():
            return
        self._start_monitor()
        now = time.monotonic()
        if self._monitor_alert_at is not None and now - self._monitor_alert_at < MONITOR_ALERT_THROTTLE_SEC:
            return          # the owner was told a moment ago; every restart is in the log
        self._monitor_alert_at = now
        await self._notify(
            "🚨 Pozisyon takibi durmuştu, yeniden başlatıldı. Açık pozisyonlarınızı ve stoplarını /pozisyonlar ile "
            f"ve brokerda kontrol edin. (Sebep: <code>{esc(why)}</code>)",
            Severity.ERROR,
        )

    # ------------------------------------------------------------------ the open lock
    @contextlib.asynccontextmanager
    async def _holding_open_lock(self, what: str) -> AsyncIterator[None]:
        """``async with self._open_lock`` that tells the owner, once per hold, when it lasts longer than
        OPEN_LOCK_ALERT_SEC: every new signal waits behind it."""
        async with self._open_lock:
            alarm = asyncio.get_running_loop().call_later(OPEN_LOCK_ALERT_SEC, self._open_lock_slow, what)
            try:
                yield
            finally:
                alarm.cancel()

    def _open_lock_slow(self, what: str) -> None:
        logger.error("The open lock has been held for more than %.0fs by: %s", OPEN_LOCK_ALERT_SEC, what)
        self._spawn(self._notify(
            f"⚠️ Bir sinyalin işlenmesi {fmt.fmt_number(float(OPEN_LOCK_ALERT_SEC))} saniyeden uzun sürdü ve hâlâ "
            f"bitmedi ({esc(what)}). Bu sürede gelen yeni sinyaller sırada bekliyor; uzarsa botu ve brokerları "
            "kontrol edin.",
            Severity.WARNING,
        ), "open-lock-alert")

    # ------------------------------------------------------------------ forum topic routes
    def _route_of(self, msgs: list[StoredMessage]) -> tuple[TopicRoute | None, str | None]:
        """(matching TopicRoute, topic title) of a batch: the newest title that matches a route (a topic may
        be renamed meanwhile), else (None, the newest title). Always (None, ...) when no routes are set."""
        titles = [m.topic_title for m in reversed(msgs) if m.topic_title and m.topic_title.strip()]
        chat = msgs[0].chat_id if msgs else None
        for title in titles:
            route = match_topic(self.config.telegram.topics, title, chat)
            if route is not None:
                return route, title
        return None, (titles[0] if titles else None)

    def _route_named(self, name: str | None) -> TopicRoute | None:
        if not name:
            return None
        return next((r for r in self.config.telegram.topics if r.name == name), None)

    @staticmethod
    def _topic_kind(route: TopicRoute | None) -> str | None:
        return route.kind if route is not None and route.kind != "any" else None

    def _plan_kind(self, plan: TradePlan) -> str | None:
        """Kind of the plan's forum route: "crypto" / "fx" / "any"; None without a (known) route."""
        route = self._route_named(plan.route)
        return route.kind if route is not None else None

    def _plan_risk(self, plan: TradePlan) -> RiskConfig:
        """:func:`effective_risk` of the plan's route for the plan's own instrument (kind "any": the FX entry
        defaults for a forex / CFD plan, the global values for the rest)."""
        return effective_risk(self.config.risk, self._route_named(plan.route), base=plan.base_asset,
                              market_type=plan.market_type, quote=plan.quote_asset)

    def _dup_tolerance(self, plan: TradePlan) -> float:
        """Repost check: the entry tolerance (percent) of the plan's route for the plan's instrument."""
        return route_thresholds(self.config.risk, self._route_named(plan.route), base=plan.base_asset,
                                market_type=plan.market_type, quote=plan.quote_asset)[2]

    @staticmethod
    def _in_scope(trade: TradeRecord, route: TopicRoute | None) -> bool:
        """Trades a message of ``route`` may see and manage: only that route's own (None = no routing, all)."""
        return route is None or trade.plan.route == route.name

    def _shares_broker(self, a: TradePlan, b: TradePlan) -> bool:
        """Could the two trades sit on the same broker account (empty broker_names = every broker)?"""
        every = {br.name for br in self.configured_brokers}
        return bool((set(a.broker_names) or every) & (set(b.broker_names) or every))

    def _same_instrument(self, a: TradePlan, b: TradePlan) -> bool:
        """Could the two plans be one instrument on a broker, as far as plans can tell? The same base asset;
        forex / CFD plans must also name the same pair (:func:`same_pair`: USDJPY is not USDCAD). A coin is one
        instrument whatever quote the signal names (crypto plans, :func:`is_crypto_plan`): as it always was."""
        if a.base_asset.strip().upper() != b.base_asset.strip().upper():
            return False
        if is_crypto_plan(a, self._plan_kind(a)) or is_crypto_plan(b, self._plan_kind(b)):
            return True
        return same_pair(a, b)

    def _is_pair_plan(self, plan: TradePlan) -> bool:
        """A forex / CFD trade: its instrument is the PAIR (GBPUSD is not GBPJPY). Never a coin: a perpetual
        or spot plan is one trade whatever quote is named (BTC, BTCUSDT and BTCUSD)."""
        if plan.market_type in (MarketType.FOREX, MarketType.CFD):
            return True
        if plan.market_type is not None:
            return False
        return self._plan_kind(plan) == "fx" or plan.base_asset.strip().upper() in FIAT_CURRENCIES

    def _other_pair(self, plan: TradePlan, quote: str | None) -> bool:
        """An instruction that names the quote currency ``quote`` cannot be about the trade ``plan`` when that
        trade is a forex / CFD pair with ANOTHER quote ("gbpjpy kapattık" is not about an open GBPUSD). False
        when either side names no quote (USD, USDT, USDC... count as one quote) and for every coin trade."""
        wanted, held = _quote_key(quote), _quote_key(plan.quote_asset)
        if wanted is None or held is None or wanted == held:
            return False
        return self._is_pair_plan(plan)

    def _all_no_hedge(self, plan: TradePlan) -> bool:
        names = set(plan.broker_names) or {b.name for b in self.configured_brokers}
        cfgs = [b.config for b in self.configured_brokers if b.name in names]
        return bool(cfgs) and all(getattr(c, "no_hedge", False) for c in cfgs)

    async def _hedge_conflict(
        self, broker: Broker, plan: TradePlan, trade: TradeRecord, broker_symbol: str | None = None
    ) -> str | None:
        """Turkish skip text when ``broker`` (no_hedge) already holds an active (pending or open) position on
        the same instrument in the opposite direction, else None. Same instrument: the same broker symbol
        (``broker_symbol`` is the plan's symbol on this broker; USDJPY is not USDCAD). When either side has no
        broker symbol, the two plans decide (:meth:`_same_instrument`)."""
        if not getattr(broker.config, "no_hedge", False):
            return None
        wanted = (broker_symbol or "").strip().upper()
        for trade_id, pos in await self.db.active_broker_positions():
            if pos.broker != broker.name or trade_id == trade.id or pos.side is not plan.side.opposite:
                continue
            held = (pos.broker_symbol or "").strip().upper()
            if wanted and held:
                if wanted != held:
                    continue
            else:
                other = await self.db.get_trade(trade_id)
                if other is None or not self._same_instrument(other.plan, plan):
                    continue
            state = ("bekleyen sanal tetikli giriş" if is_virtual_pending(pos)
                     else "bekleyen limit emri" if pos.status is PositionStatus.PENDING else "açık")
            return (f"{esc(plan.base_asset)}: {state} {pos.side.value.upper()} var; ters yönlü "
                    f"{plan.side.value.upper()} sinyali hedging yasağı nedeniyle açılmadı")
        return None

    def _plan_brokers(self, plan: TradePlan) -> list[Broker]:
        """Connected brokers the plan may trade on (its route's brokers; all when it names none)."""
        if not plan.broker_names:
            return list(self.brokers)
        return [b for b in self.brokers if b.name in plan.broker_names]

    async def _conf_route(
        self, conf: PendingConfirmation, msgs: list[StoredMessage]
    ) -> tuple[TopicRoute | None, str | None]:
        """Route of a confirmation: from its source messages' topic, else from its plan / managed trade."""
        route, title = self._route_of(msgs)
        if route is not None or not self.config.telegram.topics:
            return route, title
        if isinstance(conf.plan, TradePlan):
            route = self._route_named(conf.plan.route)
        else:
            trade_id = conf.plan.trade_id if isinstance(conf.plan, ManagementPlan) else conf.action.target_trade_id
            trade = await self.db.get_trade(trade_id) if trade_id is not None else None
            route = self._route_named(trade.plan.route) if trade is not None else None
        return route, title

    def _topic_unknown_issues(self, ev: Evaluation | None, route: TopicRoute | None) -> list[ValidationIssue]:
        """Topics are configured but a new trade's topic is unknown (its messages are gone): never automatic."""
        if ev is None or route is not None or not self.config.telegram.topics or not isinstance(ev.plan, TradePlan):
            return []
        return [_issue("topic_unknown",
                       "Sinyalin geldiği konu (topic) belirlenemedi; hangi brokerda açılacağı bilinmediği için "
                       "bu işlem açılamaz. Gerekirse işlemi brokerda elle açın.", blocking=True)]

    async def _parse_context(
        self, route: TopicRoute | None, title: str | None, reply_to: StoredMessage | None = None, *,
        now: datetime | None = None, **extra: Any,
    ) -> ParseContext:
        """Parser context; open trades and topic of ``route`` (None: every trade, no topic kind)."""
        return ParseContext(now=now or self._now(), open_trades=await self._open_trade_summaries(route),
                            reply_to=reply_to, topic_title=title, topic_kind=self._topic_kind(route), **extra)

    async def _open_trade_summaries(self, route: TopicRoute | None = None) -> list[dict[str, Any]]:
        """OPEN TRADES context: levels with their close fractions, which TPs already hit, share still open.
        ``route``: only the trades of that forum topic route (None: every active trade)."""
        out: list[dict[str, Any]] = []
        for t in await self.db.active_trades():
            if not self._in_scope(t, route) or await self._over_for_trader(t):
                continue        # (a trade whose leftover the bot is still closing is over for the trader)
            try:
                hit, open_fraction = tp_progress(t, await self.db.broker_positions(t.id))
            except Exception:
                logger.exception("TP progress of trade %s failed", t.id)
                hit, open_fraction = None, None   # type: ignore[assignment]
            out.append(t.summary(tp_hit=hit, open_fraction=open_fraction))
        return out

    async def _filled_tp_levels(self, trade: TradeRecord) -> list[float]:
        """Exact prices of the trade's current TP levels that already filled on some broker."""
        hit, _share = tp_progress(trade, await self.db.broker_positions(trade.id))
        return [tp.price for tp, h in zip(trade.current_take_profits, hit) if h]

    async def _price(self, base: str | None, quote: str | None, market_type: MarketType | None,
                     raw_symbol: str | None = None, *, fresh: bool = False) -> float | None:
        if not base:
            return None
        try:
            return await self.prices.price(base, quote, market_type, raw_symbol, fresh=fresh)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("Price oracle call for %s was cancelled without a cancel request", base)
            return None
        except Exception:
            logger.exception("Price oracle failed for %s", base)
            return None

    async def _reference_mid(self, ref_id: str, base: str) -> float | None:
        """Fresh mid of ``base`` on the reference exchange; None when it cannot be read (never raises)."""
        try:
            return await self.reference_prices.mid(ref_id, base, fresh=True)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("Reference price call for %s on %s was cancelled without a cancel request", base, ref_id)
        except Exception:
            logger.exception("Reference price failed for %s on %s", base, ref_id)
        return None

    async def _plan_price_within(self, plan: TradePlan, raw_symbol: str | None, timeout_sec: float) -> float | None:
        """The market price the plan was judged with (:meth:`_price`: normally still in the oracle's cache),
        giving up (None) after ``timeout_sec``: for a reading that is useful but must never hold an open flow
        up."""
        try:
            return await asyncio.wait_for(
                self._price(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol), timeout_sec)
        except TimeoutError:
            logger.warning("Price of %s not read within %.0fs", plan.base_asset, timeout_sec)
            return None

    async def _load_messages(self, chat_id: int, ids: list[int]) -> list[StoredMessage]:
        out: list[StoredMessage] = []
        for mid in dict.fromkeys(ids):
            m = await self.db.get_message(chat_id, mid)
            if m is not None:
                out.append(m)
        out.sort(key=lambda m: (utc(m.date), m.message_id))
        return out

    async def _reply_context(self, chat_id: int, msgs: list[StoredMessage]) -> StoredMessage | None:
        """The message replied to by the newest message that is a reply. In a forum topic every message
        "replies" to the topic's root (reply_to == topic_id): that is not a reply."""
        for m in reversed(msgs):
            if m.reply_to_message_id is not None and m.reply_to_message_id != m.topic_id:
                return await self.db.get_message(chat_id, m.reply_to_message_id)
        return None

    async def _action_reply(
        self, chat_id: int, msgs: list[StoredMessage], action: ParsedAction
    ) -> tuple[StoredMessage | None, ParsedAction]:
        """The reply context of ONE action of a batch: what its own messages (``used_message_ids``) reply to - not
        the newest reply of the batch, which may belong to another instruction ("entry stop attık" replying to the
        BTC signal and "kapattık" to the ETH signal, read together). Its messages replying to two or more different
        messages: no reply context, and when the action names no trade, no message and no asset either, it gets an
        ambiguity (asked: which trade it is about cannot be told, it is never applied to a guessed one).
        Returns (the replied-to message or None, the action)."""
        own_ids = set(action.used_message_ids)
        own = [m for m in msgs if m.message_id in own_ids]
        targets = list(dict.fromkeys(
            m.reply_to_message_id for m in own
            if m.reply_to_message_id is not None and m.reply_to_message_id != m.topic_id))
        if len(targets) <= 1:
            return await self._reply_context(chat_id, own), action
        if action.target_trade_id is None and action.refers_to_message_id is None and not action.base_asset:
            note = ("Bu talimatın mesajları farklı mesajlara yanıt olarak yazılmış (mesaj "
                    + ", ".join(f"#{t}" for t in targets) + "); hangi işlem için olduğu belli değil.")
            action = action.model_copy(update={"ambiguities": [*action.ambiguities, note]})
        return None, action

    async def _worth_reading(self, msgs: list[StoredMessage], route: TopicRoute | None) -> bool:
        """Does this batch go to the model? Everything when ``llm.prefilter`` is off; otherwise what the
        prefilter lets through (pictures, trading words, numbers...) and, whatever its words, what the prefilter
        must never hide: a text that is a real Telegram reply (trades are managed by replies to their signal:
        "Başa baş", "Geçersiz"), and any text while a trade of the topic's route is active (None: of any
        topic). Chatter while no trade is active stays filtered."""
        if not self.config.llm.prefilter or any(prefilter.looks_relevant(m) for m in msgs):
            return True
        texts = [m for m in msgs if (m.text or "").strip()]
        if not texts:
            return False
        if any(m.reply_to_message_id is not None and m.reply_to_message_id != m.topic_id for m in texts):
            return True
        return any(self._in_scope(t, route) for t in await self.db.active_trades())

    async def _unstored_reply_id(self, chat_id: int, ids: list[int]) -> int | None:
        """Id of the message that the newest of the messages ``ids`` replies to, when that message is NOT in
        storage (posted before the bot started, or never kept): :meth:`_reply_context` gives None for it, like
        for a message that is no reply at all. None when the newest reply's target is stored, or when none of
        the messages is a real reply (in a forum topic a "reply" to the topic's root is not one)."""
        for m in reversed(await self._load_messages(chat_id, ids)):
            target = m.reply_to_message_id
            if target is not None and target != m.topic_id:
                return target if await self.db.get_message(chat_id, target) is None else None
        return None

    # ------------------------------------------------------------------ lifecycle
    async def start(self, *, monitor: bool = True) -> None:
        """Connect brokers, restore confirmations, start the monitor (``monitor=False``: tests).
        An optional broker is waited for at most OPTIONAL_CONNECT_GRACE_SEC: a slower one connects in the
        background (see :meth:`_connect_at_start`). Until the owner's brokers are connected and the trades are
        reconciled, owner actions that would trade are answered with STARTING_TEXT (they stay pending)."""
        self._retry_failed = True
        self._starting = True
        await self._load_friend()          # first: what the owner gets from here on reaches the friend too
        try:
            await self._connect_at_start()
            for broker in self.configured_brokers:
                # Optional and required brokers alike: one that could not connect is retried in the background (a
                # broker that could not even be created has no object here and stays down until the next start).
                if broker.name in self.failed_brokers and broker.name not in self._retrying:
                    self._retrying.add(broker.name)
                    self._spawn(self._retry_optional(broker), f"retry-{broker.name}")
            await self._restore_confirmations()
            await self._reconcile_trades()
            await self._report_interrupted_legs()
            await self._drop_stale_messages()
            await self._load_missed()
            if monitor and (self._monitor_task is None or self._monitor_task.done()):
                self._start_monitor()
        finally:
            self._starting = False
        await self._notify(await self._startup_text(), Severity.INFO)
        await self._warn_open_senders()
        for broker in list(self.brokers):       # (a restart: misses of a broker that is connected now)
            if broker.name in self._missed_brokers:
                self._start_catch_up_check(broker.name)
        logger.info("Engine started: %d/%d broker(s) connected, dry_run=%s",
                    len(self.brokers), len(self.configured_brokers), self.config.dry_run)

    async def _drop_stale_messages(self) -> None:
        """Unconsumed messages older than the restart catch-up age are never executed later
        (they could otherwise be merged into the next signal from the same sender)."""
        consume = getattr(self.db, "consume_stale_messages", None)
        if consume is None:
            return
        cutoff = self._now() - timedelta(seconds=self.config.telegram.catchup_max_age_sec)
        count = await consume(cutoff)
        if count:
            logger.warning("Startup: %d stale unprocessed message(s) older than %s marked consumed", count, cutoff)
            await self._notify(
                f"ℹ️ Yeniden başlatma: işlenmeyi bekleyen {count} eski mesaj "
                f"({self.config.telegram.catchup_max_age_sec} sn'den eski) işlem yapılmadan kapatıldı. "
                "Kaçırılmış bir sinyal olabilir; grubu kontrol edin.",
                Severity.WARNING,
            )

    async def _warn_open_senders(self) -> None:
        """Empty allowed_sender_ids: every member's trade in a group is copied. Log at every start,
        tell the owner once (per set of source chats)."""
        tg = self.config.telegram
        if tg.allowed_sender_ids:
            return
        logger.warning(
            "telegram.allowed_sender_ids is empty: trade messages from ANY sender in the source chats are copied. "
            "Set allowed_sender_ids to the trader's user id for groups where members can post."
        )
        marker = sorted(str(c) for c in tg.source_chats)
        try:
            if await self.db.get_state("open_senders_warned") == marker:
                return
            await self.db.set_state("open_senders_warned", marker)
        except Exception:
            logger.exception("open_senders_warned state")
        await self._notify(
            "⚠️ <b>telegram.allowed_sender_ids boş</b>: kaynak gruplarda yazan HERKESİN işlem mesajı "
            "kopyalanır (yalnızca yöneticilerin yazabildiği kanallarda sorun yok). Grup üyeleri de yazabiliyorsa "
            "sadece trader'ı kopyalamak için config.yaml'da <code>allowed_sender_ids: [trader_id]</code> ayarlayın. "
            "(Bu uyarı bir kez gönderilir.)",
            Severity.WARNING,
        )

    def _risk_per_r_text(self) -> str:
        """'binance 10 USD, breakout 50 USD' when brokers use fixed amounts (in each one's risk_currency, USD when
        not written), else 'bakiyenin %2'si'."""
        pct = f"bakiyenin {fmt.fmt_pct(self.config.risk.risk_per_r_pct, possessive=True)}"
        cfgs = [b for b in self.config.brokers if b.enabled]
        if not any(getattr(b, "risk_usd", None) for b in cfgs):
            return pct
        parts = []
        for b in cfgs:
            fixed = getattr(b, "risk_usd", None)
            parts.append(f"{b.name} {fixed:g} {risk_currency(b)}" if fixed else f"{b.name} {pct}")
        return ", ".join(parts)

    async def connect_brokers(self) -> None:
        """Connect every configured broker; failures are reported and excluded. No other side effects
        (the read-only CLI commands use this instead of start())."""
        if any(getattr(b, "risk_usd", None) for b in self.config.brokers if b.enabled):
            fmt.RISK_PER_R_NOTE = self._risk_per_r_text()
        results = await asyncio.gather(*(self._connect(b) for b in self.configured_brokers))
        self.brokers = [b for b, ok in zip(self.configured_brokers, results, strict=True) if ok]

    async def _connect_at_start(self) -> None:
        """:meth:`connect_brokers` for start(): the owner's brokers are waited for (as before); an optional broker
        only until OPTIONAL_CONNECT_GRACE_SEC after the start of connecting. One still connecting then goes on in
        the background (:meth:`_connect_later`) and counts as not connected (``optional_down``: its trades are
        skipped with the usual notice) until it is."""
        if any(getattr(b, "risk_usd", None) for b in self.config.brokers if b.enabled):
            fmt.RISK_PER_R_NOTE = self._risk_per_r_text()
        loop = asyncio.get_running_loop()
        started = loop.time()
        tasks: dict[str, asyncio.Task[bool]] = {}
        for broker in self.configured_brokers:
            task = asyncio.ensure_future(self._connect(broker))
            task.set_name(f"connect-{broker.name}")
            tasks[broker.name] = task
        optional = {b.name for b in self.configured_brokers if self._is_optional(b)}
        required = [t for name, t in tasks.items() if name not in optional]
        try:
            if required:
                await asyncio.wait(required)
            slow = [t for name, t in tasks.items() if name in optional and not t.done()]
            left = started + OPTIONAL_CONNECT_GRACE_SEC - loop.time()
            if slow and left > 0:
                await asyncio.wait(slow, timeout=left)
        except asyncio.CancelledError:
            for task in tasks.values():
                task.cancel()
            raise
        for task in tasks.values():
            if task.done() and not task.cancelled() and task.exception() is not None:
                raise task.exception()          # (as asyncio.gather in connect_brokers did)
        connected = {name for name, t in tasks.items() if t.done() and not t.cancelled() and t.result()}
        self.brokers = [b for b in self.configured_brokers if b.name in connected]
        for broker in self.configured_brokers:
            task = tasks[broker.name]
            if not task.done():
                logger.warning("Optional broker %s is still connecting after %.0fs; the bot starts without it and "
                               "it is connected in the background", broker.name, OPTIONAL_CONNECT_GRACE_SEC)
                self._connecting.add(broker.name)
                self.optional_down[broker.name] = _CONNECTING
                self._spawn(self._connect_later(broker, task), f"connect-later-{broker.name}")

    async def _connect_later(self, broker: Broker, task: asyncio.Task[bool]) -> None:
        """The start-up connect of an optional broker that went on after start(): when it is connected the broker
        takes new signals and the owner is told; when it failed (the owner was told by _connect) it is retried in
        the background like any broker that was down at start-up."""
        name = broker.name
        try:
            ok = await task
        except asyncio.CancelledError:
            if not stray_cancel():          # the engine is stopping: the half-connected adapter is closed
                self._connecting.discard(name)
                await self._close_quietly(broker)
                raise
            ok = False
        self._connecting.discard(name)
        if not self._accepting or self._brokers_closed:
            if ok:
                await self._close_quietly(broker)
            return
        if ok:
            if self.optional_down.get(name) == _CONNECTING:
                self.optional_down.pop(name, None)
            self.failed_brokers.pop(name, None)
            up = {b.name for b in self.brokers} | {name}
            self.brokers = [b for b in self.configured_brokers if b.name in up]
            logger.info("Optional broker %s connected after the start", name)
            skipped = ""
            if name in self._missed_brokers:
                mode = await self._catch_up_mode_or_none()
                skipped = (" (şartlar uygunsa şimdi sonradan açılacak, uygun değilse nedeni bildirilecek)"
                           if mode == "otomatik" else
                           " (kendiliğinden açılmaz; bağlantı yokken atlananlar için ayrıca bilgi verilecek)"
                           if mode == "sor" else
                           " (bağlantı yokken atlananlar için ayrıca bilgi verilecek)")     # (true in both modes)
            await self._notify(f"✅ <b>{esc(name)}</b> bağlandı (bot başladıktan sonra). Bundan sonraki sinyaller bu "
                               f"hesapta da açılacak; bağlanana kadar gelen sinyaller bu hesapta açılmadı{skipped}.",
                               Severity.INFO)
            await self._friend_account_note(name, f"✅ <b>{esc(name)}</b> hesabınız bağlandı; yeni sinyaller bu hesapta "
                                                  "açılacak.")
            # (after that notice: what the bot owes this account's positions is done now, see _owed_after_connect)
            self._spawn(self._owed_after_connect(name), f"owed-{name}")
            self._start_catch_up_check(name)
            return
        if self.optional_down.get(name) == _CONNECTING:
            self.optional_down[name] = self.failed_brokers.get(name) or _CANCELLED_CONNECT
        if name not in self._retrying:
            self._retrying.add(name)
            self._spawn(self._retry_optional(broker), f"retry-{name}")

    async def _try_connect(self, broker: Broker) -> None:
        """Connect one broker and read its currency. Raises on failure (the caller decides what that means)."""
        set_notifier = getattr(broker, "set_notifier", None)
        if set_notifier is not None:     # manual (message-only) brokers talk to the owner
            # (the friend's account: its own notices - its link down / back - reach him too)
            set_notifier(_AccountNotifier(self.notifier, broker.name, self._friend_account_note)
                         if self._friend_account(broker) else self.notifier)
        broker.set_risk_config(self.config.risk)
        await asyncio.wait_for(broker.connect(), CONNECT_TIMEOUT_SEC)
        broker.set_risk_config(self.config.risk)
        for warning in getattr(broker, "startup_warnings", None) or []:
            await self._notify(f"⚠️ {esc(broker.name)}: {esc(warning)}", Severity.WARNING)
        try:
            self._currency[broker.name] = await asyncio.wait_for(broker.account_currency(), READ_TIMEOUT_SEC)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            self._currency[broker.name] = ""      # like any other failed read: connected, currency unknown
        except Exception:
            self._currency[broker.name] = ""
        await self._check_risk_currency(broker)

    async def _check_risk_currency(self, broker: Broker) -> None:
        """A MetaTrader account with a fixed 1R (``risk_usd``) whose terminal reports another currency than the one
        its texts name (``risk_currency``, USD when not written): the owner is told once per connect. Sizing is not
        affected (the terminal sizes in its own currency); only the texts would name the wrong currency."""
        cfg = broker.config
        if getattr(cfg, "type", None) not in ("mt5", "mt5_bridge", "metaapi") or not getattr(cfg, "risk_usd", None):
            return
        actual = str(self._currency.get(broker.name) or "").strip().upper()
        named = risk_currency(cfg).upper()
        if not actual or actual == named:
            return
        await self._notify(
            f"⚠️ {esc(broker.name)}: hesabın para birimi {esc(actual)}, config.yaml'da 1R {fmt.fmt_number(cfg.risk_usd)} "
            f"{esc(named)} yazıyor. Lot hesabı hesabın kendi para biriminde yapılır: stopta kayıp "
            f"{fmt.fmt_number(cfg.risk_usd)} {esc(actual)} olur. Doğruysa bu hesaba risk_currency: {esc(actual)} "
            "yazılabilir (yalnızca mesajlardaki para birimi düzelir).", Severity.WARNING)

    @staticmethod
    def _is_optional(broker: Broker) -> bool:
        return bool(getattr(broker.config, "optional", False))

    async def _connect(self, broker: Broker) -> bool:
        try:
            await self._try_connect(broker)
            return True
        except (Exception, asyncio.CancelledError) as exc:
            cancelled = isinstance(exc, asyncio.CancelledError)
            if cancelled and not stray_cancel():
                raise
            reason = _CANCELLED_CONNECT if cancelled else (str(exc) or type(exc).__name__)
            self.failed_brokers[broker.name] = reason
            logger.exception("Broker %s failed to connect", broker.name)
            if self._is_optional(broker):
                self.optional_down[broker.name] = reason
                await self._friend_account_note(
                    broker.name, f"⚠️ <b>{esc(broker.name)}</b> hesabınıza şu an bağlanılamadı; bağlantı gelene kadar "
                                 "sinyaller bu hesapta açılmaz. Bot birkaç dakikada bir yeniden deniyor.")
                await self._notify(
                    f"⚠️ <b>{esc(broker.name)}</b> bağlanamadı (isteğe bağlı hesap). Bot ve diğer hesaplar "
                    f"normal çalışıyor; {esc(broker.name)} için gelen sinyaller atlanacak. Arka planda "
                    f"{fmt.fmt_number(self.optional_retry_sec / 60.0)} dakikada bir tekrar denenecek.\n"
                    f"Sebep: <code>{esc(reason)}</code>",
                    Severity.WARNING,
                )
            elif self._retry_failed:
                first = min(self.optional_retry_sec, self.required_retry_first_sec)
                await self._notify(
                    f"{esc(broker.name)} bağlanamadı: <code>{esc(reason)}</code>\n"
                    f"Bu hesap bağlanana kadar ona gelen sinyaller bu hesapta AÇILMAZ (her sinyalde ayrıca "
                    f"bildirilir). Arka planda yeniden denenecek (ilk deneme {fmt.fmt_number(first)} saniye sonra, "
                    f"en seyrek {fmt.fmt_number(self.optional_retry_sec / 60.0)} dakikada bir); bağlanınca haber "
                    "verilecek.",
                    Severity.ERROR,
                )
            else:
                await self._notify(f"{esc(broker.name)} bağlanamadı: <code>{esc(reason)}</code>", Severity.ERROR)
            await self._close_quietly(broker)
            return False

    async def _close_quietly(self, broker: Broker) -> None:
        """``broker.close()`` after a failed connect: nothing it raises matters."""
        try:
            await broker.close()
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.debug("close of %s after a failed connect was cancelled from the inside", broker.name)
        except Exception:
            logger.debug("close after failed connect", exc_info=True)

    @staticmethod
    def _reopen(broker: Broker) -> None:
        """Make an adapter that was closed after a failed connect usable for the next attempt. ccxt refuses
        every request on an exchange object after its ``close()`` ("instance was closed by the user") until
        ``open()`` is called again, and the engine closes a broker after each failed connect: without this an
        exchange account could never be connected by a retry. A no-op for every adapter that keeps no ccxt
        exchange in ``exchange`` (looked for on the adapter and, in dry-run mode, on the adapter it wraps) and
        for an exchange that is not closed."""
        for holder in (broker, getattr(broker, "inner", None)):
            exchange = getattr(holder, "exchange", None)
            if exchange is None or not getattr(exchange, "closed_by_user", False):
                continue
            try:
                exchange.open()
            except Exception:
                logger.exception("%s: the closed exchange object could not be opened again", broker.name)

    async def _retry_optional(self, broker: Broker) -> None:
        """Keep trying to connect a broker that was down at startup (optional or required). Silent while it
        keeps failing (the owner was warned once, and every signal that skips it says so); one message when
        it comes up. An optional broker is tried every ``optional_retry_sec``; a required one sooner at first
        (``required_retry_first_sec``, doubled after each failure up to ``optional_retry_sec``)."""
        name = broker.name
        optional = self._is_optional(broker)
        kind = "Optional" if optional else "Required"
        delay = self.optional_retry_sec if optional else min(self.optional_retry_sec, self.required_retry_first_sec)
        try:
            while self._accepting and not self._brokers_closed:
                await asyncio.sleep(delay)
                delay = min(self.optional_retry_sec, delay * 2.0)
                if not self._accepting or self._brokers_closed:
                    return
                self._reopen(broker)
                try:
                    await self._try_connect(broker)
                except (Exception, asyncio.CancelledError) as exc:
                    cancelled = isinstance(exc, asyncio.CancelledError)
                    if cancelled and not stray_cancel():        # the engine is stopping
                        with contextlib.suppress(Exception):
                            await broker.close()
                        raise
                    reason = _CANCELLED_CONNECT if cancelled else (str(exc) or type(exc).__name__)
                    self.failed_brokers[name] = reason
                    if optional:
                        self.optional_down[name] = reason
                    logger.warning("%s broker %s still not connected: %s", kind, name, reason)
                    await self._close_quietly(broker)
                    continue
                if not self._accepting or self._brokers_closed:
                    with contextlib.suppress(Exception):
                        await broker.close()
                    return
                self.failed_brokers.pop(name, None)
                self.optional_down.pop(name, None)
                up = {b.name for b in self.brokers} | {name}
                self.brokers = [b for b in self.configured_brokers if b.name in up]
                logger.info("%s broker %s connected after retry", kind, name)
                skipped = "atlanan eski sinyaller açılmaz"
                if name in self._missed_brokers:
                    mode = await self._catch_up_mode_or_none()
                    skipped = ("bağlantı yokken atlananlar şartlar uygunsa şimdi sonradan açılacak, uygun değilse "
                               "nedeni bildirilecek" if mode == "otomatik" else
                               "atlanan sinyaller kendiliğinden açılmaz; bağlantı yokken atlananlar için ayrıca bilgi "
                               "verilecek" if mode == "sor" else
                               "bağlantı yokken atlananlar için ayrıca bilgi verilecek")     # (true in both modes)
                await self._notify(f"✅ <b>{esc(name)}</b> bağlandı. Bundan sonraki sinyaller bu hesapta da açılacak "
                                   f"({skipped}).", Severity.INFO)
                self._spawn(self._owed_after_connect(name), f"owed-{name}")
                self._start_catch_up_check(name)
                return
        finally:
            self._retrying.discard(name)

    async def _owed_after_connect(self, name: str) -> None:
        """Broker ``name`` has just connected (after the start, or after it was down): what the bot still owes its
        positions - a close / cancel (CLOSE_WANTED), a stop / target move or a partial close (MANAGE_WANTED) it could
        not apply while the broker was away - is done now instead of on the monitor's next pass. Each such trade is
        synced at once (like a monitor pass: the venue is read first, then what is due is applied, see
        Monitor._sync_position); a sync of an optional broker's position goes on in the background."""
        try:
            owing = sorted({tid for tid, p in await self.db.active_broker_positions()
                            if p.broker == name and (close_wanted(p) is not None or manage_wanted(p) is not None)})
        except Exception:
            logger.exception("%s: the positions it is owed changes for could not be read", name)
            return
        for trade_id in owing:
            if not self._accepting or self._brokers_closed:
                return
            try:
                async with self.trade_lock(trade_id):
                    started = await self.monitor.sync_trade(trade_id)
                if started:
                    await asyncio.wait(started, timeout=SYNC_WAIT_AFTER_CONNECT_SEC)
            except asyncio.CancelledError:
                if not stray_cancel():
                    raise
                logger.error("%s: owed changes of trade #%s cut off (no cancel request); the monitor tries them",
                             name, trade_id)
            except Exception:
                logger.exception("%s: owed changes of trade #%s failed; the monitor tries them", name, trade_id)

    # ------------------------------------------------------------------ catch-up of a signal an optional broker missed
    def _friend_account(self, broker: Broker) -> bool:
        """``broker`` is the owner's friend's account (config ``friend_account``; not written: an optional broker),
        whose catch-up question the friend answers (/arkadas). The owner answers it for every other account."""
        return is_friend_account(broker.config)

    def friend_account_names(self) -> list[str]:
        """The owner's friend's accounts (see :meth:`_friend_account`), in the config's order."""
        return [b.name for b in self.configured_brokers if self._friend_account(b)]

    def _is_friend_name(self, name: str) -> bool:
        broker = next((b for b in self.configured_brokers if b.name == name), None)
        return broker is not None and self._friend_account(broker)

    async def _friend_account_note(self, name: str, text: str) -> None:
        """A notice about one account (its connection), also for the friend when it is his. Never raises."""
        if not self._is_friend_name(name):
            return
        note = getattr(self.notifier, "friend_note", None)
        if callable(note):
            try:
                await note(text)
            except Exception:
                logger.exception("Could not tell the friend about %s", name)

    async def _friend_open_note(self, label: str, outcome: BrokerOutcome) -> None:
        """An open that gave the friend's account no position (refused, skipped, failed, or its answer lost): he is
        told. The reason is his account's own (its adapter's text)."""
        if not self._is_friend_name(outcome.broker) or (outcome.kind == "filtered" and not outcome.unknown):
            return              # (an asset his account does not trade: nothing to tell on every such signal)
        name = esc(outcome.broker)
        if outcome.unknown:
            text = (f"⚠️ {esc(label)} {name}: açılış emri gönderildi ama sonucu bilinmiyor; emir açılmış olabilir. "
                    "Hesabınızda kontrol edin.")
        else:
            why = re.sub(rf"^(<b>)?{re.escape(name)}(</b>)?\s*:\s*", "", outcome.text or "").strip() or "—"
            text = f"{'ℹ️' if outcome.benign else '⚠️'} {esc(label)} {name} hesabınızda açılmadı: {why}"
        await self._friend_account_note(outcome.broker, text)

    def _friend_position_saved(self, trade_id: int, before: BrokerPosition | None, after: BrokerPosition) -> None:
        """Database hook (never waits): a position of the friend's account was saved; what changed for him is told
        to him in a task of its own."""
        events = friend_position_events(before, after)
        if events and callable(getattr(self.notifier, "friend_note", None)):
            self._spawn(self._friend_position_note(trade_id, before, after, events),
                        f"friend-note-{trade_id}-{after.broker}")

    async def _friend_position_note(self, trade_id: int, before: BrokerPosition | None, after: BrokerPosition,
                                    events: list[str]) -> None:
        try:
            trade = await self.db.get_trade(trade_id)
            if trade is None:
                return
            text = friend_position_text(trade, before, after, events, self._currency.get(after.broker, ""))
            if text:
                await self.notifier.friend_note(text)
        except Exception:      # (the friend's feed never touches the trading path)
            logger.exception("The friend's note for trade %s on %s failed", trade_id, after.broker)

    def owner_close_names(self) -> list[str]:
        """The owner's own accounts a bare /pozkapat lists (never the friend's, never a manual one)."""
        return [b.name for b in self.configured_brokers
                if not self._friend_account(b) and getattr(b.config, "type", None) != "manual"]

    def _optional_name(self, name: str) -> bool:
        """``name`` is a configured optional broker (a friend's account)."""
        broker = next((b for b in self.configured_brokers if b.name == name), None)
        return broker is not None and self._is_optional(broker)

    def _skipped_optional(self, plan: TradePlan, routed: list[Broker]) -> list[tuple[str, str]]:
        """(name, why) of the optional brokers of ``plan`` that are not connected and therefore skip it (those
        :meth:`_optional_skip_notice` names), when they would have taken the asset."""
        connected = {b.name for b in routed}
        out: list[tuple[str, str]] = []
        for name in plan.broker_names or list(self.optional_down):
            if name not in self.optional_down or name in connected:
                continue
            broker = next((b for b in self.configured_brokers if b.name == name), None)
            if broker is not None and self._is_optional(broker) and self._takes(broker, plan):
                out.append((name, f"{esc(name)} bağlı değildi ({esc(self.optional_down[name])})"))
        return out

    async def _signal_time(self, plan: TradePlan) -> datetime:
        """When the trader posted the signal: its newest source message (never later than the plan itself)."""
        created = utc(plan.created_at)
        try:
            msgs = await self._load_messages(plan.source_chat_id, plan.source_message_ids)
        except Exception:
            logger.exception("Could not read the source messages of plan %s", plan.plan_id)
            msgs = []
        times = [utc(m.date) for m in msgs]
        return min(max(times), created) if times else created

    async def _missed_state(self) -> dict[str, Any]:
        try:
            data = await self.db.get_state(_MISSED_KEY, {}) or {}
        except Exception:
            logger.exception("Could not read the missed optional legs")
            return {}
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _missed_names(data: dict[str, Any]) -> set[str]:
        return {str(v.get("broker")) for v in data.values() if isinstance(v, dict) and v.get("broker")}

    async def _load_missed(self) -> None:
        """At start: the brokers with stored misses; misses older than MISSED_KEEP_SEC are dropped."""
        async with self._missed_lock:
            data = await self._missed_state()
            keep = (self._now() - timedelta(seconds=MISSED_KEEP_SEC)).isoformat()
            kept = {k: v for k, v in data.items() if isinstance(v, dict) and str(v.get("missed_at", "")) >= keep}
            if kept != data:
                try:
                    await self.db.set_state(_MISSED_KEY, kept)
                except Exception:
                    logger.exception("Could not drop the old missed optional legs")
            self._missed_brokers = self._missed_names(kept)

    async def _remember_missed(self, plan: TradePlan, trade_id: int, name: str, why: str, *,
                               raw_symbol: str | None) -> None:
        """Remember that optional broker ``name`` missed this trade before anything was sent to it (not connected,
        or its link known down), so that the owner can be asked once it is healthy (:meth:`_catch_up_check`).
        Only for an optional broker, and only while the trade is active on the owner's brokers. Never raises."""
        if not self._optional_name(name):
            return              # (the owner's own accounts are never caught up: they are told at the signal)
        try:
            trade = await self.db.get_trade(trade_id)
            if trade is None or trade.status not in ACTIVE_TRADE:
                return
            now = self._now()
            signal_at = await self._signal_time(plan)
            key = f"{trade_id}:{name}"
            item = {"trade_id": trade_id, "broker": name, "label": f"#{trade_id} {plan.base_asset} "
                    f"{plan.side.value.upper()}", "signal_at": signal_at.isoformat(), "missed_at": now.isoformat(),
                    "why": why, "raw_symbol": raw_symbol}
            async with self._missed_lock:
                data = await self._missed_state()
                keep = (now - timedelta(seconds=MISSED_KEEP_SEC)).isoformat()
                data = {k: v for k, v in data.items() if isinstance(v, dict) and str(v.get("missed_at", "")) >= keep}
                if key in data or key in self._missed_done:
                    return
                data[key] = item
                await self.db.set_state(_MISSED_KEY, data)
                self._missed_brokers = self._missed_names(data)
            logger.info("Trade #%s: optional broker %s missed it (%s); the owner is asked when it is back",
                        trade_id, name, why)
            await self._log("open_missed_optional", {"trade_id": trade_id, "broker": name, "why": why})
        except Exception:
            logger.exception("Could not remember that %s missed trade #%s", name, trade_id)

    async def _forget_missed(self, key: str) -> bool:
        """Drop one remembered miss (before the owner is asked or told about it: never twice in this process).
        True only when storage no longer holds it (read and written back here), so that a restart cannot bring it
        back: an automatic open needs that (:meth:`_catch_up_check`). Never raises."""
        self._missed_done.add(key)
        async with self._missed_lock:
            try:
                data = await self.db.get_state(_MISSED_KEY, {}) or {}
                if not isinstance(data, dict):
                    data = {}
                if data.pop(key, None) is not None:
                    await self.db.set_state(_MISSED_KEY, data)
                self._missed_brokers = self._missed_names(data)
            except Exception:
                logger.exception("Could not drop the missed optional leg %s", key)
                return False
        return True

    def _broker_healthy(self, name: str) -> None:
        """Heartbeat hook: broker ``name`` passed a health check. Its remembered misses are looked at."""
        if name in self._missed_brokers:
            self._start_catch_up_check(name)

    def _start_catch_up_check(self, name: str) -> None:
        if name in self._catching_up or not self._accepting or self._brokers_closed or self._starting:
            return
        self._catching_up.add(name)
        task = self._spawn(self._catch_up_check(name), f"catch-up-{name}")
        task.add_done_callback(lambda _t, n=name: self._catching_up.discard(n))

    async def _catch_up_check(self, name: str) -> None:
        """Optional broker ``name`` is healthy again (connected, or it passed a heartbeat check): every signal it
        missed while it was not connected is, when the conditions of :meth:`_catch_up_problem` hold, opened there
        after all in mode "otomatik" (:meth:`_auto_catch_up`: the "Evet" path without the question) or asked ONCE in
        mode "sor"; the misses that cannot be caught up are told in one notice (why for each). Each miss is dropped
        before its open / question / notice: never opened, asked or told twice. A miss that fails only because the
        broker does not answer (again) is kept for its next healthy check."""
        broker = self._broker(name)
        if broker is None or name in self.optional_down:
            return
        data = await self._missed_state()
        items = sorted(((k, v) for k, v in data.items()
                        if isinstance(v, dict) and v.get("broker") == name and k not in self._missed_done),
                       key=lambda kv: str(kv[1].get("missed_at", "")))
        asking = {(c.catch_up or {}).get("trade_id") for c in await self._catch_up_pending()
                  if (c.catch_up or {}).get("broker") == name}
        try:
            auto = await self.catch_up_mode() == "otomatik"
        except Exception:               # (never opened on a guess: the misses stay for the next healthy check)
            logger.exception("Catch-up check on %s skipped: the catch-up mode could not be read", name)
            return
        told: list[str] = []
        kept: list[str] = []
        try:
            await self._catch_up_items(broker, items, asking, auto, told, kept)
        except asyncio.CancelledError:  # (the stop: what was found so far is still told, best effort)
            if told or kept:
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await asyncio.wait_for(self._tell_not_caught_up(name, told, kept), CATCH_UP_STOP_NOTICE_SEC)
            raise
        await self._tell_not_caught_up(name, told, kept)

    async def _tell_not_caught_up(self, name: str, told: list[str], kept: list[str]) -> None:
        """``told``: the misses that will not be opened (why for each); ``kept``: those not opened now whose
        removal from storage failed (otomatik), so a restart within the age limit can still open each once.
        The friend (his account): which trades, without the reasons (they may name the owner's accounts)."""
        n = esc(name)
        for lines, word in ((told, "AÇILMAYACAK"), (kept, "şimdi açılmadı")):
            if not lines:
                continue
            labels = [line.split("</b>:", 1)[0] + "</b>" if "</b>:" in line else line for line in lines]
            await self._friend_account_note(
                name, f"ℹ️ <b>{n}</b> hesabınız yeniden bağlı. Bağlantı yokken atlanan "
                      + ("şu işlem" if len(labels) == 1 else "şu işlemler") + f" hesabınızda {word}:\n"
                      + "\n".join(labels))
        if told:
            await self._notify(
                f"ℹ️ <b>{n}</b> yeniden bağlı. Bağlantı yokken atlanan "
                + ("şu işlem" if len(told) == 1 else "şu işlemler") + f" {n} hesabında sonradan AÇILMAYACAK:\n"
                + "\n".join(told), Severity.INFO)
        if kept:
            one = len(kept) == 1
            await self._notify(
                f"ℹ️ <b>{n}</b> yeniden bağlı. Bağlantı yokken atlanan " + ("şu işlem" if one else "şu işlemler")
                + f" {n} hesabında şimdi açılmadı:\n" + "\n".join(kept)
                + f"\nBot sinyalden sonraki {fmt.fmt_duration(CATCH_UP_MAX_AGE_SEC)} içinde yeniden başlarsa şartlar "
                + ("uygunsa bir kez açılabilir." if one else "uygunsa her biri bir kez açılabilir."), Severity.INFO)

    async def _catch_up_items(self, broker: Broker, items: list[tuple[str, dict[str, Any]]], asking: set[Any],
                              auto: bool, told: list[str], kept: list[str]) -> None:
        """The loop of :meth:`_catch_up_check`: ``told`` gets the misses that are not caught up (why for each),
        ``kept`` (otomatik) those not opened now because their removal from storage failed."""
        name = broker.name
        for key, item in items:
            if not self._accepting or self._brokers_closed:
                break
            try:
                trade_id = int(item.get("trade_id"))
            except (TypeError, ValueError):
                await self._forget_missed(key)
                continue
            if trade_id in asking:                      # (already asked: never a second question)
                await self._forget_missed(key)
                continue
            try:
                trade = await self.db.get_trade(trade_id)
                # (no answer is waited for in "otomatik": only the signal's age counts, not the time left to answer)
                problem, facts, again = await self._catch_up_problem(broker, trade, item, asking=not auto)
            except Exception as exc:
                logger.exception("Catch-up check of trade #%s on %s failed", trade_id, name)
                problem, facts, again = f"kontrol sırasında hata ({esc(exc)})", {}, False
            if problem is not None and again:
                logger.info("Catch-up of trade #%s on %s waits for its next healthy check: %s", trade_id, name, problem)
                continue
            if not self._accepting or self._brokers_closed:
                break                                   # (kept: the next start looks at it, with every check)
            forgotten = await self._forget_missed(key)
            label = esc(item.get("label") or f"#{trade_id}")
            if auto and not forgotten:  # (still stored: never opened now - a restart while the order is unanswered
                # would open it again - and the next start looks at it again, with every check: no "AÇILMAYACAK")
                kept.append(f"• <b>{label}</b>: "
                            + (CATCH_UP_UNFORGOTTEN if problem is None else f"{problem}; kayıt da silinemedi"))
                await self._log("catch_up_not_offered", {"trade_id": trade_id, "broker": name,
                                                         "why": problem or CATCH_UP_UNFORGOTTEN, "kept": True})
                continue
            if problem is not None:
                told.append(f"• <b>{label}</b>: {problem}")
                await self._log("catch_up_not_offered", {"trade_id": trade_id, "broker": name, "why": problem})
                continue
            assert trade is not None
            if not auto:
                await self._ask_catch_up(broker, trade, item, facts)
                continue
            launched: list[bool] = []
            try:
                problem = await self._auto_catch_up(broker, trade, item, facts, launched=launched)
            except asyncio.CancelledError:
                if not launched:
                    told.append(f"• <b>{label}</b>: {CATCH_UP_STOPPED}")
                raise
            if problem is not None:
                told.append(f"• <b>{label}</b>: {problem}")
                await self._log("catch_up_not_offered", {"trade_id": trade_id, "broker": name, "why": problem})

    async def _auto_catch_up(self, broker: Broker, trade: TradeRecord, item: dict[str, Any],
                             facts: dict[str, Any], *, launched: list[bool] | None = None) -> str | None:
        """Mode "otomatik": open the missed trade on ``broker`` now, as the "Evet" path does (the conditions just
        checked by :meth:`_catch_up_problem`; then, under the trade lock, the fresh venue read and the trade and
        position checks again; the same open), and tell the owner (and the friend) once before its result. Returns
        why it was not opened (HTML), or None. ``launched`` gets True once the order is on its way."""
        name = broker.name
        n = esc(name)
        label = esc(item.get("label") or f"#{trade.id}")
        notice = (f"🔁 <b>{label}</b> {n} hesabında sonradan açılıyor (bağlantı yokken atlanmıştı; şartlar uygun):\n"
                  + "\n".join(self._catch_up_facts(name, trade, facts))
                  + "\nPiyasa emriyle, işlemin şu anki stop ve hedefleriyle, normal miktarla açılıyor; sonuç ayrıca "
                    "bildirilecek.")
        if not self._accepting or self._brokers_closed:
            return "bot kapanıyor"
        try:
            problem = await self._start_catch_up_leg(broker, trade, item, approval=AUTO_APPROVAL, notice=notice,
                                                     launched=launched)
        except Exception as exc:
            logger.exception("Automatic catch-up of trade #%s on %s could not be started", trade.id, name)
            problem = f"emir başlatılamadı (<code>{esc(exc)}</code>)"
        if problem is None:
            await self._log("catch_up_auto", {"trade_id": trade.id, "broker": name})
        return problem

    async def catch_up_mode(self) -> str:
        """"otomatik" or "sor" (owner's /sonradan; nothing valid stored: CATCH_UP_DEFAULT_MODE). Raises when the
        setting cannot be read: never taken for "otomatik" then."""
        mode = await self.db.get_state(_CATCH_UP_MODE_KEY)
        return mode if mode in CATCH_UP_MODES else CATCH_UP_DEFAULT_MODE

    async def _catch_up_mode_or_none(self) -> str | None:
        """The catch-up mode, or None when it cannot be read (a text must then be true in both modes)."""
        try:
            return await self.catch_up_mode()
        except Exception:
            logger.exception("Could not read the catch-up mode")
            return None

    async def catch_up_command(self, args: str) -> str:
        """/sonradan [otomatik|sor]: show or set the catch-up mode. Returns the owner's reply (HTML)."""
        names = _names([b.name for b in self.configured_brokers if self._is_optional(b)]) or "isteğe bağlı hesap"
        what = f"Bağlantı yokken atlanan {names} işlemleri"
        explain = {"otomatik": "bağlantı gelince şartlar uygunsa sormadan açılır",
                   "sor": "bağlantı gelince şartlar uygunsa Evet / Hayır diye sorulur (arkadaşınızın hesabıysa ve "
                          "/arkadas ayarlıysa ona, değilse size)"}
        arg = fold_ascii(args)                          # ("OTOMATİK", "Otomatık", "SOR")
        if not arg:
            try:
                mode = await self.catch_up_mode()
            except Exception as exc:
                logger.exception("Could not read the catch-up mode")
                return f"⚠️ Ayar şu an okunamadı (<code>{esc(exc)}</code>); biraz sonra tekrar deneyin."
            return (f"🔁 {what}: <b>{mode}</b> — {explain[mode]}. Değiştirmek için: <code>/sonradan otomatik</code> ya "
                    "da <code>/sonradan sor</code>")
        if arg not in CATCH_UP_MODES:
            return "Kullanım: <code>/sonradan otomatik</code>, <code>/sonradan sor</code> ya da <code>/sonradan</code>"
        await self.db.set_state(_CATCH_UP_MODE_KEY, arg)
        await self._log("catch_up_mode", {"mode": arg})
        return f"✅ {what} artık: <b>{arg}</b> — {explain[arg]}."

    def _catch_up_trade_problem(self, trade: TradeRecord, positions: list[BrokerPosition],
                                name: str) -> tuple[str | None, bool]:
        """(why the trade cannot be caught up on ``name`` as stored now - HTML - or None; True when it is worth looking
        again later). The trade must be OPEN with an open position on one of the owner's brokers and none of them
        closed, with a target (TP) filled or closed in part; ``name`` must have no record of it."""
        if trade.status is TradeStatus.PENDING:
            return ("işlem diğer hesaplarda bekleyen limit emri olarak duruyor (giriş henüz dolmadı); bekleyen bir "
                    "işlem sonradan eklenmez"), False
        if trade.status is TradeStatus.OPENING:
            return "işlem diğer hesaplarda hâlâ açılıyor", True        # (looked at again at the next check)
        if trade.status is not TradeStatus.OPEN:
            return f"işlem {_DONE_TRADE_TR.get(trade.status, trade.status.value)}", False
        if any(p.broker == name for p in positions) or (trade.id, name) in self._late_legs:
            return f"bu işlemin {esc(name)} hesabında zaten bir kaydı var", False
        own = [p for p in positions if not self._optional_name(p.broker)]
        if not any(p.status is PositionStatus.OPEN for p in own):
            return "işlem diğer hesaplarda açık değil", False
        for p in own:
            if p.status is PositionStatus.CLOSED:
                return f"işlem {esc(p.broker)} hesabında kapanmış (stop, hedef ya da elle)", False
            if p.status is PositionStatus.OPEN and filled_tp_prices(p):
                return f"{esc(p.broker)} hesabında bir hedef (TP) gerçekleşmiş", False
            if (p.status is PositionStatus.OPEN and p.filled_quantity > 0
                    and p.remaining_quantity < p.filled_quantity * (1.0 - 1e-9)):
                return f"{esc(p.broker)} hesabında işlemin bir kısmı kapatılmış", False
        return None, False

    @staticmethod
    def _catch_up_plan(trade: TradeRecord) -> TradePlan:
        """The plan a catch-up open sends: a market order with the trade's CURRENT stop and targets."""
        return trade.plan.model_copy(update={"entry_type": EntryType.MARKET, "stop_loss": trade.current_stop_loss,
                                             "take_profits": list(trade.current_take_profits)})

    async def _catch_up_problem(
        self, broker: Broker | None, trade: TradeRecord | None, item: dict[str, Any], *, asking: bool,
    ) -> tuple[str | None, dict[str, Any], bool]:
        """Can the trade an optional broker missed be opened there now? (why not as HTML, or None; what the question
        shows; True when the only reason is that the broker does not answer / is not connected again). The
        conditions: the trade is OPEN on the owner's brokers (a market entry or a filled limit: a pending limit is
        never caught up) with no position closed, no target (TP) filled and nothing closed in part there; the
        signal is at most CATCH_UP_MAX_AGE_SEC old (``asking``: and CATCH_UP_MIN_ANSWER_SEC are left to answer);
        the bot is not paused; the broker is connected and has no record of this trade yet; its live price is
        within the bot's normal tolerance for entering at market (:func:`near_entry` with the route's settings, the
        rule the validator uses), and not beyond the current stop or first target; and (a crypto signal on a
        broker with a reference exchange) the reference exchange's 1-minute candles since the signal reached
        neither the stop nor a target. Network reads only on the broker and the reference exchange."""
        name = broker.name if broker is not None else str(item.get("broker") or "?")
        facts: dict[str, Any] = {}
        if trade is None:
            return "işlem kaydı bulunamadı", facts, False
        problem, again = self._catch_up_trade_problem(trade, await self.db.broker_positions(trade.id), name)
        if problem is not None:
            return problem, facts, again
        facts["open_on"] = [p.broker for p in await self.db.broker_positions(trade.id)
                            if not self._optional_name(p.broker) and p.status is PositionStatus.OPEN]
        now = self._now()
        signal_at = _when(item.get("signal_at")) or utc(trade.plan.created_at)
        age = max(0.0, (now - signal_at).total_seconds())
        facts["signal_at"], facts["age_sec"] = signal_at, age
        limit = fmt.fmt_duration(CATCH_UP_MAX_AGE_SEC)
        if age > CATCH_UP_MAX_AGE_SEC:
            return (f"sinyalin üzerinden {fmt.fmt_duration(age)} geçti; sonradan açma yalnızca sinyalden sonraki "
                    f"{limit} içinde yapılır"), facts, False
        if asking and CATCH_UP_MAX_AGE_SEC - age < CATCH_UP_MIN_ANSWER_SEC:
            return (f"sinyalin üzerinden {fmt.fmt_duration(age)} geçti; {limit} sınırına kadar yanıt için yeterli "
                    "süre kalmadı"), facts, False
        if await self._is_paused():
            return "yeni işlem açma duraklatılmış (/devam ile açılır)", facts, False
        if broker is None or name in self.optional_down or self._broker(name) is not broker:
            return f"{esc(name)} yine bağlı değil", facts, True
        plan = self._catch_up_plan(trade)
        if not self._takes(broker, plan):
            return self._not_taken_text(broker, plan, named=False), facts, False
        try:
            sym = await broker.resolve_symbol(plan.base_asset, plan.quote_asset, plan.market_type,
                                              item.get("raw_symbol"))
            if sym is None:
                return f"{esc(instrument_label(plan))} bu hesapta işlem görmüyor", facts, False
            quote = await broker.get_quote(sym)
        except BrokerUnavailableError as exc:
            return f"{esc(name)} yine yanıt vermiyor (<code>{esc(exc)}</code>)", facts, True
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            return f"{esc(name)} yine yanıt vermiyor (istek yarıda kesildi)", facts, True
        except Exception as exc:
            return f"{esc(name)} fiyatı alınamadı (<code>{esc(exc)}</code>)", facts, False
        if not (quote.bid > 0 and quote.ask > 0):
            return f"{esc(name)} fiyatı geçersiz (alış {quote.bid}, satış {quote.ask})", facts, False
        mult = price_multiplier(sym.extra)
        offset, offset_problem = await self._compute_price_offset(broker, plan, quote, mult)
        if offset_problem:
            return offset_problem, facts, False
        live_px = quote.entry_price_for(plan.side)                  # on the broker's prices
        live_sig = unshift_price(live_px, offset) / mult            # on the signal's chart
        stop_b = shift_price(plan.stop_loss * mult, offset)
        tps_b = shifted_take_profits(scaled_take_profits(plan.take_profits, mult), offset)
        facts.update(symbol=sym.broker_symbol, live=live_px, live_sig=live_sig, stop_b=stop_b,
                     tps_b=[tp.price for tp in tps_b], shifted=bool(offset) or mult != 1.0)
        problem = _price_problem(plan.side, quote, stop_b, tps_b[0].price if tps_b else None)
        if problem:
            return esc(problem), facts, False
        entry = trade.plan.entry_price
        if not entry:
            return "sinyalin giriş fiyatı bilinmiyor; fiyat farkı kontrol edilemedi", facts, False
        risk = self._plan_risk(trade.plan)
        if not near_entry(live_sig, entry, trade.plan.stop_loss, risk):
            tolerance = fmt.fmt_pct(risk.market_entry_tolerance_pct)
            tol_r = getattr(risk, "market_entry_tolerance_r", None)
            if tol_r:
                tolerance += f" ya da stop mesafesinin {fmt.fmt_number(float(tol_r))} katı"
            return (f"anlık fiyat ({fmt_price(live_sig)}) sinyal fiyatından ({fmt_price(entry)}) "
                    f"{fmt.fmt_pct(_distance_pct(live_sig, entry))} uzak; botun piyasa emriyle giriş sınırı sinyal "
                    f"fiyatından en fazla {tolerance}"), facts, False
        touched = await self._touched_since(broker, trade, signal_at, now)
        if touched:
            return touched, facts, False
        equity = 0.0
        if not getattr(broker.config, "risk_usd", None):
            try:
                equity = await broker.get_equity()
            except BrokerUnavailableError as exc:
                return f"{esc(name)} yine yanıt vermiyor (<code>{esc(exc)}</code>)", facts, True
            except Exception as exc:
                return f"{esc(name)} hesap değeri okunamadı (<code>{esc(exc)}</code>)", facts, False
        facts["amount"] = broker_risk_amount(broker, equity, plan)
        facts["ccy"] = self._currency.get(name, "")
        return None, facts, False

    async def _touched_since(self, broker: Broker, trade: TradeRecord, signal_at: datetime,
                             now: datetime) -> str | None:
        """HTML reason when the price reached the trade's stop or one of its targets since the signal (the original
        or the current levels; the minute of the signal counts too), read from the 1-minute candles of the broker's
        reference exchange - a crypto signal on a broker with ``reference_exchange`` only (its levels come from that
        chart). None otherwise. Candles that cannot be read: the reason (it cannot be ruled out)."""
        ref_id = getattr(broker.config, "reference_exchange", None)
        if not ref_id or not is_crypto_plan(trade.plan, self._plan_kind(trade.plan)):
            return None
        fetch = getattr(self.reference_prices, "candles", None)
        if fetch is None:
            return None
        since = int(signal_at.timestamp() * 1000) // _MINUTE_MS * _MINUTE_MS
        try:
            rows = await fetch(ref_id, trade.plan.base_asset, since, int(now.timestamp() * 1000))
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            rows = None
        except Exception:
            logger.exception("Reference candles failed for %s on %s", trade.plan.base_asset, ref_id)
            rows = None
        where = esc(ref_label(ref_id))
        if rows is None:
            return (f"{where} fiyat geçmişi okunamadı; sinyalden bu yana fiyatın stopa veya bir hedefe değip "
                    "değmediği bilinmiyor")
        lows = [float(low) for open_ms, low, high in rows if open_ms >= since and low > 0 and high > 0]
        highs = [float(high) for open_ms, low, high in rows if open_ms >= since and low > 0 and high > 0]
        if not lows:
            return None
        lo, hi = min(lows), max(highs)
        long = trade.plan.side is Side.LONG
        stops = [trade.plan.stop_loss, trade.current_stop_loss]
        targets = [tp.price for tp in [*trade.plan.take_profits, *trade.current_take_profits]]
        stop = max(stops) if long else min(stops)
        if (lo <= stop) if long else (hi >= stop):
            return (f"sinyalden bu yana fiyat stop seviyesine ({fmt_price(stop)}) değmiş ({where} en "
                    f"{'düşük' if long else 'yüksek'} {fmt_price(lo if long else hi)})")
        if targets:
            first = min(targets) if long else max(targets)
            if (hi >= first) if long else (lo <= first):
                return (f"sinyalden bu yana fiyat bir hedefe ({fmt_price(first)}) değmiş ({where} en "
                        f"{'yüksek' if long else 'düşük'} {fmt_price(hi if long else lo)})")
        return None

    async def _ask_catch_up(self, broker: Broker, trade: TradeRecord, item: dict[str, Any],
                            facts: dict[str, Any]) -> None:
        """Ask the owner (✅ Evet / ❌ Hayır) whether the trade ``broker`` missed is to be opened there now."""
        name = broker.name
        plan = self._catch_up_plan(trade)
        now = self._now()
        signal_at: datetime = facts["signal_at"]
        expires = min(now + timedelta(seconds=CATCH_UP_ASK_SEC), signal_at + timedelta(seconds=CATCH_UP_MAX_AGE_SEC))
        label = str(item.get("label") or f"#{trade.id} {plan.base_asset} {plan.side.value.upper()}")
        n = esc(name)
        missed = f"Bu sinyal geldiğinde {n} bağlı değildi (bağlantısı yoktu ya da kopuktu); işlem orada açılmadı."
        rest = [*self._catch_up_facts(name, trade, facts),
                f"Evet derseniz şartlar o an yeniden kontrol edilir; uygunsa {n} hesabında piyasa emriyle, işlemin o "
                "anki stop ve hedefleriyle, normal miktarla açılır. Hayır derseniz bu hesapta bir şey yapılmaz."]
        lines = [f"{missed} İşlem {_accounts(facts.get('open_on') or [])} açık. {n} şimdi yeniden bağlı.", *rest]
        # (the friend's copy: his account only - never where else the trade is open)
        friend_lines = [f"{missed} {n} şimdi yeniden bağlı.", *rest]
        await self._send_catch_up_question(broker, trade, item, facts, lines, label, now, expires, signal_at,
                                           friend_lines=friend_lines)

    def _catch_up_facts(self, name: str, trade: TradeRecord, facts: dict[str, Any]) -> list[str]:
        """The lines (HTML) a catch-up question / notice shows: signal and live price, stop, targets, the risk."""
        plan = self._catch_up_plan(trade)
        n = esc(name)
        shifted = bool(facts.get("shifted"))
        lines = [(f"• Sinyal fiyatı: {fmt_price(trade.plan.entry_price)} "
                  f"({fmt.fmt_duration(float(facts.get('age_sec') or 0.0))} önce)")]
        if shifted:
            lines.append(f"• Şimdiki fiyat: {fmt_price(facts['live'])} ({n} fiyatı; sinyal grafiğinde "
                         f"~{fmt_price(facts['live_sig'])})")
        else:
            lines.append(f"• Şimdiki fiyat ({n}): {fmt_price(facts['live'])}")
        stop_line = f"• Stop: {fmt_price(plan.stop_loss)}"
        if shifted:
            stop_line += f" ({n} fiyatıyla {fmt_price(facts['stop_b'])})"
        if not _same_price(plan.stop_loss, trade.plan.stop_loss):
            stop_line += f" — sinyalde {fmt_price(trade.plan.stop_loss)} idi, sonradan taşındı"
        lines.append(stop_line)
        if plan.take_profits:
            tp_line = "• Hedef: " + " / ".join(fmt_price(tp.price) for tp in plan.take_profits)
            if shifted:
                tp_line += f" ({n} fiyatıyla " + " / ".join(fmt_price(p) for p in facts.get("tps_b") or []) + ")"
            if [tp.price for tp in plan.take_profits] != [tp.price for tp in trade.plan.take_profits]:
                tp_line += " — sonradan değişti"
            lines.append(tp_line)
        else:
            lines.append("• Hedef: yok")
        ccy = esc(facts.get("ccy") or "")
        risk_line = f"• {n} hesabında risk: {_money(float(facts.get('amount') or 0.0))} {ccy}".rstrip()
        risk_line += " (stop çalışırsa yaklaşık kayıp)"
        live_sig = float(facts.get("live_sig") or 0.0)
        if abs(live_sig - plan.stop_loss) < abs(live_sig - trade.plan.stop_loss) * (1.0 - 1e-9):
            # (sized from the signal's own stop, see _open_on_broker size_stop)
            risk_line += "; miktar sinyalin ilk stopuna göre hesaplanır, şimdiki stopta kayıp bundan az olur"
        lines.append(risk_line)
        return lines

    async def _send_catch_up_question(self, broker: Broker, trade: TradeRecord, item: dict[str, Any],
                                      facts: dict[str, Any], lines: list[str], label: str, now: datetime,
                                      expires: datetime, signal_at: datetime,
                                      friend_lines: list[str] | None = None) -> None:
        name = broker.name
        n = esc(name)
        plan = self._catch_up_plan(trade)
        action = ParsedAction(
            action=ActionType.OPEN, base_asset=plan.base_asset, quote_asset=plan.quote_asset,
            market_type=plan.market_type, side=plan.side, entry_type=EntryType.MARKET,
            entry_price=trade.plan.entry_price, stop_loss=plan.stop_loss, take_profits=list(plan.take_profits),
            risk_r=plan.risk_r, target_trade_id=trade.id, confidence=1.0,
            summary_tr=f"{label}: {name} hesabında sonradan açma")
        conf = PendingConfirmation(
            id=await self._new_conf_id(), kind="catch_up", action=action, plan=None,
            market_price=facts.get("live_sig"), source_chat_id=trade.plan.source_chat_id, source_message_ids=[],
            created_at=now, expires_at=expires,
            catch_up={"trade_id": trade.id, "broker": name, "label": label, "signal_at": signal_at.isoformat(),
                      "raw_symbol": item.get("raw_symbol"),
                      "question": f"{esc(label)} {n} hesabında da açılsın mı?",
                      # who answers it: the owner's friend set now (/arkadas) for the friend's account, else the
                      # owner (None)
                      "decider": self._friend_chat if self._friend_account(broker) else None,
                      "details": "\n".join(lines),
                      "friend_details": "\n".join(friend_lines if friend_lines is not None else lines)},
        )
        await self._post_question(conf)
        await self._log("catch_up_asked", {"id": conf.id, "trade_id": trade.id, "broker": name,
                                           "live": facts.get("live"), "entry": trade.plan.entry_price})
        logger.info("Asked owner (catch_up %s): open trade #%s on %s after all?", conf.id, trade.id, name)

    @staticmethod
    def _catch_up_ref(conf: PendingConfirmation) -> dict[str, Any]:
        info = conf.catch_up or {}
        return {"trade_id": info.get("trade_id"), "broker": info.get("broker")}

    async def _approve_catch_up(self, conf: PendingConfirmation, *, who: str = "",
                                approval: str = "onayınızla") -> str:
        """The owner said "Evet" (conf lock held): every condition is checked again now; then the trade is opened on
        that broker - a market order with the trade's current stop and targets, sized as a normal open (never from a
        stop moved closer than the signal's own) - in the background, watched like a late leg (changes of the trade
        meanwhile reach it; its result is reported when the broker answers)."""
        info = conf.catch_up or {}
        name = str(info.get("broker") or "?")
        n = esc(name)
        try:
            trade_id = int(info.get("trade_id"))
        except (TypeError, ValueError):
            trade_id = 0
        broker = self._broker(name)
        trade = await self.db.get_trade(trade_id) if trade_id else None
        try:
            problem, _facts, _again = await self._catch_up_problem(broker, trade, dict(info), asking=False)
        except Exception as exc:
            logger.exception("Catch-up approval %s: the check failed", conf.id)
            problem = f"kontrol sırasında hata (<code>{esc(exc)}</code>)"
        if problem is None and (not self._accepting or self._brokers_closed):
            return SHUTDOWN_TEXT
        if problem is None:
            assert broker is not None and trade is not None
            conf.status = ConfirmationStatus.APPROVED          # first: never approvable again (a crash below)
            await self._save_confirmation(conf)
            self._disarm_expiry(conf.id)
            try:
                problem = await self._start_catch_up_leg(broker, trade, info, approval=approval)
            except Exception as exc:
                logger.exception("Catch-up approval %s: the open could not be started", conf.id)
                problem = f"emir başlatılamadı (<code>{esc(exc)}</code>)"
            if problem is None:
                text = (f"✅ Evet{who}: {n} hesabına emir gönderiliyor (işlemin şu anki stop ve hedefleriyle); sonuç "
                        "ayrıca bildirilecek.")
                await self._finish(conf, ConfirmationStatus.APPROVED, text)
                return text
        text = f"⛔ {n} hesabında işlem açılmadı: {problem}."
        await self._finish(conf, ConfirmationStatus.REJECTED, text)
        await self._log("catch_up_refused", {"id": conf.id, **self._catch_up_ref(conf), "why": problem})
        return text

    async def _start_catch_up_leg(self, broker: Broker, trade: TradeRecord, info: dict[str, Any], *,
                                  approval: str = "onayınızla", notice: str | None = None,
                                  launched: list[bool] | None = None) -> str | None:
        """Start the approved catch-up open (see :meth:`_approve_catch_up`). Returns why it was not started (HTML).
        Under the trade lock the trade's positions on the owner's brokers are first read from their venues (one sync,
        as a monitor pass does: a stop or target that filled there since the monitor's last look is seen), then the
        trade is checked again; the open itself runs outside the lock. Once the bot began to stop, nothing is sent.
        ``notice``: told (after the lock) once the open has started and before its result can be told; ``launched``
        gets True once the order is on its way."""
        name = broker.name
        async with self.trade_lock(trade.id):
            began = time.monotonic()
            try:
                await self.monitor.sync_trade(trade.id)     # (the optional brokers' syncs run aside: not waited for)
            except asyncio.CancelledError:
                if not stray_cancel():
                    raise
                return "işlemin diğer hesaplardaki durumu şu an okunamadı (istek yarıda kesildi)"
            except Exception as exc:
                logger.exception("Catch-up of trade #%s on %s: the sync before the open failed", trade.id, name)
                return f"işlemin diğer hesaplardaki durumu şu an okunamadı (<code>{esc(exc)}</code>)"
            fresh = await self.db.get_trade(trade.id)
            if fresh is None:
                return "işlem kaydı bulunamadı"
            positions = await self.db.broker_positions(trade.id)
            problem, _again = self._catch_up_trade_problem(fresh, positions, name)
            if problem is not None:
                return problem
            # (every open position of the owner's brokers must have been read from its venue by THIS sync: one that
            # did not get its broker's turn, failed, or whose broker is away keeps a state that may be old)
            unread = [p.broker for p in positions if not self._optional_name(p.broker)
                      and p.status in ACTIVE_POSITION and not self.monitor.synced_since(trade.id, p.broker, began)]
            if unread:
                return f"{_accounts(unread)} pozisyonun durumu şu an okunamadı"
            if not self._accepting or self._brokers_closed:     # (a stop began meanwhile: no order after it)
                return "bot kapanıyor"
            plan = self._catch_up_plan(fresh)
            flow = _OpenFlow(released=True)     # the leg writes its position under the trade lock itself
            task = asyncio.ensure_future(self._open_leg(
                broker, plan, fresh, info.get("raw_symbol"), flow, mute_errors=True, size_stop=fresh.plan.stop_loss))
            task.set_name(f"open-{plan.plan_id}-{name}-catch-up")
            if launched is not None:
                launched.append(True)
            label = str(info.get("label") or f"#{fresh.id} {plan.base_asset} {plan.side.value.upper()}")
            leg = self._watch_late_leg(fresh, plan, name, task, label, catch_up=True, approval=approval)
            await self._late_state(add=[leg])
        try:
            if notice is not None:
                await self._notify(notice, Severity.INFO)
                await self._friend_account_note(broker.name, notice)     # (about his account only)
        finally:
            leg.announced.set()                 # nothing else reports it: its own notice comes when it answers
        await self._log("catch_up_open", {"trade_id": trade.id, "broker": name})
        return None

    async def _restore_confirmations(self) -> None:
        now = self._now()
        for conf in [*await self.db.pending_confirmations(), *await self._catch_up_pending()]:
            if utc(conf.expires_at) <= now:
                await self._expire(conf.id)
            else:
                self._arm_expiry(conf)

    async def _reconcile_trades(self) -> None:
        """After a restart: fix trade statuses and flag trades whose opening was interrupted."""
        for trade in await self.db.active_trades():
            positions = await self.db.broker_positions(trade.id)
            if positions:
                status = rollup_status(positions)
                if status is not trade.status:
                    await self.db.update_trade(trade.id, status=status)
                if trade.status is TradeStatus.OPENING:   # interrupted while sending: other brokers unknown
                    saved = ", ".join(esc(p.broker) for p in positions)
                    await self._notify(
                        f"#{trade.id} {esc(trade.plan.base_asset)} işlemi gönderilirken sistem durdu. Kayıtlı "
                        f"pozisyonlar: {saved}. Diğer hesaplarda kayıtsız emir/pozisyon olabilir; elle kontrol edin.",
                        Severity.WARNING,
                    )
                continue
            await self.db.update_trade(trade.id, status=TradeStatus.FAILED,
                                       note="açılış yarıda kaldı (yeniden başlatma)")
            await self._notify(
                f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} işlemi açılırken sistem "
                "durdu; kayıtlı pozisyon yok. Borsada/brokerda açık emir veya pozisyon olup olmadığını "
                "elle kontrol edin.",
                Severity.WARNING,
            )

    async def _late_state(self, *, add: list[_LateLeg] | None = None, remove: list[_LateLeg] | None = None,
                          update: list[_LateLeg] | None = None) -> None:
        """Keep in storage which legs are waiting for their broker: after a restart nothing else would tell that
        an order may exist there without a record (the trade itself is no longer OPENING). With each leg, what the
        bot promised to do with its position once it is known (``update``: rewritten for legs still stored; see
        :meth:`_late_promises`), so the restart notice can name it."""
        if not (add or remove or update):
            return
        async with self._late_state_lock:
            try:
                data = await self.db.get_state(_LATE_KEY, {}) or {}
                if not isinstance(data, dict):
                    data = {}
                for leg in add or []:
                    data[f"{leg.trade_id}:{leg.broker}"] = {"trade_id": leg.trade_id, "broker": leg.broker,
                                                            "label": leg.label, "since": self._now().isoformat(),
                                                            **self._late_promises(leg)}
                for leg in update or []:
                    item = data.get(f"{leg.trade_id}:{leg.broker}")
                    if isinstance(item, dict):      # (never brings back a leg that was booked and removed)
                        item.update(self._late_promises(leg))
                for leg in remove or []:
                    data.pop(f"{leg.trade_id}:{leg.broker}", None)
                await self.db.set_state(_LATE_KEY, data)
            except Exception:
                logger.exception("Could not store the late open legs")

    @staticmethod
    def _late_promises(leg: _LateLeg) -> dict[str, Any]:
        """Plain Turkish: the changes the bot promised to apply to a late leg's position once it is known (its
        ``missed_plans``) and why it is to be closed at once (``close_on_arrival``) - lost with the process otherwise."""
        changes = [(p.summary_tr or p.action.value).removeprefix(f"{leg.label}: ") for p in leg.missed_plans]
        return {"changes": changes, "close": leg.close_on_arrival}

    async def _report_interrupted_legs(self) -> None:
        """After a restart: legs that were still waiting for their broker when the process stopped."""
        try:
            data = await self.db.get_state(_LATE_KEY, {}) or {}
        except Exception:
            logger.exception("Could not read the late open legs")
            return
        if not isinstance(data, dict) or not data:
            return
        for item in data.values():
            if not isinstance(item, dict):
                continue
            broker = esc(item.get("broker") or "?")
            text = (f"⚠️ {esc(item.get('label') or '#' + str(item.get('trade_id')))}: bot durduğunda {broker} emrine "
                    f"henüz yanıt gelmemişti. Emrin açılıp açılmadığı bilinmiyor; {broker} hesabında kayıtsız emir veya "
                    "pozisyon olabilir, elle kontrol edin.")
            changes = [str(c) for c in item.get("changes") or [] if c]
            if item.get("close"):
                # (the trader's trade was over: what that order opened was to be closed at once)
                text += (f" Bu arada işlem kapatılmıştı ({esc(item.get('close'))}): emir açıldıysa {broker} hesabında "
                         "elle kapatın.")
            elif changes:
                text += (f" Açılırsa şu değişiklikler uygulanacaktı: {esc('; '.join(changes))}; emir açıldıysa bunları "
                         f"{broker} hesabında elle uygulayın.")
            await self._notify(text, Severity.WARNING)
        async with self._late_state_lock:
            try:
                await self.db.set_state(_LATE_KEY, {})
            except Exception:
                logger.exception("Could not clear the late open legs")

    async def _startup_text(self) -> str:
        mode = "🧪 DRY-RUN (gerçek emir gönderilmez)" if self.config.dry_run else "🔴 CANLI (gerçek emirler)"
        names = ", ".join(esc(b.name) for b in self.brokers) or "yok"
        lines = [
            "🚀 <b>Kopya-trade motoru başladı</b>",
            f"Mod: {mode}",
            f"Brokerlar: {names}",
        ]
        if self.failed_brokers:
            lines.append("❌ Bağlanamayan: " + ", ".join(
                esc(n) + (" (arka planda yeniden deneniyor)" if n in self._retrying else "")
                for n in self.failed_brokers))
        if self._connecting:
            lines.append("⏳ Hâlâ bağlanıyor: " + ", ".join(esc(n) for n in sorted(self._connecting))
                         + " (isteğe bağlı hesap; bağlanınca haber verilecek, o zamana kadar gelen sinyaller bu "
                         "hesapta açılmaz)")
        lines.append(f"Kaynak sohbet: {len(self.config.telegram.source_chats)}")
        if self.config.telegram.topics:
            lines.append(self._routes_text())
        lines.append(f"Risk: 1R = {esc(self._risk_per_r_text())}")
        pending = [*await self.db.pending_confirmations(), *await self._catch_up_pending()]
        if pending:
            lines.append(f"Bekleyen onay: {len(pending)}")
        if await self._is_paused():
            lines.append("⏸ Yeni işlem açma DURAKLATILMIŞ (/devam ile açın).")
        return "\n".join(lines)

    def _routes_text(self) -> str:
        """HTML: followed forum topics and their brokers."""
        connected = {b.name for b in self.brokers}

        def brokers_of(route: TopicRoute) -> str:
            if not route.brokers:
                return "tüm brokerlar"
            return ", ".join(esc(n) + ("" if n in connected else " ⏳" if n in self._connecting else " ❌")
                             for n in route.brokers)

        items = [f"{esc(r.name)} ('{esc(' / '.join(r.title_contains))}') → {brokers_of(r)}"
                 for r in self.config.telegram.topics]
        return "Takip edilen konular: " + "; ".join(items) + " (diğer konular yok sayılır)"

    def begin_shutdown(self) -> None:
        """Stop accepting new work (message batches, edits, approvals, corrections, /kapat); running
        order flows and the monitor's current pass are left to finish. Idempotent."""
        if self._accepting:
            logger.info("Engine: shutdown requested; no new work is accepted")
        self._accepting = False
        self.monitor.request_stop()

    def _busy(self) -> bool:
        if any(not t.done() for t in self._critical):
            return True
        if self._open_lock.locked() or any(lock.locked() for lock in self._trade_locks.values()):
            return True
        return self._monitor_task is not None and not self._monitor_task.done()

    async def drain(self, timeout: float) -> bool:
        """Wait until no order flow, trade lock or monitor pass is running. False on timeout."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        while self._busy():
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(0.05)
        return True

    async def stop(self, *, grace_sec: float | None = None) -> None:
        """Graceful stop: no new work, wait (up to ``grace_sec``) for running order flows and the
        monitor's current pass, then cancel timers and close the brokers."""
        self.begin_shutdown()
        grace = self.shutdown_grace_sec if grace_sec is None else grace_sec
        if not await self.drain(grace):
            running = sorted(t.get_name() for t in self._critical if not t.done())
            logger.error("Shutdown: order flows still running after %.0fs: %s", grace, running)
            await self._notify(
                f"⚠️ Kapanırken süren emir işlemleri {fmt.fmt_number(float(grace))} sn içinde bitmedi "
                f"({esc(', '.join(running) or 'izleme')}). Bot yeniden başlayınca açık pozisyonları ve stopları "
                "borsada/brokerda kontrol edin.",
                Severity.WARNING,
            )
        self._brokers_closed = True       # set right after the drain check: no new order flow can start
        tasks: list[asyncio.Task[Any]] = []
        if self._monitor_task is not None:
            tasks.append(self._monitor_task)
            self._monitor_task = None
        tasks += list(self._tasks)
        self._expiry_tasks.clear()
        self._incomplete.clear()
        self._retry_tasks.clear()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        # (after the engine's own jobs ended - one may have been sending a question - and before the notifier stops)
        await self._close_catch_up_questions("Bot kapandı")
        for broker in self.brokers:
            try:
                await broker.close()
            except asyncio.CancelledError:
                if not stray_cancel():
                    raise
                logger.error("Closing broker %s was cancelled from the inside (no cancel request)", broker.name)
            except Exception:
                logger.exception("Error closing broker %s", broker.name)
        if self._own_oracle and hasattr(self.prices, "close"):
            try:
                await self.prices.close()
            except Exception:
                logger.debug("oracle close failed", exc_info=True)
        if self._own_reference and hasattr(self.reference_prices, "close"):
            try:
                await self.reference_prices.close()
            except Exception:
                logger.debug("reference oracle close failed", exc_info=True)
        logger.info("Engine stopped")

    # ------------------------------------------------------------------ incoming messages
    async def on_messages_ready(self, chat_id: int, sender_id: int | None, topic_id: int | None = None) -> None:
        """A sender's messages in a chat (``topic_id``: forum topic, None = no topic / General) are ready."""
        if not self._accepting:
            # Left unconsumed: the listener re-triggers recent unprocessed messages after the restart.
            logger.info("Shutting down: batch of %s/%s (topic %s) not processed", chat_id, sender_id, topic_id)
            return
        key = stream_key(chat_id, sender_id, topic_id)
        async with self._sender_lock(key):
            await self._process_batch(key)

    async def _process_batch(self, key: _Key) -> None:
        chat_id, sender_id, topic_id = _key_parts(key)
        tg = self.config.telegram
        now = self._now()
        query: dict[str, Any] = dict(
            since=now - timedelta(seconds=tg.context_window_sec),
            sender_id=sender_id,
            only_unconsumed=True,
            limit=tg.max_context_messages,
        )
        if topic_id is not None:
            query["topic_id"] = topic_id        # only that forum topic's messages
        msgs = await self.db.recent_messages(chat_id, **query)
        msgs = await self._with_failed_messages(key, msgs)
        # Never mix topics in one batch (a General batch is not filtered by storage); the other topics'
        # messages stay unconsumed for their own batch. In a non-forum group every topic_id is None.
        msgs = [m for m in msgs if m.topic_id == topic_id]
        if not msgs:
            self._clear_parse_failures(key)
            return
        batch_ids = [m.message_id for m in msgs]
        route, title = self._route_of(msgs)
        if tg.topics and route is None:
            # Not one of the followed topics (chat, analysis, results...): consumed without reading.
            await self.db.mark_consumed(chat_id, batch_ids)
            self._clear_parse_failures(key, batch_ids)
            logger.info("Topic %r (id %s) is not followed: messages %s ignored", title, topic_id, batch_ids)
            await self._log("topic_ignored", {"chat_id": chat_id, "topic_id": topic_id, "topic_title": title,
                                              "message_ids": batch_ids})
            if title is None and topic_id is not None:
                # Not "another topic": the topic's title is unknown, so it may well be one of the followed ones.
                await self._notify_once(
                    "topic-unknown",
                    "⚠️ Kaynak gruptan gelen bir mesajın hangi konuya (topic) ait olduğu belirlenemedi; mesaj "
                    f"okunmadan kapatıldı (mesaj id: {esc(', '.join(str(i) for i in batch_ids))}). Takip edilen "
                    "konulardan birindeyse bu mesajdan işlem AÇILMADI; grubu kontrol edin.",
                    Severity.WARNING,
                )
            return
        if not await self._worth_reading(msgs, route):
            await self.db.mark_consumed(chat_id, batch_ids)
            self._clear_parse_failures(key, batch_ids)
            logger.debug("Prefilter: %s ignored", batch_ids)
            return

        reply_to = await self._reply_context(chat_id, msgs)
        ctx = await self._parse_context(route, title, reply_to, now=now)
        try:
            result = await self.parser.parse(msgs, ctx)
        except ParserError as err:
            await self._on_parse_error(key, msgs, err, transient=is_transient_parse_error(err))
            return
        except Exception as err:   # a bug, not an API hiccup: do not loop on it
            logger.exception("Parser crashed")
            await self._on_parse_error(key, msgs, err, transient=False)
            return
        self._clear_parse_failures(key, batch_ids)
        actions = self._fill_used_ids(result.actions, batch_ids)
        await self._log("parsed", {
            "chat_id": chat_id, "message_ids": batch_ids, "model": result.model,
            "actions": [a.model_dump(mode="json") for a in actions],
            **({"topic_id": topic_id, "route": route.name} if route is not None else {}),
        })

        incompletes = [a for a in actions if a.action is ActionType.INCOMPLETE]
        kept_for_incomplete = {i for a in incompletes for i in a.used_message_ids}
        decided = False
        for action in actions:
            if action.action is ActionType.INCOMPLETE:
                continue
            # A message an incomplete reading keeps stays unconsumed for it, whatever other action also
            # lists it: consuming it would make the incomplete watch expire silently (the owner never
            # asked). A later re-read of it is guarded: an OPEN by message_already_traded, a management
            # action by message_already_applied.
            ids = [i for i in action.used_message_ids if i not in kept_for_incomplete]
            try:
                if action.action is ActionType.NONE:
                    await self.db.mark_consumed(chat_id, ids)
                    await self._handle_none(action, chat_id)
                    continue
                # Decided: consume BEFORE sending orders (never execute a signal twice).
                await self.db.mark_consumed(chat_id, ids)
                decided = True
                # Each action has the reply context of its own messages (the parser saw the batch's newest one).
                own_reply, action = await self._action_reply(chat_id, msgs, action)
                if action.action is ActionType.OPEN:
                    await self._handle_open(action, chat_id, reply_to=own_reply, route=route)
                else:
                    await self._handle_management(action, chat_id, reply_to=own_reply, route=route)
            except Exception as exc:
                logger.exception("Handling %s failed", action.action.value)
                await self.db.mark_consumed(chat_id, ids)
                await self._notify(
                    f"Sinyal işlenirken hata ({esc(action.summary_tr or action.action.value)}): "
                    f"<code>{esc(exc)}</code>",
                    Severity.ERROR,
                )
        if incompletes:
            # One watch per (chat, sender); the newest incomplete reading replaces older ones.
            ids_all = list(dict.fromkeys(i for a in incompletes for i in a.used_message_ids))
            self._watch_incomplete(key, incompletes[-1].model_copy(update={"used_message_ids": ids_all}),
                                   route=route)
        elif decided:
            self._cancel_incomplete(key)
        # Messages the parser saw but did not keep for an incomplete signal are done.
        leftover = [i for i in batch_ids if i not in kept_for_incomplete]
        await self.db.mark_consumed(chat_id, leftover)

    @staticmethod
    def _fill_used_ids(actions: list[ParsedAction], batch_ids: list[int]) -> list[ParsedAction]:
        """Actions without used_message_ids get the batch messages no other action claimed
        (a NONE never takes messages another action uses)."""
        claimed = {i for a in actions for i in a.used_message_ids}
        free = [i for i in batch_ids if i not in claimed]
        out: list[ParsedAction] = []
        for a in actions:
            if not a.used_message_ids:
                ids = free if (free or a.action is ActionType.NONE) else batch_ids
                a = a.model_copy(update={"used_message_ids": list(ids)})
            out.append(a)
        return out

    @staticmethod
    def _none_is_unsure(action: ParsedAction) -> bool:
        return bool(action.ambiguities) or action.confidence < NONE_ASK_BELOW_CONFIDENCE

    async def _with_failed_messages(self, key: _Key, msgs: list[StoredMessage]) -> list[StoredMessage]:
        """Add the exact messages whose parse failed transiently (a retry is pending) to ``msgs``: the
        context window may have moved past them while the model was unreachable. Messages that another
        path consumed meanwhile are forgotten; messages that are gone from storage are given up with the
        final notice (never silently)."""
        failed = self._failed_ids.get(key)
        if not failed:
            return msgs
        chat_id = key[0]
        ids = list(failed)
        stored = await self._load_messages(chat_id, ids)
        found = {m.message_id for m in stored}
        gone = [i for i in ids if i not in found]
        handled = [m.message_id for m in stored if m.consumed]
        if handled:
            logger.info("Failed-parse messages %s were handled meanwhile; no retry for them", handled)
        if gone:
            attempts = max(failed.get(i, 0) for i in gone)
            await self._log("parse_failed", {"chat_id": chat_id, "message_ids": gone, "error": "messages gone",
                                             "transient": True})
            await self.db.mark_consumed(chat_id, gone)
            await self._remember_outcome(chat_id, gone, "parse_failed", None)
            await self._notify(
                f"Sinyal {attempts} denemede okunamadı ve mesaj artık bulunamıyor (id: "
                f"{esc(', '.join(str(i) for i in gone))}).\n"
                "Tekrar denenmeyecek: bu mesajdan işlem açılmadı ve sonradan otomatik açılmayacak. Gerekiyorsa "
                "kaynak grupta kontrol edip işlemi elle açın.",
                Severity.WARNING,
            )
        self._clear_parse_failures(key, gone + handled)
        known = {m.message_id for m in msgs}
        extra = [m for m in stored if not m.consumed and m.message_id not in known]
        if not extra:
            return msgs
        return sorted([*msgs, *extra], key=lambda m: (utc(m.date), m.message_id))

    def _clear_parse_failures(self, key: _Key, ids: list[int] | None = None) -> None:
        """Forget the transient-failure state of ``ids`` (all of the key's when None). When no failed
        message is left, the counter is reset and a pending retry is cancelled: the state never leaks
        into the next signal of this sender."""
        failed = self._failed_ids.get(key)
        if failed is not None and ids is not None:
            for i in ids:
                failed.pop(i, None)
        if ids is None or not failed:
            self._failed_ids.pop(key, None)
            self._parse_failures.pop(key, None)
            task = self._retry_tasks.pop(key, None)
            if task is not None and task is not asyncio.current_task():
                task.cancel()
        else:
            self._parse_failures[key] = max(failed.values())

    async def _on_parse_error(
        self, key: _Key, msgs: list[StoredMessage], err: BaseException, *, transient: bool
    ) -> None:
        chat_id = key[0]
        if not transient:
            self._clear_parse_failures(key)
            await self._give_up_parse(chat_id, msgs, err, transient=False, attempts=1)
            return
        failed = self._failed_ids.setdefault(key, {})
        for m in msgs:
            failed[m.message_id] = failed.get(m.message_id, 0) + 1
        budget = len(self.retry_delays)
        exhausted = [m for m in msgs if failed[m.message_id] > budget]
        waiting = [m for m in msgs if failed[m.message_id] <= budget]
        if exhausted:
            attempts = max(failed[m.message_id] for m in exhausted)
            self._clear_parse_failures(key, [m.message_id for m in exhausted])
            await self._give_up_parse(chat_id, exhausted, err, transient=True, attempts=attempts)
        if not waiting:
            return
        attempt = max(failed[m.message_id] for m in waiting)
        self._parse_failures[key] = max(failed.values())
        delay = self.retry_delays[attempt - 1]
        logger.warning("Transient parse error (%s); retry %d of %s in %.0fs", err, attempt,
                       [m.message_id for m in waiting], delay)
        first = [m for m in waiting if failed[m.message_id] == 1]
        if first:
            await self._notify(
                f"Sinyal okunamadı (geçici hata: {esc(err)}); tekrar denenecek.\n"
                f"Mesaj: <i>{esc(_excerpt(first))}</i>",
                Severity.WARNING,
            )
        old = self._retry_tasks.pop(key, None)
        if old is not None and old is not asyncio.current_task():
            old.cancel()
        self._retry_tasks[key] = self._spawn(self._retry_later(key, delay), f"parse-retry-{chat_id}")

    async def _give_up_parse(
        self, chat_id: int, msgs: list[StoredMessage], err: BaseException, *, transient: bool, attempts: int
    ) -> None:
        ids = [m.message_id for m in msgs]
        await self._log("parse_failed", {"chat_id": chat_id, "message_ids": ids,
                                         "error": str(err), "transient": transient})
        # Given up: consume, so the stale signal can never be picked up by a later batch and executed
        # silently; and remember it, so an action built on it later (a reply) is asked, never automatic.
        await self.db.mark_consumed(chat_id, ids)
        await self._remember_outcome(chat_id, ids, "parse_failed", None)
        if transient:
            await self._notify(
                f"Sinyal {attempts} denemede okunamadı (geçici hata: {esc(err) or esc(type(err).__name__)}).\n"
                f"Mesaj: <i>{esc(_excerpt(msgs))}</i>\n"
                "Tekrar denenmeyecek: bu mesajdan işlem açılmadı ve sonradan otomatik açılmayacak. Gerekiyorsa "
                "işlemi elle açın (sonraki bir mesaj bu sinyale dayanırsa önce size sorulur).",
                Severity.WARNING,
            )
            return
        await self._notify(
            f"Sinyal okunamadı: {esc(err) or esc(type(err).__name__)}\n"
            f"Mesaj: <i>{esc(_excerpt(msgs))}</i>\n"
            "İşlem açılmadı; gerekiyorsa elle kontrol edin.",
            Severity.WARNING,
        )

    async def _retry_later(self, key: _Key, delay: float) -> None:
        await asyncio.sleep(delay)
        if self._retry_tasks.get(key) is asyncio.current_task():
            del self._retry_tasks[key]
        await self.on_messages_ready(*key)

    async def _handle_none(self, action: ParsedAction, chat_id: int) -> None:
        if self._none_is_unsure(action):
            # "Probably not a trade" but the parser doubts it: let the owner decide.
            ev = Evaluation(
                kind="incomplete", action=action, plan=None,
                issues=merge_issues(
                    [_issue("unclear_message", "Bu mesajın bir işlem talimatı olup olmadığından emin olamadım.", True)],
                    validator.low_confidence_issues(action, self.config.llm),
                ),
            )
            await self._ask_eval(ev, chat_id)
            return
        if self.config.notifier.notify_on_ignored:
            await self._notify(f"💬 Yok sayıldı: {esc(action.summary_tr or 'işlem talimatı değil')}", Severity.INFO)

    # ------------------------------------------------------------------ incomplete signals
    def _watch_incomplete(self, key: _Key, action: ParsedAction, *, route: TopicRoute | None = None) -> None:
        self._cancel_incomplete(key)
        deadline = self._now() + timedelta(seconds=self.config.telegram.incomplete_timeout_sec)
        watch = _IncompleteWatch(chat_id=key[0], action=action, message_ids=list(action.used_message_ids),
                                 deadline=deadline, route=route)
        watch.task = self._spawn(self._incomplete_timeout(key, watch), f"incomplete-{key[0]}")
        self._incomplete[key] = watch

    def _cancel_incomplete(self, key: _Key) -> None:
        watch = self._incomplete.pop(key, None)
        if watch is not None and watch.task is not None and watch.task is not asyncio.current_task():
            watch.task.cancel()

    async def _incomplete_timeout(self, key: _Key, watch: _IncompleteWatch) -> None:
        await asyncio.sleep(max(0.0, (watch.deadline - self._now()).total_seconds()))
        async with self._sender_lock(key):
            if self._incomplete.get(key) is not watch:
                return
            del self._incomplete[key]
            msgs = await self._load_messages(watch.chat_id, watch.message_ids)
            if not any(not m.consumed for m in msgs):
                return      # a later parse completed (and consumed) them
            await self.db.mark_consumed(watch.chat_id, watch.message_ids)
            summary = watch.action.summary_tr or "eksik sinyal"
            if await self._is_paused():
                await self._notify(f"Duraklatıldı: eksik sinyal atlandı ({esc(summary)})", Severity.INFO)
                return
            secs = self.config.telegram.incomplete_timeout_sec
            reason = f"Sinyal {fmt.fmt_number(float(secs))} sn içinde tamamlanmadı; eksik bilgi var."
            ev = await self._evaluate_incomplete(watch.action, watch.chat_id, reason, route=watch.route)
            await self._ask_eval(ev, watch.chat_id)

    # ------------------------------------------------------------------ evaluation
    async def evaluate(
        self, action: ParsedAction, chat_id: int, *, reply_to: StoredMessage | None = None,
        exclude_conf: str | None = None, route: TopicRoute | None = None, exclude_trade: int | None = None,
    ) -> Evaluation | None:
        """Validate one action without side effects. None for NONE actions.
        ``exclude_conf``: the confirmation being corrected / re-read (not a conflict with itself).
        ``route``: forum topic route of the messages (a new trade goes to its brokers; management only sees
        its trades); None = no routing. ``exclude_trade``: an open's own trade that a confirm_open: false account
        already took (see :meth:`_open_early`): not a conflict with itself."""
        if action.action is ActionType.OPEN:
            return await self._evaluate_open(action, chat_id, exclude_conf=exclude_conf, route=route,
                                             exclude_trade=exclude_trade)
        if action.action is ActionType.INCOMPLETE:
            return await self._evaluate_incomplete(
                action, chat_id, "Sinyal eksik: varlık, yön veya stop bilgisi tamamlanmadı.", route=route
            )
        if action.action in MANAGEMENT_ACTIONS:
            return await self._evaluate_management(action, chat_id, reply_to, exclude_conf=exclude_conf, route=route)
        return None

    def _fx_left_to_fx_topic(self, broker: Broker, plan: TradePlan) -> bool:
        """``fx_only_from_fx_topic``: a currency / metal / index signal (gold too) of a CRYPTO topic is not taken on
        ``broker``: it takes such signals from its fx topic only (that topic's reading, entry rule and its
        reference_broker's price). Decided by the base asset alone: a crypto topic reads "Xau short" as the XAUUSDT
        perpetual."""
        if not getattr(broker.config, "fx_only_from_fx_topic", False):
            return False
        route = self._route_named(plan.route)
        if route is not None:
            crypto = route.kind == "crypto"
        else:       # (a topic renamed meanwhile: a perpetual / spot plan came from a crypto topic)
            crypto = plan.market_type in (MarketType.PERP, MarketType.SPOT)
        base, _quote, _type = normalize_symbol(plan.base_asset)        # ("XAUUSDT" read as the base: XAU)
        return crypto and fx_like(canonical_asset(base or plan.base_asset), None, None)

    def _left_out_name(self, name: str, plan: TradePlan) -> bool:
        """:meth:`_fx_left_to_fx_topic` for the configured account ``name`` (False for an unknown name)."""
        broker = next((b for b in self.configured_brokers if b.name == name), None)
        return broker is not None and self._fx_left_to_fx_topic(broker, plan)

    def _takes(self, broker: Broker, plan: TradePlan) -> bool:
        """Is ``plan`` traded on ``broker`` at all: its allowed_assets lists the asset, and it is not a crypto topic's
        gold / forex signal that the account takes from its fx topic (:meth:`_fx_left_to_fx_topic`)."""
        return broker.accepts_asset(plan.base_asset) and not self._fx_left_to_fx_topic(broker, plan)

    def _not_taken_text(self, broker: Broker, plan: TradePlan, *, named: bool = True) -> str:
        """Why :meth:`_takes` leaves ``broker`` out of ``plan`` (HTML; ``named``: "<account>: " in front)."""
        head = f"{esc(broker.name)}: " if named else ""
        if self._fx_left_to_fx_topic(broker, plan):
            return (f"{head}{esc(plan.base_asset)} kripto konusundan alınmaz; bu hesap altın / forex sinyalini Fx "
                    "konusundan alır")
        return f"{head}{esc(plan.base_asset)} bu hesabın listesinde yok" + (", atlandı" if named else "")

    def _open_plan_extras(self, route: TopicRoute | None) -> dict[str, Any]:
        """What the validator needs to know about the route besides its name and brokers: its kind (which
        entry-to-stop distance is plausible: a coin, a currency pair, an index) and whether a percentage of
        equity means anything for the plan (False when every broker it can be traded on risks a fixed amount
        per R: the texts then leave "(%2)" out). Only the arguments this validator version takes."""
        extras: dict[str, Any] = {}
        if "route_kind" in _OPEN_PLAN_PARAMS:
            extras["route_kind"] = route.kind if route is not None else None
        if "risk_pct_applies" in _OPEN_PLAN_PARAMS:
            names = set(route.brokers) if route is not None else set()
            configs = [b.config for b in self.configured_brokers if not names or b.name in names]
            extras["risk_pct_applies"] = not (configs and all(getattr(c, "risk_usd", None) for c in configs))
        return extras

    async def _evaluate_open(
        self, action: ParsedAction, chat_id: int, *, exclude_conf: str | None = None,
        route: TopicRoute | None = None, exclude_trade: int | None = None,
    ) -> Evaluation:
        now = self._now()
        base, quote, market_type = asset_of(action)
        market = await self._price(base, quote, market_type, action.symbol)
        plan, issues = validator.build_open_plan(
            action, risk=effective_risk(self.config.risk, route, base=base, market_type=market_type, quote=quote),
            llm=self.config.llm, market_price=market,
            source_chat_id=chat_id, now=now,
            route=route.name if route is not None else None,
            broker_names=list(route.brokers) if route is not None else [],
            **self._open_plan_extras(route),
        )
        issues = merge_issues(issues, validator.low_confidence_issues(action, self.config.llm))
        portfolio: list[ValidationIssue] = []
        if plan is not None:
            portfolio = await self._portfolio_issues(plan, chat_id, exclude_conf=exclude_conf,
                                                     exclude_trade=exclude_trade)
        doubt_only = plan is not None and not portfolio and not any(i.blocking for i in issues)
        return Evaluation("open", action, plan, merge_issues(issues, portfolio), market,
                          reading_doubt_only=doubt_only)

    async def _evaluate_incomplete(
        self, action: ParsedAction, chat_id: int, reason: str, *, route: TopicRoute | None = None
    ) -> Evaluation:
        base, quote, market_type = asset_of(action)
        market = await self._price(base, quote, market_type, action.symbol)
        _plan, issues = validator.build_open_plan(
            action, risk=effective_risk(self.config.risk, route, base=base, market_type=market_type, quote=quote),
            llm=self.config.llm, market_price=market,
            source_chat_id=chat_id, now=self._now(),
            route=route.name if route is not None else None,
            broker_names=list(route.brokers) if route is not None else [],
            **self._open_plan_extras(route),
        )
        return Evaluation("incomplete", action, None, merge_issues([_issue("incomplete_signal", reason, True)], issues),
                          market)

    async def _portfolio_issues(
        self, plan: TradePlan, chat_id: int, *, exclude_conf: str | None = None, exclude_trade: int | None = None,
    ) -> list[ValidationIssue]:
        """Everything that makes a NEW trade doubtful beyond the signal itself: existing trades
        (duplicate / opposite / same message), pending confirmations of the same messages or a similar
        signal, and earlier confirmation outcomes of its messages."""
        return merge_issues(
            await self._trade_issues(plan, chat_id, exclude_trade=exclude_trade),
            await self._pending_issues(plan, chat_id, exclude_conf),
            await self._outcome_issues(chat_id, plan.source_message_ids, exclude_conf),
        )

    async def _trade_issues(self, plan: TradePlan, chat_id: int, *,
                            exclude_trade: int | None = None) -> list[ValidationIssue]:
        """Conflicts with trades that exist (re-checked at approval time). With forum routes a repost is
        looked for among the same route's trades only; an opposite trade counts when it is on the same
        instrument (:meth:`_same_instrument`: USDJPY long vs USDCAD short is no conflict) and is of the same
        route or may sit on one of the same broker accounts (one-way netting). ``exclude_trade``: the signal's own
        trade that a confirm_open: false account already took (:meth:`_open_early`): never a conflict with it."""
        now = self._now()
        risk = self.config.risk
        route = self._route_named(plan.route)
        out: list[ValidationIssue] = []
        recent = [t for t in await self.db.recent_trades(now - timedelta(seconds=max(0, risk.duplicate_window_sec)))
                  if self._in_scope(t, route) and t.id != exclude_trade]
        dup = guards.find_duplicate(plan, recent, window_sec=risk.duplicate_window_sec, now=now,
                                    entry_tolerance_pct=self._dup_tolerance(plan))
        if dup is not None:
            out.append(_issue(
                "duplicate_signal",
                f"Benzer bir işlem zaten var (#{dup.id} {dup.plan.base_asset} {dup.plan.side.value.upper()}, "
                f"giriş {fmt_price(dup.plan.entry_price)}); sinyal tekrar paylaşılmış olabilir.",
            ))
        opposite = [t for t in await self.db.active_trades(plan.base_asset)
                    if t.plan.side is plan.side.opposite and self._same_instrument(t.plan, plan)
                    and (self._in_scope(t, route) or self._shares_broker(t.plan, plan))]
        # A trade the trader has closed whose leftover the bot is still closing (a failed close, retried by the
        # monitor) is over: the trader's next signal is no conflict with it. A broker that still holds that
        # leftover skips the new trade by its own no_hedge rule (see _hedge_conflict).
        opposite = [t for t in opposite if not await self._over_for_trader(t)]
        if opposite and self._all_no_hedge(plan):
            opposite = []       # every target broker refuses hedging itself (skipped per broker, no question)
        if opposite:
            ids = ", ".join(f"#{t.id}" for t in opposite)
            out.append(_issue(
                "opposite_trade_open",
                f"{plan.base_asset} için ters yönde açık işlem var ({ids}); tek yönlü (one-way) hesaplarda "
                "iki pozisyon birbirini kapatır.",
            ))
        for mid in plan.source_message_ids:
            t = await self.db.find_trade_by_message(chat_id, mid)
            if t is not None and t.id != exclude_trade and t.status not in (TradeStatus.FAILED, TradeStatus.CANCELLED):
                out.append(_issue("message_already_traded", f"Bu mesajdan zaten işlem açılmış (#{t.id})."))
                break
        return out

    async def _pending_issues(
        self, plan: TradePlan | None, chat_id: int, exclude_conf: str | None,
        ids: list[int] | None = None,
    ) -> list[ValidationIssue]:
        """A pending confirmation built on the same messages, or (``plan``) on a similar signal (a repost):
        executing now and approving that one later would open the same signal twice."""
        risk = self.config.risk
        ids = list(plan.source_message_ids) if ids is None and plan is not None else list(ids or [])
        out: list[ValidationIssue] = []
        similar: list[TradeRecord] = []
        by_plan: dict[str, PendingConfirmation] = {}
        for conf in await self.db.pending_confirmations():
            if conf.id == exclude_conf or conf.source_chat_id != chat_id:
                continue
            shared = sorted(set(ids) & set(conf.source_message_ids))
            if shared:
                out.append(_issue(
                    "pending_confirmation",
                    f"Bu mesaj için bekleyen bir onay var (#{conf.id}); ikisi de uygulanırsa aynı talimat iki kez "
                    "işlenir.",
                ))
                continue
            if plan is not None and isinstance(conf.plan, TradePlan):
                if plan.route is not None and conf.plan.route != plan.route:
                    continue    # another forum topic's signal is not a repost of this one
                by_plan[conf.plan.plan_id] = conf
                similar.append(TradeRecord(
                    id=0, plan=conf.plan, status=TradeStatus.OPENING, current_stop_loss=conf.plan.stop_loss,
                    current_take_profits=list(conf.plan.take_profits), created_at=conf.created_at,
                    updated_at=conf.created_at,
                ))
        if plan is not None and similar:
            dup = guards.find_duplicate(
                plan, similar, window_sec=risk.duplicate_window_sec, now=self._now(),
                entry_tolerance_pct=self._dup_tolerance(plan),
            )
            if dup is not None:
                conf = by_plan[dup.plan.plan_id]
                out.append(_issue(
                    "duplicate_pending_signal",
                    f"Benzer bir sinyal için bekleyen bir onay var (#{conf.id} {dup.plan.base_asset} "
                    f"{dup.plan.side.value.upper()}, giriş {fmt_price(dup.plan.entry_price)}); sinyal tekrar "
                    "paylaşılmış olabilir.",
                ))
        return out

    # ------------------------------------------------------------------ confirmation outcomes per message
    @staticmethod
    def _outcome_key(chat_id: int) -> str:
        return f"msg_outcomes:{chat_id}"

    async def _remember_outcome(self, chat_id: int, ids: list[int], status: str, conf_id: str | None,
                                reason: str | None = None) -> None:
        """Remember how a confirmation (or a given-up parse) about these source messages ended.
        ``status``: a ConfirmationStatus value, "parse_failed", or "auto_refused" (approved by the owner,
        but the bot itself refused to execute it: ``reason``)."""
        ids = [int(i) for i in dict.fromkeys(ids) if i]
        if not ids:
            return
        now = self._now()
        record: dict[str, Any] = {"status": status, "conf": conf_id, "at": now.isoformat()}
        if reason:
            record["reason"] = reason
        async with self._outcome_lock:
            try:
                data = await self.db.get_state(self._outcome_key(chat_id), {}) or {}
                if not isinstance(data, dict):
                    data = {}
                for mid in ids:
                    data[str(mid)] = dict(record)
                await self.db.set_state(self._outcome_key(chat_id), self._prune_by_age(data, now))
            except Exception:
                logger.exception("Could not remember the outcome of messages %s", ids)

    @staticmethod
    def _prune_by_age(data: dict[str, Any], now: datetime) -> dict[str, Any]:
        """Entries newer than MSG_OUTCOME_TTL_DAYS, at most MSG_OUTCOME_MAX (newest kept). An entry is a
        record ``{"at": ...}`` or a list of them (its newest one counts)."""
        def at(v: Any) -> str:
            if isinstance(v, list):
                return max((str(x.get("at", "")) for x in v if isinstance(x, dict)), default="")
            return str(v.get("at", "")) if isinstance(v, dict) else ""

        cutoff = (now - timedelta(days=MSG_OUTCOME_TTL_DAYS)).isoformat()
        kept = sorted(((k, v) for k, v in data.items() if at(v) >= cutoff), key=lambda kv: at(kv[1]))
        return dict(kept[-MSG_OUTCOME_MAX:])

    async def _record_confirmation_outcome(
        self, conf: PendingConfirmation, outcome: tuple[str, str] | None = None
    ) -> None:
        """``outcome``: (status, reason) overriding ``conf.status`` (e.g. ("auto_refused", why))."""
        if conf.status in (ConfirmationStatus.PENDING, ConfirmationStatus.SUPERSEDED):
            return      # a superseding confirmation carries the same messages
        if conf.action.action is ActionType.NONE:
            return      # "is this a trade at all?" - a later explicit instruction is new information
        ids = list(conf.source_message_ids)
        if conf.kind == "manage":
            if conf.status is ConfirmationStatus.APPROVED:
                return  # applied: remembered per message by _remember_applied (like an automatic change)
            # The managed trade's own signal messages are not "decided" by a management question.
            trade_id = conf.plan.trade_id if isinstance(conf.plan, ManagementPlan) else conf.action.target_trade_id
            trade = await self.db.get_trade(trade_id) if trade_id is not None else None
            if trade is not None:
                ids = [i for i in ids if i not in trade.plan.source_message_ids]
        status, reason = outcome if outcome is not None else (conf.status.value, None)
        await self._remember_outcome(conf.source_chat_id, ids, status, conf.id, reason)

    # ------------------------------------------------------------------ management actions applied per message
    @staticmethod
    def _applied_key(chat_id: int) -> str:
        return f"msg_applied:{chat_id}"

    async def _remember_applied(self, plan: ManagementPlan, trade: TradeRecord,
                                before: TradeRecord | None = None) -> None:
        """Remember which management instruction each source message ran (automatically or approved), so a
        re-read of that message (an edit, or a message an incomplete reading kept unconsumed) is never
        applied a second time automatically. The trade's own signal messages are left out.
        ``before`` (the trade as it was): its stop / targets and the ones after are kept too, so the change can be
        put back when the message is deleted in the group (:meth:`on_message_deleted`)."""
        ids = [int(i) for i in dict.fromkeys(plan.source_message_ids)
               if i and i not in trade.plan.source_message_ids]
        if not ids:
            return
        now = self._now()
        record: dict[str, Any] = {
            "plan_id": plan.plan_id, "action": plan.action.value, "trade_id": trade.id,
            "asset": trade.plan.base_asset, "side": trade.plan.side.value,
            "new_stop_loss": plan.new_stop_loss, "move_sl_to_entry": plan.move_sl_to_entry,
            "take_profits": [[tp.price, tp.close_fraction] for tp in plan.take_profits],
            "close_fraction": plan.close_fraction, "at": now.isoformat(),
        }
        if before is not None and not plan.brokers:
            record["prev_stop_loss"] = before.current_stop_loss
            record["prev_take_profits"] = [[tp.price, tp.close_fraction] for tp in before.current_take_profits]
            record["after_stop_loss"] = trade.current_stop_loss
            record["after_take_profits"] = [[tp.price, tp.close_fraction] for tp in trade.current_take_profits]
        chat_id = plan.source_chat_id
        async with self._outcome_lock:
            try:
                data = await self.db.get_state(self._applied_key(chat_id), {}) or {}
                if not isinstance(data, dict):
                    data = {}
                for mid in ids:
                    old = data.get(str(mid))
                    records = [r for r in old if isinstance(r, dict) and r.get("plan_id") != plan.plan_id] \
                        if isinstance(old, list) else []
                    data[str(mid)] = [*records, dict(record)][-5:]
                await self.db.set_state(self._applied_key(chat_id), self._prune_by_age(data, now))
            except Exception:
                logger.exception("Could not remember the management applied for messages %s", ids)

    async def _applied_records(self, chat_id: int, ids: list[int]) -> list[dict[str, Any]]:
        """Management instructions already applied from any of ``ids`` (oldest first)."""
        if not ids:
            return []
        try:
            data = await self.db.get_state(self._applied_key(chat_id), {}) or {}
        except Exception:
            logger.exception("Could not read applied management records")
            return []
        if not isinstance(data, dict):
            return []
        out: list[dict[str, Any]] = []
        for mid in dict.fromkeys(ids):
            recs = data.get(str(mid))
            for r in recs if isinstance(recs, list) else []:
                if isinstance(r, dict) and all(r.get("plan_id") != o.get("plan_id") for o in out):
                    out.append(r)
        return sorted(out, key=lambda r: str(r.get("at", "")))

    async def on_message_deleted(self, msg: StoredMessage) -> None:
        """A message was deleted in the source group after the bot had read it. Every stop / target move it ran
        is put back to the level before it, as long as the trade is still active and nothing changed that level
        since (a later instruction wins). Closes cannot be undone: reported. Never raises."""
        try:
            await self._revert_deleted(msg)
        except Exception:
            logger.exception("Could not handle the deleted message %s/%s", msg.chat_id, msg.message_id)

    async def _revert_deleted(self, msg: StoredMessage) -> None:
        if not self.config.telegram.revert_deleted_instructions:
            return
        key = self._applied_key(msg.chat_id)
        async with self._outcome_lock:
            data = await self.db.get_state(key, {}) or {}
            recs = data.get(str(msg.message_id)) if isinstance(data, dict) else None
            todo = [r for r in recs if isinstance(r, dict) and not r.get("reverted")] if isinstance(recs, list) else []
            if not todo:
                return
            for r in todo:
                r["reverted"] = True            # once: a second deletion event never undoes it again
            await self.db.set_state(key, data)
        line = esc(_excerpt([msg]))
        for rec in todo:
            label = esc(f"#{rec.get('trade_id')} {rec.get('asset', '?')} {str(rec.get('side', '')).upper()}")
            done = esc(self._applied_text(rec))
            kind = rec.get("action")
            trade = await self.db.get_trade(int(rec.get("trade_id") or 0))
            if trade is None or trade.status not in ACTIVE_TRADE:
                continue                        # over: nothing left to put back
            if kind not in (ActionType.MOVE_SL.value, ActionType.MOVE_TP.value):
                await self._notify(
                    f"Grupta silinen bir mesajın talimatı daha önce uygulanmıştı: {done}\nMesaj: <i>{line}</i>\n"
                    "Kapatma geri alınamaz; gerekiyorsa elle kontrol edin.", Severity.WARNING)
                continue
            is_sl = kind == ActionType.MOVE_SL.value
            prev = rec.get("prev_stop_loss") if is_sl else rec.get("prev_take_profits")
            after = rec.get("after_stop_loss") if is_sl else rec.get("after_take_profits")
            if prev is None or after is None:
                await self._notify(
                    f"Grupta silinen mesajın talimatı ({done}) geri alınmadı: önceki seviye kayıtlı değil.\n"
                    f"Mesaj: <i>{line}</i>\nGerekiyorsa elle kontrol edin.", Severity.WARNING)
                continue
            if is_sl:
                unchanged = isinstance(after, (int, float)) and _same_price(float(after), trade.current_stop_loss)
            else:
                now_tps = [[tp.price, tp.close_fraction] for tp in trade.current_take_profits]
                unchanged = len(now_tps) == len(after) and all(
                    _same_price(float(a[0]), float(b[0])) for a, b in zip(after, now_tps))
            if not unchanged:
                await self._notify(
                    f"Grupta silinen mesajın talimatı ({done}) geri alınmadı: {label} işleminde o seviye sonradan "
                    f"yine değişti.\nMesaj: <i>{line}</i>", Severity.WARNING)
                continue
            if is_sl:
                plan = ManagementPlan(
                    plan_id=uuid.uuid4().hex[:10], action=ActionType.MOVE_SL, trade_id=trade.id, new_stop_loss=float(prev),
                    source_chat_id=msg.chat_id, created_at=self._now(),
                    summary_tr=f"silinen talimat geri alınıyor: stop {fmt_price(float(prev))}")
            else:
                plan = ManagementPlan(
                    plan_id=uuid.uuid4().hex[:10], action=ActionType.MOVE_TP, trade_id=trade.id, source_chat_id=msg.chat_id,
                    take_profits=[TakeProfit(price=float(p), close_fraction=float(f)) for p, f in prev],
                    created_at=self._now(), summary_tr="silinen talimat geri alınıyor: hedefler eski haline")
            logger.warning("Message %s/%s deleted in the group: undoing %s on trade #%s",
                           msg.chat_id, msg.message_id, kind, trade.id)
            await self._log("deleted_reverted", {"chat_id": msg.chat_id, "message_id": msg.message_id,
                                                 "trade_id": trade.id, "plan_id": rec.get("plan_id")})
            result_text = await self.execute_management(plan, notify=False)
            await self._notify(
                f"🗑️ Grupta mesaj silindi, talimatı geri alındı: {label}\nSilinen: <i>{line}</i>\n"
                f"Uygulanmıştı: {done}\n{result_text}", Severity.WARNING)

    @staticmethod
    def _applied_text(rec: dict[str, Any]) -> str:
        """Plain text (escape before use): what an applied management record did."""
        label = f"#{rec.get('trade_id')} {rec.get('asset', '?')} {str(rec.get('side', '')).upper()}".strip()
        kind = rec.get("action")
        if kind == ActionType.MOVE_SL.value:
            if rec.get("move_sl_to_entry"):
                what = "stop girişe çekildi"
            else:
                sl = rec.get("new_stop_loss")
                what = f"stop {fmt_price(float(sl)) if isinstance(sl, (int, float)) else '?'} yapıldı"
        elif kind == ActionType.MOVE_TP.value:
            prices = [fmt_price(float(tp[0])) for tp in rec.get("take_profits") or []
                      if isinstance(tp, (list, tuple)) and tp]
            what = "hedefler " + (" / ".join(prices) or "?") + " yapıldı"
        elif kind == ActionType.CLOSE.value:
            frac = rec.get("close_fraction")
            what = ("pozisyonun tamamı kapatıldı" if not isinstance(frac, (int, float)) or frac >= 0.999
                    else f"pozisyonun {fmt.fmt_pct(float(frac) * 100, possessive=True)} kapatıldı")
        else:
            what = "işlem iptal edildi"
        return f"{label}: {what}"

    @staticmethod
    def _same_as_applied(rec: dict[str, Any], action: ParsedAction, plan: TradePlan | ManagementPlan | None) -> bool:
        """Does ``action`` (with its evaluated ``plan``) say the same thing as the applied record?"""
        if action.action.value != rec.get("action"):
            return False
        mplan = plan if isinstance(plan, ManagementPlan) else None
        if mplan is not None:
            if mplan.trade_id != rec.get("trade_id"):
                return False
        elif action.target_trade_id is not None:
            if action.target_trade_id != rec.get("trade_id"):
                return False
        else:
            base, _q, _t = managed_asset(action)
            if base and base.upper() != str(rec.get("asset", "")).upper():
                return False
            if action.side is not None and action.side.value != rec.get("side"):
                return False
        if action.action is ActionType.MOVE_SL:
            if action.move_sl_to_entry or rec.get("move_sl_to_entry"):
                return bool(action.move_sl_to_entry) == bool(rec.get("move_sl_to_entry"))
            old = rec.get("new_stop_loss")
            return (action.new_stop_loss is not None and isinstance(old, (int, float))
                    and _same_price(float(action.new_stop_loss), float(old)))
        if action.action is ActionType.MOVE_TP:
            old_tps = [(float(tp[0]), float(tp[1])) for tp in rec.get("take_profits") or []
                       if isinstance(tp, (list, tuple)) and len(tp) == 2]
            if mplan is not None:
                new_tps = [(tp.price, tp.close_fraction) for tp in mplan.take_profits]
                return len(new_tps) == len(old_tps) and all(
                    _same_price(a[0], b[0]) and abs(a[1] - b[1]) <= 0.005 for a, b in zip(new_tps, old_tps))
            return bool(action.take_profits) and all(
                any(_same_price(tp.price, p) for p, _f in old_tps) for tp in action.take_profits)
        if action.action is ActionType.CLOSE:
            new_frac = action.close_fraction if action.close_fraction is not None else 1.0
            old_frac = rec.get("close_fraction")
            old_frac = float(old_frac) if isinstance(old_frac, (int, float)) else 1.0
            return abs(new_frac - old_frac) <= 1e-6
        return True     # CANCEL

    async def _applied_issues(
        self, chat_id: int, ids: list[int], action: ParsedAction, plan: ManagementPlan | None
    ) -> list[ValidationIssue]:
        """The SAME management instruction built again on a message that already ran it (e.g. a message an
        incomplete reading kept unconsumed is read again) is asked, never applied twice. A different
        instruction that only refers to such a message (a reply "kalanı da kapattım") stays automatic."""
        recs = [r for r in await self._applied_records(chat_id, ids) if self._same_as_applied(r, action, plan)]
        if not recs:
            return []
        done = "; ".join(self._applied_text(r) for r in recs)
        return [_issue("message_already_applied",
                       f"Bu mesajdaki talimat zaten uygulandı ({done}); aynı talimat ikinci kez uygulanmak "
                       "üzere olabilir.")]

    async def _outcome_issues(
        self, chat_id: int, ids: list[int], exclude_conf: str | None
    ) -> list[ValidationIssue]:
        """An action built on a message whose earlier confirmation was rejected / expired / approved (or
        whose parse was given up) is asked again, never executed automatically."""
        if not ids:
            return []
        try:
            data = await self.db.get_state(self._outcome_key(chat_id), {}) or {}
        except Exception:
            logger.exception("Could not read message outcomes")
            return []
        if not isinstance(data, dict):
            return []
        out: list[ValidationIssue] = []
        for mid in dict.fromkeys(ids):
            rec = data.get(str(mid))
            if not isinstance(rec, dict) or (exclude_conf is not None and rec.get("conf") == exclude_conf):
                continue
            conf = rec.get("conf")
            status = rec.get("status")
            ref = f" (onay #{esc(conf)})" if conf else ""
            text = {
                "rejected": f"Bu mesajdaki talimat için daha önce onay sorulmuş ve reddedilmişti{ref}.",
                "auto_refused": (f"Bu mesajdaki talimat için daha önce onay verilmiş ama bot uygulamamıştı "
                                 f"({rec.get('reason') or 'o sırada uygulanamadı'}){ref}."),
                "expired": f"Bu mesajdaki talimat için daha önce onay sorulmuş, yanıt gelmeden süresi dolmuştu{ref}.",
                "approved": f"Bu mesajdaki talimat daha önce onaylanıp uygulanmıştı{ref}; aynı talimat ikinci kez "
                            "uygulanmak üzere olabilir.",
                "parse_failed": "Bu mesaj daha önce okunamamış ve otomatik işlenmemek üzere bırakılmıştı.",
            }.get(str(status))
            if text:
                out.append(_issue("message_previously_decided", text))
        return out

    async def _resolve_trade(
        self, action: ParsedAction, chat_id: int, reply_to: StoredMessage | None,
        *, route: TopicRoute | None = None,
    ) -> tuple[TradeRecord | None, list[TradeRecord], list[ValidationIssue]]:
        """target_trade_id > refers_to message > replied-to message > the single active trade of the asset.
        ``route``: only that forum topic route's trades are considered (None: every trade).

        "Of the asset": the same base asset and, when the instruction names a quote currency (or a symbol that
        normalises to base + quote) and the trade is a forex / CFD pair, also the same quote
        (:meth:`_other_pair`). "gbpjpy kapattık" never picks an open GBPUSD: with no GBPJPY trade it is handled
        like an instruction for an asset without a trade. A trade found through an explicit reference (id,
        reply) that is another pair is asked about (asset_mismatch), never managed silently.

        A message the instruction explicitly refers to (Telegram reply, else refers_to_message_id) that
        belongs to a trade which is already over (closed / cancelled / failed) wins over a different
        target_trade_id: the instruction is about that finished trade (and is then ignored), never about
        another open one. A different ACTIVE trade behind the reply is a conflict: asked.

        A real Telegram reply to a message that is not in storage at all (a signal posted before the bot
        started; ``reply_to`` is None for it): neither the engine nor the model has seen what was replied to,
        so whatever active trade is found for it (by asset, as the only open trade, or named by the model) is a
        guess: asked (``reply_unlinked``), never applied on its own. Not when the instruction's own message
        belongs to that trade (an edited signal)."""
        active = [t for t in await self.db.active_trades() if self._in_scope(t, route)]
        # A trade whose leftover the bot is still closing (the trader closed it) is over: never guessed or offered as
        # a candidate. A message that names it (reply, id) still finds it.
        closing = {t.id for t in active if await self._over_for_trader(t)}
        active = [t for t in active if t.id not in closing]
        base, quote, _type = managed_asset(action)
        extra: list[ValidationIssue] = []
        unstored_reply = (await self._unstored_reply_id(chat_id, action.used_message_ids)
                          if reply_to is None else None)

        async def by_message(mid: int, hops: int = 3) -> TradeRecord | None:
            found = await self.db.find_trade_by_message(chat_id, mid)
            if found is None and hops > 0:
                # A reply to a reply ("2R kapandı" -> "entry stop attık" / "Aktif" -> the signal): follow
                # the thread up to the signal message.
                parent = await self.db.get_message(chat_id, mid)
                up = parent.reply_to_message_id if parent is not None else None
                if parent is not None and up is not None and up != parent.topic_id:
                    return await by_message(up, hops - 1)
            return found if found is not None and self._in_scope(found, route) else None

        referenced: TradeRecord | None = None
        if reply_to is not None:
            referenced = await by_message(reply_to.message_id)
        if referenced is None and action.refers_to_message_id is not None:
            referenced = await by_message(action.refers_to_message_id)
        trade: TradeRecord | None = None
        if action.target_trade_id is not None:
            trade = await self.db.get_trade(action.target_trade_id)
            if trade is not None and not self._in_scope(trade, route):
                logger.warning("Trade #%s is not of route %s; not managed from this topic",
                               trade.id, route.name if route else None)
                trade = None
        if trade is None and action.refers_to_message_id is not None:
            trade = await by_message(action.refers_to_message_id)
        if trade is None and reply_to is not None:
            trade = await by_message(reply_to.message_id)
        if referenced is not None and trade is not None and referenced.id != trade.id:
            if referenced.status in _DONE_TRADE or referenced.id in closing:
                trade = referenced
            elif reply_to is not None:
                extra.append(_issue(
                    "reply_trade_mismatch",
                    f"Mesaj #{referenced.id} {referenced.plan.base_asset} işleminin sinyaline yanıt, ama talimat "
                    f"#{trade.id} {trade.plan.base_asset} işlemi için okundu.",
                ))
        candidates = [t for t in active if base is None
                      or (t.plan.base_asset.upper() == base.upper() and not self._other_pair(t.plan, quote))]
        if trade is None:
            by_side = [t for t in candidates if action.side is None or t.plan.side is action.side]
            if base is not None and len(by_side) == 1:
                trade = by_side[0]
                if reply_to is not None:
                    # The message replies to something no trade was copied from (a signal we never took?):
                    # the only trade of that asset may be a DIFFERENT trade. Asked, never applied silently.
                    extra.append(_issue(
                        "reply_unlinked",
                        f"Mesaj #{reply_to.message_id} mesajına yanıt, ama o mesajdan kopyalanmış bir işlem yok; "
                        f"aynı varlıktaki #{trade.id} {trade.plan.base_asset} işlemi seçildi.",
                    ))
            elif base is None and len(active) == 1:
                trade = active[0]
                extra.append(_issue(
                    "trade_guessed",
                    f"Varlık belirtilmedi; tek açık işlem seçildi (#{trade.id} {trade.plan.base_asset}).",
                ))
            elif len(by_side) > 1:
                candidates = by_side
        if (trade is None and base is not None and not candidates
                and action.action in (ActionType.CLOSE, ActionType.CANCEL)):
            # "BTC kapandı" while no BTC copy is active: if this topic's latest copy of that asset is
            # already over, the message is about that one -> ignored like a reply to it, never asked.
            done = [t for t in await self.db.recent_trades(self._now() - timedelta(days=7))
                    if self._in_scope(t, route) and (t.status in _DONE_TRADE or t.id in closing)
                    and t.plan.base_asset.upper() == base.upper() and not self._other_pair(t.plan, quote)
                    and (action.side is None or t.plan.side is action.side)]
            if done:
                trade = done[0]
        if trade is not None:
            if base is not None and trade.plan.base_asset.upper() != base.upper():
                extra.append(_issue(
                    "asset_mismatch",
                    f"Talimattaki varlık ({base}) ile eşleşen işlemin varlığı ({trade.plan.base_asset}) farklı.",
                ))
            elif base is not None and self._other_pair(trade.plan, quote):
                extra.append(_issue(
                    "asset_mismatch",
                    f"Talimattaki parite ({base}{(quote or '').upper()}) ile eşleşen işlemin paritesi "
                    f"({instrument_label(trade.plan).upper()}) farklı.",
                ))
            if action.side is not None and trade.plan.side is not action.side:
                extra.append(_issue(
                    "side_mismatch",
                    f"Talimattaki yön ({action.side.value}) ile işlemin yönü ({trade.plan.side.value}) farklı.",
                ))
            if (unstored_reply is not None and trade.status not in _DONE_TRADE
                    and not set(action.used_message_ids) & set(trade.plan.source_message_ids)):
                extra.append(_issue(
                    "reply_unlinked",
                    f"Bu mesaj, botun kaydında olmayan bir mesaja (#{unstored_reply}) yanıt olarak yazılmış; bot "
                    "başlamadan önce paylaşılmış ya da kopyalanmamış bir sinyalle ilgili olabilir. Yanıtlanan mesaj "
                    f"bilinmediği için #{trade.id} {trade.plan.base_asset} işlemi tahminle seçildi; bu mesaj o "
                    "işlemle ilgili değilse onaylamayın.",
                ))
        return trade, candidates, extra

    async def _evaluate_management(
        self, action: ParsedAction, chat_id: int, reply_to: StoredMessage | None, *,
        exclude_conf: str | None = None, route: TopicRoute | None = None,
    ) -> Evaluation:
        trade, candidates, extra = await self._resolve_trade(action, chat_id, reply_to, route=route)
        market = None
        filled: list[float] = []
        if trade is not None:
            market = await self._price(trade.plan.base_asset, trade.plan.quote_asset, trade.plan.market_type)
            if action.action is ActionType.MOVE_TP:
                try:
                    filled = await self._filled_tp_levels(trade)
                except Exception:
                    logger.exception("Filled TP levels of trade %s", trade.id)
        plan, issues = validator.build_management_plan(
            action, trade=trade, candidates=candidates, market_price=market,
            source_chat_id=chat_id, now=self._now(), filled_tp_prices=filled,
        )
        # Messages other than the managed trade's own signal: earlier questions about them still count.
        own = set(trade.plan.source_message_ids) if trade is not None else set()
        ids = [i for i in action.used_message_ids if i not in own]
        issues = merge_issues(
            extra, issues, validator.low_confidence_issues(action, self.config.llm),
            await self._pending_issues(None, chat_id, exclude_conf, ids),
            await self._outcome_issues(chat_id, ids, exclude_conf),
            await self._applied_issues(chat_id, ids, action, plan),
        )
        ignored: str | None = None
        unknown = _note_unknown(trade.note)[0] if trade is not None and trade.status is TradeStatus.FAILED else []
        if trade is not None and trade.status in _DONE_TRADE and unknown:
            # No position is stored, but an order of this trade went out and its answer was lost: it may exist
            # there, and the bot does not manage it (never "hiçbir hesapta açılamamıştı").
            where = unknown[0] if len(unknown) == 1 else f"{', '.join(unknown[:-1])} ve {unknown[-1]}"
            ignored = (f"#{trade.id} {trade.plan.base_asset} {trade.plan.side.value.upper()} işleminin {where} emrinin "
                       f"durumu bilinmiyor (emir gönderilmişti ama sonucu alınamadı); bot bu işlemi orada yönetmiyor")
        elif trade is not None and trade.status in _DONE_TRADE:
            # e.g. our stop already hit, then the trader replies "Stop" / "kapattık": nothing left to do.
            ignored = (f"#{trade.id} {trade.plan.base_asset} {trade.plan.side.value.upper()} işlemi "
                       f"{_DONE_TRADE_TR[trade.status]}")
        elif (trade is not None and not self._ends_trade(action.action, action.close_fraction)
              and await self._closing(trade)):
            # The trader has closed this trade; the bot only still closes what is left of it (retried by the
            # monitor). A stop / target change for it has nothing to do. (A close or cancel is sent again at once.)
            ignored = (f"#{trade.id} {trade.plan.base_asset} {trade.plan.side.value.upper()} işleminin kalan "
                       "pozisyonunu / bekleyen girişini bot zaten kapatmaya çalışıyor (her kontrolde yeniden deniyor)")
        return Evaluation("manage", action, plan, issues, market, trade, ignored=ignored)

    # ------------------------------------------------------------------ open
    async def _handle_open(
        self, action: ParsedAction, chat_id: int, *, reply_to: StoredMessage | None = None,
        route: TopicRoute | None = None,
    ) -> None:
        async with self._holding_open_lock(action.summary_tr or "yeni sinyal"):
            ev = await self._evaluate_open(action, chat_id, route=route)
            summary = (ev.plan.summary_tr if isinstance(ev.plan, TradePlan) else "") or action.summary_tr or "?"
            if await self._is_paused():
                await self._notify(f"Duraklatıldı: sinyal atlandı ({esc(summary)})", Severity.INFO)
                await self._log("open_skipped_paused", {"chat_id": chat_id, "action": action.model_dump(mode="json")})
                return
            limit = self.config.risk.max_open_trades
            active = await self.db.active_trades()
            if guards.max_open_trades_reached(active, limit):
                await self._notify(
                    f"Açık işlem sınırına ({limit}) ulaşıldı; sinyal atlandı ({esc(summary)}).\n"
                    f"{self._limit_filled_by(active)}", Severity.WARNING
                )
                await self._log("open_skipped_max_open", {"chat_id": chat_id, "summary": summary,
                                                          "active": [t.id for t in active]})
                return
            if not ev.automatic:
                early = self._early_brokers(ev)
                if early:
                    await self._open_early(ev, chat_id, early)
                    return
                await self._ask_eval(ev, chat_id)
                return
            assert isinstance(ev.plan, TradePlan)
            await self.execute_open(ev.plan, raw_symbol=action.symbol)

    # ------------------------------------------------------------------ confirm_open: false accounts
    @staticmethod
    def _confirms_open(broker: Broker) -> bool:
        return bool(getattr(broker.config, "confirm_open", True))

    def _early_brokers(self, ev: Evaluation) -> list[Broker]:
        """The connected accounts of ``ev``'s plan set to ``confirm_open: false`` that take it at once, without the
        owner's answer: only when the open would be asked about for doubts of the signal's own reading (low
        confidence, no target...; :attr:`Evaluation.reading_doubt_only`), never for a plan that cannot be traded or a
        doubt about existing trades / questions. An account that is not connected, or whose allowed_assets does not
        list the asset, waits for the answer as before (empty list: everything as before)."""
        plan = ev.plan
        if ev.kind != "open" or not isinstance(plan, TradePlan) or not ev.reading_doubt_only:
            return []
        if self.config.telegram.topics and not plan.route:
            return []           # (no route: execute_open refuses it anyway; the question explains it)
        return [b for b in self._plan_brokers(plan)
                if not self._confirms_open(b) and self._takes(b, plan)]

    def _asked_names(self, plan: TradePlan, early: Collection[str]) -> list[str]:
        """The configured accounts of ``plan`` (its route's; every enabled one without a route) that wait for the
        owner's answer: all but the ``early`` ones."""
        names = list(plan.broker_names) or [b.name for b in self.configured_brokers]
        return [n for n in names if n not in early and not self._left_out_name(n, plan)]

    @staticmethod
    def _early_state(o: BrokerOutcome) -> str:
        pos = o.position
        if o.kind == "late":
            return "emri gönderildi, yanıtı bekleniyor"
        if o.unknown:
            return "emri gönderildi, sonucu bilinmiyor"
        if pos is not None and pos.status is PositionStatus.PENDING:
            return "sanal tetiği kuruldu" if is_virtual_pending(pos) else "limit emri yerleştirildi"
        if pos is not None and pos.status is PositionStatus.OPEN:
            return "işleme girdi"
        return "işleme girmedi (nedeni ayrı mesajda)"

    async def _open_early(self, ev: Evaluation, chat_id: int, early: list[Broker]) -> None:
        """Open lock held. ``ev`` would be asked about; the ``early`` accounts (confirm_open: false) take it now, as
        read (their own rules - daily loss, no_hedge, duplicates of their own positions - apply as for any open),
        and the owner is asked as before for the route's other accounts. The question carries the trade: its "Evet"
        adds the other accounts to that trade while it is the same trade idea (see :meth:`_approve_open`; an early
        account whose order went out is never sent the signal twice, one that a rule of its own refused is tried
        again - the question says which), its "Hayır" or expiry leaves the early accounts' positions as they are,
        managed like any trade's."""
        plan = ev.plan
        assert isinstance(plan, TradePlan)
        names = [b.name for b in early]
        conf_id = await self._new_conf_id()
        asked = self._asked_names(plan, names)
        tag = (f"⚡ {_names(names)} için onay beklenmedi (confirm_open: false); "
               + (f"diğer hesaplar için onay soruldu (#{conf_id})." if asked else "başka hesap yok, soru sorulmadı."))
        try:
            _text, trade, outcomes = await self._critical_section(
                self._execute_open(plan, ev.action.symbol, only=frozenset(names), early_tag=tag),
                f"open-{plan.plan_id}")
        except Exception as exc:
            # (its order may have gone out: the early accounts are never sent this signal again on approval; the
            # trade it may have created is found again by its message, so that an approval adds to it - never a
            # second trade of the same message)
            logger.exception("The early open of %s failed", plan.plan_id)
            await self._notify(f"🚨 {_names(names)}: onay beklenmeden açılış hata verdi (<code>{esc(exc)}</code>); "
                               "hesapta elle kontrol edin.", Severity.ERROR)
            made = await self._trade_of_plan(plan)
            await self._ask_eval(ev, chat_id, conf_id=conf_id, early={
                "trade_id": made.id if made is not None else None, "brokers": names, "done": names,
                "line": f"⚠️ {_names(names)}: onay beklenmeden açılış hata verdi"
                        + (f" (#{made.id})" if made is not None else "")
                        + "; onaylarsanız bu hesaba tekrar gönderilmez (elle kontrol edin)."})
            return
        if trade is None:       # (the early accounts went away meanwhile: nothing was sent, asked as before)
            await self._ask_eval(ev, chat_id, conf_id=conf_id)
            return
        await self._log("open_early", {"trade_id": trade.id, "brokers": names, "conf": conf_id if asked else None,
                                       "issues": [i.code for i in ev.issues]})
        if not asked:
            return
        states = "; ".join(f"{esc(o.broker)}: {self._early_state(o)}" for o in outcomes) or "—"
        # never sent again on approval: whatever went out (or may have), or is still on its way
        done = [o.broker for o in outcomes if o.position is not None or o.sent or o.kind == "late"]
        again = [n for n in names if n not in done]       # (a rule of its own refused it: nothing was sent)
        info = {
            "trade_id": trade.id, "brokers": names, "done": done,
            "line": f"⚡ <b>#{trade.id}</b> onay beklenmeden açılışa gönderildi — {states}. Bu soru "
                    + (f"{_names(asked)} için; onaylarsanız {_names(again)} hesabı da yeniden denenir (ilk denemede emir "
                       "gönderilmedi)." if again else f"yalnızca {_names(asked)} için."),
        }
        await self._ask_eval(ev, chat_id, conf_id=conf_id, early=info)

    async def _trade_of_plan(self, plan: TradePlan) -> TradeRecord | None:
        """The trade created for ``plan`` (found by its source messages and plan id), if any."""
        for mid in plan.source_message_ids:
            try:
                found = await self.db.find_trade_by_message(plan.source_chat_id, mid)
            except Exception:
                logger.exception("Could not look up the trade of message %s", mid)
                return None
            if found is not None and found.plan.plan_id == plan.plan_id:
                return found
        return None

    @staticmethod
    def _limit_filled_by(active: list[TradeRecord]) -> str:
        """HTML: the active trades that fill ``risk.max_open_trades`` (ids and instruments), so the owner can act.
        Every active trade of every topic counts, waiting entries included."""
        items = [
            f"#{t.id} {esc(instrument_label(t.plan).upper())} {t.plan.side.value.upper()} "
            f"({_ACTIVE_TRADE_TR.get(t.status, t.status.value)}" + (f" · {esc(t.plan.route)}" if t.plan.route else "") + ")"
            for t in sorted(active, key=lambda t: t.id) if t.status in ACTIVE_TRADE
        ]
        return ("Sınırı dolduran işlemler: " + ", ".join(items) + ". Yer açmak için bunlardan birini kapatın veya "
                "iptal edin (bekleyen girişler de sayılır); sınır config.yaml'daki risk.max_open_trades değeridir.")

    async def execute_open(self, plan: TradePlan, *, raw_symbol: str | None = None,
                           skip: Collection[str] = (), into: TradeRecord | None = None,
                           size_stop: float | None = None) -> str:
        """Open ``plan`` on every broker that can trade it (only ``plan.broker_names`` when it names any:
        a forum topic's brokers). Returns an HTML result text.
        Runs as a critical section: never interrupted half-way by a cancelled caller or shutdown.
        It returns at the latest LEG_DEADLINE_SEC after the orders went out: a broker that has not answered by
        then is reported as late and its result follows in a separate message (see :meth:`_late_leg_done`).
        ``skip``: brokers that already took this signal without waiting (confirm_open: false, see
        :meth:`_open_early`): never sent it again, never told "skipped" or remembered as missed. ``into``: their
        trade, still active: the other brokers' positions are added to it (no second trade)."""
        text, _trade, _outcomes = await self._critical_section(
            self._execute_open(plan, raw_symbol, skip=frozenset(skip), into=into, size_stop=size_stop),
            f"open-{plan.plan_id}")
        return text

    async def _execute_open(
        self, plan: TradePlan, raw_symbol: str | None, *, only: frozenset[str] | None = None,
        skip: frozenset[str] = frozenset(), into: TradeRecord | None = None, early_tag: str | None = None,
        size_stop: float | None = None,
    ) -> tuple[str, TradeRecord | None, list[BrokerOutcome]]:
        """(report, trade, outcomes). ``only``: the confirm_open: false accounts that take the signal before the
        owner's answer (:meth:`_open_early`; ``early_tag``: a line its report carries): the others are neither
        sent it nor told skipped here (their question follows); none of those accounts connected now -> no trade
        (None). ``skip`` / ``into``: see :meth:`execute_open`."""
        if self.config.telegram.topics and not plan.route:
            # Topics route every trade to specific brokers; without a route we would open everywhere.
            text = (f"🚨 <b>{esc(plan.base_asset)} {plan.side.value.upper()}</b>: sinyalin konusu (topic) "
                    "belirlenemediği için işlem AÇILMADI (yanlış brokerda açılmasın diye).")
            await self._notify(text, Severity.ERROR)
            await self._log("open_refused_no_route", {"plan": plan.model_dump(mode="json")})
            return text, None, []
        # ONE look at the connected brokers decides both who is told "skipped" and who takes the trade: a broker that
        # connects in between (an optional one connecting in the background after a restart) does not take a trade
        # the owner was just told it skips.
        routed = [b for b in self._plan_brokers(plan) if b.name not in skip and (only is None or b.name in only)]
        if only is not None and not routed:
            return "", None, []
        if into is not None and not routed:
            # (the early accounts' trade stays as it is: never FAILED because the others are not connected)
            label = f"#{into.id} {esc(plan.base_asset)} {plan.side.value.upper()}"
            text = (f"🚨 <b>{label}</b>: {_names(self._asked_names(plan, skip))} bağlı değil; bu işlem o "
                    f"hesaplarda AÇILMADI ({_names(sorted(skip))} hesabındaki işlem sürüyor).")
            await self._notify(text, Severity.ERROR)
            await self._log("open_others_not_connected", {"trade_id": into.id, "skip": sorted(skip)})
            return text, into, []
        trade = into if into is not None else await self.db.create_trade(plan)
        if plan.broker_names and not routed:
            async with self.trade_lock(trade.id):
                return await self._no_route_broker(trade), trade, []
        down: list[tuple[str, str]] = []
        if only is None:
            # (the optional brokers the notice below tells "skipped": remembered for a catch-up once they are back)
            down = [(n, why) for n, why in self._skipped_optional(plan, routed) if n not in skip]
            await self._optional_skip_notice(plan, routed=routed, skip=skip)
        label = f"#{trade.id} {esc(plan.base_asset)} {plan.side.value.upper()}"
        late: list[_LateLeg] = []
        async with self.trade_lock(trade.id):
            if into is not None:
                # (looked at again under its lock: the trader may have closed it while the approval was checked)
                fresh = await self.db.get_trade(into.id)
                if fresh is None or fresh.status not in ACTIVE_TRADE or await self._closing(fresh):
                    raise _IntoEnded(fresh)     # (closed, or its close owed / on its way: over for the trader)
            await self._log("open_start", {"trade_id": trade.id, "plan": plan.model_dump(mode="json"),
                                           **({"only": sorted(only)} if only is not None else {}),
                                           **({"skip": sorted(skip)} if skip else {})})
            brokers = [b for b in routed if self._takes(b, plan)]
            flow = _OpenFlow()
            # While this flow waits for a slower broker, the fast check protects what the other legs have saved
            # (a resting exchange limit that fills gets its stop at once, not when the flow ends).
            self.monitor.lend(trade.id)
            try:
                # (an early flow waits only an optional account's short grace: the owner's question comes after it)
                answered, waiting = await self._run_open_legs(brokers, plan, trade, raw_symbol, flow,
                                                              short=only is not None, size_stop=size_stop)
            finally:
                protected = await self.monitor.unlend(trade.id, timeout=LEG_DEADLINE_SEC)
            # In route order. A broker of the route that does not take the signal (its allowed_assets does not list
            # the asset; gold / forex of a crypto topic on an fx_only_from_fx_topic account) is named too.
            outcomes: list[BrokerOutcome] = [
                answered[b.name] if b.name in answered else BrokerOutcome(
                    b.name, "filtered", self._not_taken_text(b, plan), benign=True)
                for b in routed
            ]
            if protected:
                # The fast check synced a saved position meanwhile (e.g. the limit filled and got its stop): the
                # trade is rolled up from what is stored now, and the owner is told what it is now.
                stored = {p.broker: p for p in await self.db.broker_positions(trade.id)}
                for o in outcomes:
                    now_pos = stored.get(o.broker) if o.position is not None else None
                    if now_pos is not None and o.position is not None and now_pos.status is not o.position.status:
                        o.text += f" → şimdi {pos_status_text(now_pos)}"
                        o.position = now_pos
            positions = [o.position for o in outcomes if o.position is not None]
            if into is not None:        # (the early accounts' positions belong to this trade too)
                flowed = {o.broker for o in outcomes}
                positions += [p for p in await self.db.broker_positions(trade.id) if p.broker not in flowed]
            status = rollup_status(positions)
            if waiting and status not in ACTIVE_TRADE:
                # Nothing is open yet but a broker has not answered: the trade is still being sent. Its late
                # leg decides (opened -> the trade is rolled up again; not opened -> FAILED then).
                status = TradeStatus.OPENING
            # (an order sent whose answer was lost is kept as "unknown": a late leg booked later must not call the
            # trade "açılamadı" on every broker while it may exist there, see _book_late_leg)
            notes = "; ".join(f"{o.broker}: {_note_kind(o)}" for o in outcomes if o.kind != "ok") or None
            if into is not None and notes and into.note:
                notes = f"{into.note}; {notes}"
            trade = await self.db.update_trade(trade.id, status=status, note=notes)
            for o in outcomes:              # (his account without a position from this open: he is told why)
                if (o.position is None and o.kind != "late") or o.unknown:
                    await self._friend_open_note(f"#{trade.id} {plan.base_asset} {plan.side.value.upper()}", o)
            late = [self._watch_late_leg(trade, plan, name, task, f"#{trade.id} {plan.base_asset} "
                                         f"{plan.side.value.upper()}", raw_symbol=raw_symbol)
                    for name, task in waiting.items()]
            if late:
                await self._late_state(add=late)
            flow.released = True        # from here on a late leg takes the trade lock itself to write its position

        extra: list[str] = []
        if into is not None and skip:
            extra.append(f"• {_names(sorted(skip))}: onay beklenmeden önceden işleme alınmıştı; tekrar gönderilmedi")
        if early_tag:
            extra.append(early_tag)
        suffix = "".join(f"\n{e}" for e in extra)

        async def say(text: str, severity: Severity) -> None:
            await self._notify(text + suffix, severity)

        # (an early flow speaks of its own accounts only: the others are asked next)
        where = f"{_names(sorted(only))} hesabında" if only is not None else "hiçbir brokerda"
        try:
            lines = [f"• {o.text}" for o in outcomes]
            if into is None and (not outcomes or all(o.kind in ("unsupported", "filtered") for o in outcomes)):
                head = (f"⚠️ <b>{label}: {_names(sorted(only))} bu varlığı işlemiyor</b>." if only is not None
                        else f"⚠️ <b>{label}: hiçbir broker bu varlığı işlemiyor</b>; sinyal kopyalanamadı.")
                named = "\n" + "\n".join(lines) if any(o.kind == "filtered" for o in outcomes) else ""
                await say(f"{head}\n{esc(plan.summary_tr)}{named}", Severity.WARNING)
            elif status is TradeStatus.OPENING:
                unknown, maybe = _unknown_of(outcomes)
                if unknown:
                    # (an order whose answer was lost may exist there: never "henüz hiçbir brokerda açılmadı")
                    head = (f"⏳ <b>{label}: {_unknown_open_text(unknown, maybe)}</b>; yanıt vermeyen broker "
                            "bekleniyor.")
                else:
                    head = f"⏳ <b>{label}: henüz {where} açılmadı</b>; yanıt vermeyen broker bekleniyor."
                await say(head + "\n" + "\n".join(lines), Severity.WARNING)
            elif status is TradeStatus.FAILED and all(o.benign for o in outcomes):
                head = f"ℹ️ <b>{label} açılmadı</b> (hedging yasağı)"
                await say(head + "\n" + "\n".join(lines), Severity.WARNING)
            elif status is TradeStatus.FAILED and any(o.unknown for o in outcomes):
                # An order went out and its answer was lost: it may exist there. Never "açılamadı".
                head = f"🚨 <b>{label}: {_unknown_open_text(*_unknown_of(outcomes))}</b>"
                await say(head + "\n" + "\n".join(lines), Severity.ERROR)
            elif status is TradeStatus.FAILED:
                head = f"🚨 <b>{label} {where} açılamadı</b>"
                await say(head + "\n" + "\n".join(lines), Severity.ERROR)
            else:
                # An account of the owner (a broker that is not optional) left this trade out: a rule (the prop
                # account's daily loss limit, the hedging ban...), an error, a symbol it does not trade. The trade is
                # then on SOME of his accounts only, and the headline says so and names them; why is in their lines
                # (that line is the one message about it: _open_on_broker no longer sends it separately). An optional
                # broker that left it out is told in its line only, as before.
                optional = {b.name for b in routed if self._is_optional(b)}
                missed = [o.broker for o in outcomes
                          if o.kind in ("skipped", "error", "unsupported") and o.broker not in optional]
                if status is TradeStatus.PENDING:
                    # What was really placed: resting limit orders (on the exchange, or the manual instruction)
                    # and / or a virtual trigger that waits for the reference price (no order at that broker yet).
                    resting = [o for o in outcomes
                               if o.position is not None and o.position.status is PositionStatus.PENDING]
                    virtual = [o.broker for o in resting if is_virtual_pending(o.position)]   # type: ignore[arg-type]
                    real = [o.broker for o in resting if not is_virtual_pending(o.position)]  # type: ignore[arg-type]
                    if virtual and real:
                        title = (f"{label}: {_accounts(real)} limit emri yerleştirildi, {_accounts(virtual)} sanal "
                                 "tetik kuruldu")
                    elif virtual:
                        title = f"{label} sanal tetik kuruldu"
                    else:
                        title = f"{label} limit emri yerleştirildi"
                else:
                    title = f"{label} kısmen açıldı" if missed else f"{label} açıldı"
                icon = "⚠️" if missed or any(o.kind in ("partial", "error", "late") for o in outcomes) else "✅"
                head = f"{icon} <b>{title}</b>"
                unknown = [o.broker for o in outcomes if o.unknown and o.broker in missed]
                definite = [name for name in missed if name not in unknown]
                if definite:
                    head += f" — {_accounts(definite)} açılmadı (nedeni aşağıda)"
                if unknown:         # (sent, answer lost: it may have opened there)
                    head += f" — {_unknown_open_text(unknown, _unknown_of(outcomes)[1])}"
                if self.config.dry_run:
                    head += " <i>(dry-run: gerçek emir yok)</i>"
                # A broker of the route that did not take the trade (or has not answered yet) is always reported,
                # whatever notify_on_execution says: "all opened" and "one was left out" must never look the same.
                # (an early open is always told: the owner has not approved it)
                if (self.config.notifier.notify_on_execution or only is not None
                        or any(o.kind in _NOT_OPENED for o in outcomes)):
                    await say(f"{head}\n{fmt.format_plan(plan)}\n\n" + "\n".join(lines),
                                       Severity.WARNING if missed else Severity.INFO)
                elif any(o.size_capped for o in outcomes):
                    # Execution reports are off; a size the bot limited (less than 1R at risk) is told all the same.
                    dry = " <i>(dry-run: gerçek emir yok)</i>" if self.config.dry_run else ""
                    await say(
                        f"⚠️ <b>{title}</b>{dry}: miktar sınırlandı, gerçek risk hedefin altında\n"
                        + "\n".join(f"• {o.text}" for o in outcomes if o.size_capped), Severity.WARNING)
            await self._log("open_done", {
                "trade_id": trade.id, "status": status.value,
                "outcomes": [{"broker": o.broker, "kind": o.kind, "text": o.text} for o in outcomes],
            })
            # An optional broker that was not connected, or whose adapter refused before sending anything (its link
            # known down): asked again once it is healthy (see _catch_up_check). Nothing changes for the others.
            down += [(o.broker, o.text) for o in outcomes if o.unavailable and self._optional_name(o.broker)]
            for name, why in down:
                await self._remember_missed(plan, trade.id, name, why, raw_symbol=raw_symbol)
        finally:
            for leg in late:
                leg.announced.set()     # the late results may be reported now (always after this report)
        return "\n".join([head, *lines, *extra]), trade, outcomes

    # ------------------------------------------------------------------ broker legs of an open flow
    async def _run_open_legs(
        self, brokers: list[Broker], plan: TradePlan, trade: TradeRecord, raw_symbol: str | None, flow: _OpenFlow,
        *, short: bool = False, size_stop: float | None = None,
    ) -> tuple[dict[str, BrokerOutcome], dict[str, asyncio.Task[BrokerOutcome]]]:
        """Send ``plan`` to every broker at once, each in its own task, and wait until all have answered, but
        never longer than LEG_DEADLINE_SEC; an optional broker only OPTIONAL_LEG_GRACE_SEC (see
        :meth:`_wait_legs`; LEG_DEADLINE_SEC when every broker of the route is optional). Returns (outcome per
        broker, still running leg task per broker): a broker that has not answered gets the "late" outcome and
        its task keeps running (never cancelled: its order may already be at the broker). This also takes the
        wait of an optional broker for its own earlier unanswered order (:meth:`_open_leg`) out of the flow:
        that wait goes on inside its leg task. ``short``: a flow of optional brokers only waits their grace
        (OPTIONAL_LEG_GRACE_SEC), not LEG_DEADLINE_SEC (an early open: the owner's question waits for it)."""
        if not brokers:
            return {}, {}
        started = asyncio.get_running_loop().time()
        tasks: dict[str, asyncio.Task[BrokerOutcome]] = {}
        for b in brokers:
            extra = {"size_stop": size_stop} if size_stop is not None else {}
            task = asyncio.ensure_future(self._open_leg(b, plan, trade, raw_symbol, flow, **extra))
            task.set_name(f"open-{plan.plan_id}-{b.name}")
            tasks[b.name] = task
        optional = {b.name for b in brokers if self._is_optional(b)}
        await self._wait_legs(tasks, optional, started, required_sec=LEG_DEADLINE_SEC,
                              all_optional_sec=None if short else LEG_DEADLINE_SEC, blocked=flow.blocked)
        outcomes: dict[str, BrokerOutcome] = {}
        waiting: dict[str, asyncio.Task[BrokerOutcome]] = {}
        for name, task in tasks.items():
            if task.done():
                outcomes[name] = self._leg_outcome(name, task)
            else:
                waiting[name] = task
                outcomes[name] = BrokerOutcome(
                    name, "late", f"⏳ {esc(name)}: yanıt bekleniyor; sonuç ayrıca bildirilecek")
        return outcomes, waiting

    @staticmethod
    async def _wait_legs(
        tasks: dict[str, asyncio.Task[Any]], optional: set[str], started: float, *,
        required_sec: float | None, all_optional_sec: float | None, blocked: set[str] | None = None,
    ) -> None:
        """Wait for the broker legs of one flow (``tasks``: broker name -> leg task, started at loop time
        ``started``). The legs of the owner's brokers (names not in ``optional``) are waited for at most
        ``required_sec`` (None: until they have answered); those of optional brokers only until
        OPTIONAL_LEG_GRACE_SEC after ``started`` - or ``all_optional_sec`` (None: the same grace) when every leg
        of the flow is optional - and not at all when they are in ``blocked`` (waiting for an earlier leg of
        their account that is already late; read once the owner's legs have answered). A leg still running then
        is left running, never cancelled: the caller treats it as "late". An optional broker that is slow or
        does not answer therefore never holds the flow (and the locks it holds) longer than the grace."""
        loop = asyncio.get_running_loop()
        grace = min(OPTIONAL_LEG_GRACE_SEC, LEG_DEADLINE_SEC)
        required = [t for name, t in tasks.items() if name not in optional]
        if not required:
            limit = grace if all_optional_sec is None else all_optional_sec
            pending = list(tasks.values())
            if all_optional_sec is None and blocked is not None:
                await asyncio.sleep(0)      # every leg has taken its first step: a blocked one has said so
                pending = [t for name, t in tasks.items() if not t.done() and name not in blocked]
            left = started + limit - loop.time()
            if pending and left > 0:
                await asyncio.wait(pending, timeout=left)
            return
        await asyncio.wait(required, timeout=required_sec)
        slow = [t for name, t in tasks.items()
                if name in optional and not t.done() and name not in (blocked or set())]
        left = started + grace - loop.time()
        if slow and left > 0:
            await asyncio.wait(slow, timeout=left)

    async def _open_leg(
        self, broker: Broker, plan: TradePlan, trade: TradeRecord, raw_symbol: str | None, flow: _OpenFlow,
        **extra: Any,
    ) -> BrokerOutcome:
        """One broker's part of an open flow. While the broker still has an unanswered (late) leg of an earlier
        signal in flight, or a virtual entry of its account is being sent, no second open is started on it
        (hedge / daily-loss / margin checks would race): this leg waits for the earlier one for most of the
        deadline and otherwise gives up with an error outcome. ``extra``: keyword arguments of
        :meth:`_open_on_broker` (a catch-up open)."""
        name = broker.name
        loop = asyncio.get_running_loop()
        give_up_at = loop.time() + LEG_DEADLINE_SEC * BUSY_WAIT_SHARE
        while True:     # (again after each wait: another open of this account may have started meanwhile)
            previous = self._leg_running.get(name)
            if previous is None or previous.done():
                break
            if any(leg.task is previous for leg in self._late_legs.values()):
                flow.blocked.add(name)      # behind an order that is already late: the flow does not wait for this
            left = give_up_at - loop.time()
            if left > 0:
                await asyncio.wait({previous}, timeout=left)
            if not previous.done():
                text = f"{esc(name)} önceki emrine hâlâ yanıt vermedi; bu işlem {esc(name)}'da açılmadı"
                if not flow.released:       # (a late leg: its result is reported once, by _late_leg_done)
                    await self._notify(text, Severity.ERROR)
                return BrokerOutcome(name, "error", text, busy=True)
        me = asyncio.current_task()
        if me is not None:
            self._leg_running[name] = me
        try:
            return await self._open_on_broker(broker, plan, trade, raw_symbol, flow=flow, **extra)
        finally:
            if self._leg_running.get(name) is me:
                del self._leg_running[name]

    @staticmethod
    def _leg_outcome(name: str, task: asyncio.Task[BrokerOutcome]) -> BrokerOutcome:
        """Outcome of a finished leg task. :meth:`_open_on_broker` turns every failure into an outcome itself;
        a leg task that died all the same (cancelled from outside, a bug) still becomes an error outcome."""
        if task.cancelled():
            # Cut off at a point nobody knows: before or after its order request went out (``cut_off``: "emir
            # gönderilmiş olabilir", never "emir gönderildi"; ``sent`` stays True: it may exist there).
            logger.error("Open leg %s was cancelled", task.get_name())
            return BrokerOutcome(name, "error", f"{esc(name)}: işlem yarıda kesildi; emir gönderilmiş olabilir, "
                                 "brokerda elle kontrol edin", sent=True, unknown=True, cut_off=True)
        exc = task.exception()
        if exc is not None:
            logger.error("Open leg %s failed", task.get_name(), exc_info=exc)
            return BrokerOutcome(name, "error", f"{esc(name)}: beklenmeyen hata <code>{esc(exc)}</code>")
        return task.result()

    def _watch_late_leg(
        self, trade: TradeRecord, plan: TradePlan, name: str, task: asyncio.Task[BrokerOutcome], label: str,
        *, catch_up: bool = False, raw_symbol: str | None = None, approval: str = "onayınızla",
    ) -> _LateLeg:
        """Register a leg that missed the deadline and start the background task that books it when it answers.
        That task counts as a running order flow: shutdown waits for it like for any critical section.
        ``catch_up``: the leg is the approved open of a missed signal (Engine catch-up), watched from its start."""
        leg = _LateLeg(trade.id, name, label, task, reopen=catch_up, raw_symbol=raw_symbol, approval=approval)
        self._late_legs[(trade.id, name)] = leg
        if catch_up:
            logger.info("Open %s: the approved catch-up open on %s runs in the background", plan.plan_id, name)
        else:
            logger.warning("Open %s: %s has not answered within its deadline (%.0fs; optional broker: %.0fs); the "
                           "flow finishes without it and its leg continues in the background", plan.plan_id, name,
                           LEG_DEADLINE_SEC, OPTIONAL_LEG_GRACE_SEC)
        watcher = asyncio.ensure_future(self._late_leg_done(leg, plan))
        watcher.set_name(f"late-{plan.plan_id}-{name}")
        self._critical.add(watcher)
        watcher.add_done_callback(self._critical_done)
        watcher.add_done_callback(self._orphan_done)
        return leg

    async def _late_leg_done(self, leg: _LateLeg, plan: TradePlan) -> None:
        """Wait (in the background, without holding any lock) until a late leg has answered, then book its
        result under the trade lock and tell the owner: always, whatever notify_on_execution says."""
        name = leg.broker
        label = esc(leg.label)
        removed = False
        try:
            await asyncio.wait({leg.task})          # never cancelled: its order may already be at the broker
            await leg.announced.wait()
            outcome = self._leg_outcome(name, leg.task)
            async with self.trade_lock(leg.trade_id):
                text, severity = await self._book_late_leg(leg, plan, outcome)
                self._late_legs.pop((leg.trade_id, name), None)     # booked: its position is managed like any other
            if outcome.unavailable and not leg.reopen:
                # (refused before anything was sent: not connected / link known down - caught up when it is back)
                await self._remember_missed(plan, leg.trade_id, name, outcome.text, raw_symbol=leg.raw_symbol)
            if not self._brokers_closed:
                # Booked (its position is stored, or its outcome is): a stop while its catch-up is awaited below must
                # not make the restart say that this order was still unanswered.
                await self._late_state(remove=[leg])
                removed = True
            if leg.catch_up is not None:
                text, severity = await self._with_catch_up(leg, text, severity)
            if leg.closer is not None:
                text, severity = await self._with_closer(leg, text, severity)
        except Exception as exc:
            logger.exception("Late leg %s of trade #%s could not be booked", name, leg.trade_id)
            text, severity = (
                f"🚨 <b>{label}</b> — {esc(name)} geç yanıt verdi ama sonucu işlenirken hata oluştu: "
                f"<code>{esc(exc)}</code>\n{esc(name)} hesabında bu işlemin emrini / pozisyonunu elle kontrol edin.",
                Severity.ERROR,
            )
        finally:
            self._late_legs.pop((leg.trade_id, name), None)
        if not self._brokers_closed and not removed:
            await self._late_state(remove=[leg])
        # else: shutdown gave up waiting and closed the brokers under this leg; whatever it returned then says
        # nothing about its order, and this message may no longer reach the owner. The stored note stays, so
        # the restart tells the owner to check that account (see _report_interrupted_legs).
        await self._notify(text, severity)

    async def _book_late_leg(self, leg: _LateLeg, plan: TradePlan, outcome: BrokerOutcome) -> tuple[str, Severity]:
        """Trade lock held. Roll the trade up again with the late leg's position. If the trade has ended in the
        meantime (closed / cancelled, or the trader closed or cancelled it while this leg was in flight), the
        late position is closed / cancelled at once through the normal close path. A trade that is FAILED or
        still OPENING has not ended: no other broker opened it, so the late position is the trade.
        Returns (HTML message, severity)."""
        name = leg.broker
        trade = await self.db.get_trade(leg.trade_id)
        if trade is None:
            raise KeyError(f"trade {leg.trade_id} not found")
        positions = await self.db.broker_positions(trade.id)
        pos = next((p for p in positions if p.broker == name), None)     # the stored row (the monitor may have synced it)
        if pos is None and outcome.position is not None:                 # the leg always stores it; never lose it
            pos = outcome.position
            await self.db.save_broker_position(trade.id, pos)
            positions = await self.db.broker_positions(trade.id)
        lines = [f"• {outcome.text}"]
        severity = (Severity.INFO if outcome.kind == "ok"
                    else Severity.WARNING if outcome.kind in ("skipped", "unsupported") else Severity.ERROR)
        ended = leg.close_on_arrival
        if ended is None and trade.status in (TradeStatus.CLOSED, TradeStatus.CANCELLED):
            ended = f"işlem bu arada {'kapandı' if trade.status is TradeStatus.CLOSED else 'iptal edildi'}"
        active = pos is not None and pos.status in ACTIVE_POSITION
        if active and ended:
            assert pos is not None
            closing = ManagementPlan(
                plan_id=uuid.uuid4().hex[:10], action=ActionType.CLOSE, trade_id=trade.id, close_fraction=1.0,
                source_chat_id=plan.source_chat_id, summary_tr="geç açılan pozisyon kapatıldı", created_at=self._now(),
            )
            if self._own_lock_leg(pos):
                # An optional broker's position: closed in a task of its own under its position lock (one call about
                # it at a time: the monitor may be syncing it), never under this trade lock - a slow friend's account
                # must not hold the owner's brokers of the trade (a close retry, the next instruction) meanwhile. The
                # close is remembered on the position first (stored with the booking): if that task cannot do it,
                # the monitor tries it again. Its result is reported with this notice (see _with_closer).
                # (due for the monitor only later: the close task below sends it; when that task fails, its own
                # failure makes the close due at the monitor's next pass)
                pos = await self._want_close(trade, pos, closing, due_in=CLOSE_RETRY_BACKOFF_SEC[1])
                positions = await self.db.broker_positions(trade.id)
                leg.closer_why, leg.closer_pos = ended, pos
                leg.closer = self._start_close_on_arrival(leg, trade.id, closing)
            else:
                done = await self._manage_position(closing, trade, pos)
                positions = await self.db.broker_positions(trade.id)
                line, failed = self._closed_on_arrival_line(name, ended, pos, done)
                lines.append(line)
                if failed or done.kind != "ok":
                    severity = Severity.ERROR
                elif severity is not Severity.ERROR:
                    severity = Severity.WARNING
        elif active and (leg.missed_plans or leg.missed):
            assert pos is not None
            if leg.missed_plans:
                # The trader changed the trade while this order was unanswered (the other brokers have the change, or
                # owe it): the same change is applied to this position now - the latest stop / targets in this
                # broker's scale and offset, a partial close down to what is to stay open - and owed to it (applied
                # by the bot later) when it does not work now. In a task of its own, never under this trade lock (a
                # slow friend's account must not hold the owner's management of the trade); it takes the lock this
                # position is written under before any later instruction can (see _late_leg_catch_up).
                leg.catch_up = self._start_catch_up(leg, trade, pos)
            if leg.missed:
                lines.append("• ⚠️ Bu emir yanıt beklerken işlemde yapılan şu değişiklikler bu pozisyona UYGULANMADI: "
                             + esc("; ".join(leg.missed)) + f". {esc(name)} hesabında elle kontrol edin.")
                severity = Severity.ERROR
        elif pos is None and outcome.unknown:
            # Nobody knows whether this order opened: what the trade got meanwhile cannot be applied to it.
            if ended:
                lines.append(f"• ⚠️ {esc(ended)}; bu emir {esc(name)} hesabında açıldıysa elle kapatın.")
            else:
                changes = self._late_promises(leg)["changes"] + list(leg.missed)
                if changes:
                    lines.append("• ⚠️ Bu emir yanıt beklerken işlemde yapılan şu değişiklikler bu hesaba "
                                 "UYGULANMADI (emrin durumu bilinmiyor): " + esc("; ".join(changes))
                                 + f". Emir {esc(name)} hesabında açıldıysa bunları elle uygulayın.")
        status = rollup_status(positions)
        others = any(tid == trade.id and broker != name for tid, broker in self._late_legs)
        if others and status not in ACTIVE_TRADE and trade.status is TradeStatus.OPENING:
            status = TradeStatus.OPENING            # another late leg of this trade is still in flight
        parts = [p for p in (trade.note or "").split("; ") if p and p != f"{name}: late"
                 and not (leg.reopen and p.startswith(f"{name}: "))]
        if outcome.kind != "ok":
            parts.append(f"{name}: {_note_kind(outcome)}")
        note = "; ".join(parts)
        if status is not trade.status or note != (trade.note or ""):
            await self.db.update_trade(trade.id, status=status, note=note)
        if status is TradeStatus.FAILED and trade.status is TradeStatus.OPENING:
            # (an order that went out and got no answer may exist there - this one or one booked before: never
            # "açılamadı" then; every such broker of the trade is named)
            unknown, maybe = _note_unknown(note)
            text = _unknown_open_text(unknown, maybe)
            lines.append(f"• {text[:1].upper()}{text[1:]}." if unknown else "• Bu işlem hiçbir brokerda açılamadı.")
        await self._log("open_late_done", {
            "trade_id": trade.id, "broker": name, "kind": outcome.kind, "status": status.value,
            "closed_on_arrival": bool(active and ended), "text": outcome.text,
        })
        if pos is None or outcome.unknown:
            await self._friend_open_note(leg.label, outcome)
        opened = active and not ended and outcome.kind == "ok"
        icon = "✅" if opened else ("⚠️" if severity is not Severity.ERROR else "🚨")
        if outcome.busy:        # nothing was sent: the account's earlier order is still unanswered
            return f"{icon} <b>{esc(leg.label)}</b> — {esc(name)}'da açılmadı\n" + "\n".join(lines), severity
        if leg.reopen:          # the open the owner approved afterwards (catch-up of a missed signal)
            if opened:
                what = f"sonradan açıldı ({leg.approval})"
            elif outcome.unknown:
                what = f"sonradan açma emri gönderildi ama sonucu bilinmiyor ({leg.approval})"
            elif active:
                what = f"sonradan açıldı ({leg.approval}); ayrıntı aşağıda"
            else:
                what = f"sonradan açılamadı ({leg.approval})"
            return f"{icon} <b>{esc(leg.label)}</b> — {esc(name)} hesabında {what}\n" + "\n".join(lines), severity
        return f"{icon} <b>{esc(leg.label)}</b> — {esc(name)} geç yanıt verdi\n" + "\n".join(lines), severity

    @staticmethod
    def _closed_on_arrival_line(name: str, ended: str, pos: BrokerPosition, done: BrokerOutcome) -> tuple[str, bool]:
        """(HTML line of a late notice, did it fail) for the close of a position that arrived after the trade ended."""
        gone = done.position is not None and done.position.status not in ACTIVE_POSITION
        if done.kind in ("ok", "partial") and gone:
            return f"• {esc(ended)}; geç açılan bu pozisyon hemen kapatıldı ({done.text})", False
        # (the close is remembered on the position: the monitor tries it again, see _want_close)
        size = pos.remaining_quantity if pos.status is PositionStatus.OPEN else pos.quantity
        held = f"{esc(name)} hesabındaki {_qty(size)} {esc(pos.broker_symbol)} {pos.side.value.upper()}"
        if done.unknown:
            # Its close / cancel went out and the answer was lost: it may have worked - never "KAPATILAMADI".
            if pos.status is PositionStatus.OPEN:
                return (f"• 🚨 {esc(ended)} ama {held} pozisyonunun kapanıp kapanmadığı BİLİNMİYOR ({done.text}). "
                        f"{esc(name)} hesabında kontrol edin; açıksa elle de kapatabilirsiniz."), True
            return (f"• 🚨 {esc(ended)} ama {held} emrinin iptal edilip edilmediği BİLİNMİYOR ({done.text}). "
                    f"{esc(name)} hesabında kontrol edin; duruyorsa elle de iptal edebilirsiniz."), True
        return (f"• 🚨 {esc(ended)} ama {held} {'pozisyonu' if pos.status is PositionStatus.OPEN else 'emri'} "
                f"KAPATILAMADI ({done.text}). İsterseniz {esc(name)} hesabında elle de kapatabilirsiniz."), True

    def _start_close_on_arrival(
        self, leg: _LateLeg, trade_id: int, closing: ManagementPlan
    ) -> asyncio.Task[BrokerOutcome]:
        """Start :meth:`_close_on_arrival` (called by _book_late_leg with the trade lock held). It counts as a running
        order flow: shutdown waits for it."""
        task = asyncio.ensure_future(self._close_on_arrival(leg, trade_id, closing))
        task.set_name(f"late-close-{trade_id}-{leg.broker}")
        self._critical.add(task)
        task.add_done_callback(self._critical_done)
        task.add_done_callback(self._orphan_done)
        return task

    async def _close_on_arrival(self, leg: _LateLeg, trade_id: int, closing: ManagementPlan) -> BrokerOutcome:
        """Close an optional broker's late position whose trade has ended, under its position lock only (the close
        wish is stored already, see _book_late_leg). Then the trade is rolled up again under its lock, as the booking
        did after its close: the same final status."""
        name = leg.broker
        async with self.monitor.position_turn(trade_id, name):
            trade = await self.db.get_trade(trade_id)
            pos = next((p for p in await self.db.broker_positions(trade_id) if p.broker == name), None)
            if trade is None or pos is None or pos.status not in ACTIVE_POSITION:
                done = BrokerOutcome(name, "ok", f"{esc(name)}: pozisyon zaten kapanmış", pos)
            else:
                done = await self._manage_position(closing, trade, pos)
        async with self.trade_lock(trade_id):
            fresh = await self.db.get_trade(trade_id)
            positions = await self.db.broker_positions(trade_id)
            if fresh is not None and positions:
                status = rollup_status(positions)
                if (self._has_late_open_leg(trade_id) and status not in ACTIVE_TRADE
                        and fresh.status is TradeStatus.OPENING):
                    status = TradeStatus.OPENING        # another late leg of this trade is still in flight
                if status is not fresh.status:
                    await self.db.update_trade(trade_id, status=status)
        return done

    def _closer_line(self, leg: _LateLeg, task: asyncio.Task[BrokerOutcome]) -> tuple[str, Severity]:
        """(line for the late notice, its severity) from a finished :meth:`_close_on_arrival`."""
        pos = leg.closer_pos
        assert pos is not None
        if task.cancelled():
            done = BrokerOutcome(leg.broker, "error", f"{esc(leg.broker)}: işlem yarıda kesildi", pos)
        elif task.exception() is not None:
            done = BrokerOutcome(leg.broker, "error", f"{esc(leg.broker)}: beklenmeyen hata "
                                 f"<code>{esc(task.exception())}</code>", pos)
        else:
            done = task.result()
        line, failed = self._closed_on_arrival_line(leg.broker, leg.closer_why, pos, done)
        return line, Severity.ERROR if failed or done.kind != "ok" else Severity.WARNING

    async def _with_closer(self, leg: _LateLeg, text: str, severity: Severity) -> tuple[str, Severity]:
        """The late leg's notice with the result of its close on arrival, when that is done within
        OPTIONAL_LEG_GRACE_SEC (no lock is held here); otherwise the notice says it is being closed and the result
        follows on its own."""
        task = leg.closer
        assert task is not None
        finished, _pending = await asyncio.wait({task}, timeout=OPTIONAL_LEG_GRACE_SEC)
        if task in finished:
            line, closed = self._closer_line(leg, task)
            final = Severity.ERROR if Severity.ERROR in (severity, closed) else Severity.WARNING
            if final is Severity.ERROR and text.startswith("⚠️ "):
                text = "🚨 " + text.removeprefix("⚠️ ")     # (the icon follows the severity, as before)
            return "\n".join([text, line]), final

        def told_later(t: asyncio.Task[BrokerOutcome], leg: _LateLeg = leg) -> None:
            line, sev = self._closer_line(leg, t)
            self._spawn(self._notify(f"<b>{esc(leg.label)}</b> — {esc(leg.broker)}:\n{line}", sev),
                        "late-close-notice")
        task.add_done_callback(told_later)
        return (text + f"\n• {esc(leg.closer_why)}; geç açılan bu pozisyon kapatılıyor; sonuç ayrıca bildirilecek."), \
            Severity.WARNING if severity is not Severity.ERROR else severity

    def _start_catch_up(self, leg: _LateLeg, trade: TradeRecord, pos: BrokerPosition) -> asyncio.Task[Any]:
        """Start :meth:`_late_leg_catch_up` (called by _book_late_leg with the trade lock held). It counts as a running
        order flow: shutdown waits for it."""
        task = asyncio.ensure_future(self._late_leg_catch_up(leg, trade.id, pos))
        task.set_name(f"late-catch-up-{trade.id}-{pos.broker}")
        self._critical.add(task)
        task.add_done_callback(self._critical_done)
        task.add_done_callback(self._orphan_done)
        return task

    async def _late_leg_catch_up(
        self, leg: _LateLeg, trade_id: int, pos: BrokerPosition
    ) -> tuple[list[str], str | None]:
        """The trade's changes made while ``leg``'s open was unanswered (``leg.missed_plans``, oldest first) are owed to
        the position it brought (MANAGE_WANTED) and applied now through :meth:`_apply_owed`; what does not work now
        stays owed (the bot applies it later). Runs under the lock that position is written under - its position lock
        for an optional broker, else the trade lock - and asks for it at once, so an instruction that comes later is
        applied after these (newest last). Returns (what was done as HTML texts, why the rest could not be done or
        None)."""
        name = pos.broker
        if self._own_lock_leg(pos):
            async with self.monitor.position_turn(trade_id, name):
                return await self._catch_up_now(leg, trade_id, name)
        async with self.trade_lock(trade_id):
            return await self._catch_up_now(leg, trade_id, name)

    async def _catch_up_now(self, leg: _LateLeg, trade_id: int, name: str) -> tuple[list[str], str | None]:
        trade = await self.db.get_trade(trade_id)
        cur = next((p for p in await self.db.broker_positions(trade_id) if p.broker == name), None)
        if trade is None or cur is None or cur.status not in ACTIVE_POSITION or trade.status not in ACTIVE_TRADE:
            return [], None
        wish = dict(manage_wanted(cur) or {})
        skipped: list[str] = []
        for plan in leg.missed_plans:
            if self._keepable(plan, cur):
                self._owe(trade, cur, plan, wish)
            else:       # (a partial close of an entry that has not filled: skipped, as it would be now)
                skipped.append(esc(f"{plan.summary_tr or plan.action.value} (giriş dolmadı, uygulanmadı)"))
        if not any(k in wish for k in _OWED_PARTS):
            return skipped, None
        now = self._now()
        wish.setdefault("since", now.isoformat())
        wish["attempts"] = int(wish.get("attempts") or 0)
        wish["next_at"] = now.isoformat()
        owed = cur.model_copy(deep=True)
        owed.data[MANAGE_WANTED] = wish
        await self.db.save_broker_position(trade_id, owed)      # (stored first: if what follows fails, it is retried)
        try:
            _new, done, problem = await self._apply_owed(trade, owed)
        except Exception as exc:
            logger.exception("Changes owed to the late %s position of trade #%s could not be applied", name, trade_id)
            return skipped, f"beklenmeyen hata: {esc(exc)}"
        return [*done, *skipped], problem

    def _catch_up_lines(self, name: str, task: asyncio.Task[Any]) -> tuple[list[str], bool]:
        """(lines for the owner, did a change fail) from a finished :meth:`_late_leg_catch_up`."""
        if task.cancelled():
            done, problem = [], "işlem yarıda kesildi"
        elif task.exception() is not None:
            done, problem = [], f"beklenmeyen hata: {esc(task.exception())}"
        else:
            done, problem = task.result()
        lines: list[str] = []
        if done:
            lines.append("• Bu emir yanıt beklerken işlemde yapılan değişiklikler bu pozisyona şimdi uygulandı: "
                         + "; ".join(done))
        if problem is not None:
            # (whatever the reason - no answer, a refusal, a level the price does not allow yet - the bot tries again
            # after its next venue reads of this position: Engine._owed_tick)
            lines.append("• ⚠️ Bu emir yanıt beklerken işlemde yapılan değişiklikler bu pozisyona şimdi uygulanamadı "
                         f"({problem}). Bot sonraki kontrollerde {esc(name)} hesabında yeniden deneyecek ve "
                         "uygulayınca haber verecek.")
        return lines, problem is not None

    async def _with_catch_up(self, leg: _LateLeg, text: str, severity: Severity) -> tuple[str, Severity]:
        """The late leg's notice with what its catch-up did, when that is done within OPTIONAL_LEG_GRACE_SEC (no lock
        is held here); otherwise the notice says the changes are being applied and the result follows on its own."""
        task = leg.catch_up
        assert task is not None
        finished, _pending = await asyncio.wait({task}, timeout=OPTIONAL_LEG_GRACE_SEC)
        if task in finished:
            lines, failed = self._catch_up_lines(leg.broker, task)
            if failed and severity is not Severity.ERROR:
                severity = Severity.WARNING
            return "\n".join([text, *lines]), severity

        def told_later(t: asyncio.Task[Any], leg: _LateLeg = leg) -> None:
            lines, failed = self._catch_up_lines(leg.broker, t)
            if lines:
                self._spawn(self._notify(f"<b>{esc(leg.label)}</b> — {esc(leg.broker)}:\n" + "\n".join(lines),
                                         Severity.WARNING if failed else Severity.INFO), "late-catch-up-notice")
        task.add_done_callback(told_later)
        return (text + "\n• Bu emir yanıt beklerken işlemde yapılan değişiklikler bu pozisyona şimdi uygulanıyor; "
                "sonuç ayrıca bildirilecek."), severity

    async def _optional_skip_notice(self, plan: TradePlan, *, routed: list[Broker] | None = None,
                                    skip: Collection[str] = ()) -> None:
        """Once per signal: tell the owner which brokers of the route are not connected and therefore skip this
        trade (optional ones: a short notice; the others: an error). The trade is never queued for them; the
        other brokers are not affected. ``routed``: the connected brokers the open flow sends the trade to (the
        snapshot the caller took; default: as connected now) - a broker in it is never told as skipped; neither is
        one in ``skip`` (it took the signal earlier, without waiting for the owner)."""
        connected = {b.name for b in (routed if routed is not None else self.brokers)} | set(skip)
        names = [n for n in (plan.broker_names or list(self.optional_down))
                 if n in self.optional_down and n not in connected and not self._left_out_name(n, plan)]
        for name in names:
            await self._notify(
                f"ℹ️ {esc(name)} bağlı değil, bu işlem atlandı ({esc(plan.base_asset)} {plan.side.value.upper()}).",
                Severity.WARNING,
            )
        # A broker of the route that is NOT optional and could not be created or connected at startup: the
        # route's other brokers take the trade, and the owner is told that this one did not. One that could not
        # connect is retried in the background; one that could not even be created stays down until a restart.
        for name in plan.broker_names or list(self.failed_brokers):
            if name in self.failed_brokers and name not in self.optional_down and name not in connected:
                outlook = ("Arka planda yeniden bağlanmaya çalışılıyor; bağlanınca haber verilecek."
                           if name in self._retrying else "Bu hesap, bot yeniden başlatılana kadar bağlanmaz.")
                await self._notify(
                    f"🚨 {esc(name)} bağlı değil; bu işlem {esc(name)} hesabında AÇILMADI "
                    f"({esc(plan.base_asset)} {plan.side.value.upper()}). {outlook}",
                    Severity.ERROR,
                )

    async def _no_route_broker(self, trade: TradeRecord) -> str:
        """None of the route's brokers is connected: never trade the signal elsewhere. The trade is kept as
        FAILED (later "Stop" / "kapattık" replies to it are then ignored, not asked)."""
        plan = trade.plan
        if all(n in self.optional_down for n in plan.broker_names):
            # Only optional brokers are on this route and they are down: a short notice, not an alarm.
            await self.db.update_trade(trade.id, status=TradeStatus.FAILED, note="isteğe bağlı broker bağlı değil")
            text = (f"ℹ️ {esc(', '.join(plan.broker_names))} bağlı değil, bu işlem atlandı "
                    f"(#{trade.id} {esc(plan.base_asset)} {plan.side.value.upper()}).")
            await self._notify(text, Severity.WARNING)
            await self._log("open_skipped_optional_down", {"trade_id": trade.id, "route": plan.route,
                                                           "brokers": list(plan.broker_names)})
            return text
        names = ", ".join(esc(n) for n in plan.broker_names)
        why = "; ".join(f"{esc(n)}: {esc(self.failed_brokers[n])}" for n in plan.broker_names if n in self.failed_brokers)
        await self.db.update_trade(trade.id, status=TradeStatus.FAILED, note="konunun brokerı bağlı değil")
        text = (
            f"🚨 <b>#{trade.id} {esc(plan.base_asset)} {plan.side.value.upper()} açılamadı</b>: "
            f"'{esc(plan.route or '?')}' konusunun brokerı ({names}) bağlı değil. Sinyal başka bir hesapta "
            "AÇILMADI." + (f"\nBağlantı hatası: <code>{why}</code>" if why else "")
            + ("\nBağlanamayan hesaba arka planda yeniden bağlanmaya çalışılıyor; bağlanınca haber verilecek."
               if any(n in self._retrying for n in plan.broker_names) else "")
            + f"\n{esc(plan.summary_tr)}"
        )
        await self._notify(text, Severity.ERROR)
        await self._log("open_no_route_broker", {"trade_id": trade.id, "route": plan.route,
                                                 "brokers": list(plan.broker_names)})
        return text

    async def _compute_price_offset(
        self, broker: Broker, plan: TradePlan, quote: Quote, mult: float, *, ref_price: float | None = None,
        ref_broker: str | None = None, raw_symbol: str | None = None,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """(offset, problem). Offset brokers only (``reference_exchange`` set, crypto plan: see
        :func:`is_crypto_plan`): compares the broker's mid with the reference exchange's mid (scaled like the
        signal) and returns the shift to apply. ``ref_broker``: a waiting forex / CFD entry of ``reference_broker``
        fires - the reference is that account's mid (``ref_price`` when the caller just read it, else read now,
        next to this broker's own quote).
        Fails closed: unavailable reference or a too big difference -> a problem text and no offset. (The texts for
        ``ref_broker`` never name that account: the friend may be told them.)"""
        cfg = broker.config
        if ref_broker and ref_broker == broker.name:
            return None, None       # entry_trigger own_touch: this account's own price, the levels as they are
        if ref_broker:
            ref_id = ""
            ref = ref_price if ref_price is not None else await self._reference_broker_mid(ref_broker, plan, raw_symbol)
        else:
            ref_id = getattr(cfg, "reference_exchange", None)
            if not ref_id or not is_crypto_plan(plan, self._plan_kind(plan)):
                return None, None
            ref = ref_price     # a virtual trigger passes the fresh reading it just triggered on
            if ref is None:
                ref = await self._reference_mid(ref_id, plan.base_asset)
        broker_mid = (quote.bid + quote.ask) / 2.0
        if ref is None or not (math.isfinite(ref) and ref > 0) or not (math.isfinite(broker_mid) and broker_mid > 0):
            if ref_broker:
                return None, ("referans hesabın fiyatı alınamadı; fiyat farkı hesaplanamadığı için işlem güvenlik "
                              "gereği açılmadı")
            return None, (f"referans fiyat ({esc(ref_id)}) alınamadı; fiyat farkı hesaplanamadığı için "
                          "işlem güvenlik gereği açılmadı")
        ref_mid = float(ref) * mult
        diff_pct = abs(broker_mid - ref_mid) / ref_mid * 100.0
        max_pct = float(getattr(cfg, "max_offset_pct", 1.0))
        if diff_pct > max_pct:
            source = "referans hesabın fiyatı" if ref_broker else f"{esc(ref_id)} fiyatı"
            return None, (f"broker fiyatı ({fmt_price(broker_mid)}) ile {source} ({fmt_price(ref_mid)}) "
                          f"arasındaki fark {fmt.fmt_pct(diff_pct)} (sınır {fmt.fmt_pct(max_pct)}); "
                          "yanlış sembol veya eski fiyat olabilir, işlem açılmadı")
        if getattr(cfg, "offset_mode", "additive") == "ratio":
            return {"mode": "ratio", "value": broker_mid / ref_mid}, None
        return {"mode": "additive", "value": broker_mid - ref_mid}, None

    async def _reference_broker_quote(self, name: str, plan: TradePlan, raw_symbol: str | None, *,
                                      cache: tuple[int, str] | None = None) -> Quote | None:
        """The live quote of the plan's instrument on the account ``name`` (a ``reference_broker``: the owner's own
        account, read only - nothing is ever sent to it from here), in the signal's scale. None when the account is
        not connected, does not list the instrument, gives no valid price or fails (the caller then fails closed /
        waits). A MetaTrader adapter answers it from its own worker thread (the event loop is not held).
        ``cache``: a waiting entry that looks again and again: the instrument is resolved once and kept."""
        ref = self._broker(name)
        if ref is None:
            return None
        try:
            sym = self._ref_symbols.get(cache) if cache is not None else None
            if sym is None:
                sym = await ref.resolve_symbol(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol)
                if sym is None:
                    return None
                if cache is not None:
                    self._ref_symbols[cache] = sym
            quote = await ref.get_quote(sym)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("%s: the reference price read was cancelled without a cancel request", name)
            return None
        except BrokerError as exc:      # (expected now and then - not connected, market closed: no traceback)
            if cache is not None:
                self._ref_symbols.pop(cache, None)
            logger.warning("%s: the reference price of %s could not be read: %s", name, plan.base_asset, exc)
            return None
        except Exception:
            if cache is not None:
                self._ref_symbols.pop(cache, None)
            logger.exception("%s: the reference price of %s could not be read", name, plan.base_asset)
            return None
        mid = (quote.bid + quote.ask) / 2.0
        if not (quote.bid > 0 and quote.ask > 0 and math.isfinite(mid)):
            return None
        m = price_multiplier(sym.extra)
        return Quote(bid=quote.bid / m, ask=quote.ask / m, last=mid / m)

    async def _reference_broker_mid(self, name: str, plan: TradePlan, raw_symbol: str | None) -> float | None:
        """Mid price of the plan's instrument on the account ``name`` (a ``reference_broker``), in the signal's scale
        (see :meth:`_reference_broker_quote`)."""
        quote = await self._reference_broker_quote(name, plan, raw_symbol)
        return None if quote is None else (quote.bid + quote.ask) / 2.0

    async def _open_on_broker(
        self, broker: Broker, plan: TradePlan, trade: TradeRecord, raw_symbol: str | None,
        *, virtual: BrokerPosition | None = None, ref_price: float | None = None,
        flow: _OpenFlow | None = None, mute_errors: bool = False, size_stop: float | None = None,
    ) -> BrokerOutcome:
        """``virtual``: the waiting virtual entry that just triggered (open it as a MARKET order with its stored
        stop / take-profits, the offset measured now from ``ref_price``; for an entry that waits for a
        ``reference_broker``, from that account's mid: ``ref_price`` when the caller just read it, else read here).
        ``size_stop``: another stop (signal scale) the size may be computed from: the farther of it and the plan's
        stop from the entry (a catch-up open with the trade's current stop after the trader moved it: never larger
        than the size of the signal's own stop). The order carries the plan's stop.
        ``flow``: the open flow this leg belongs to (None: the caller holds the trade lock, e.g. the monitor
        for a virtual entry). ``mute_errors``: do not send the error notice here (the caller reports or retries).

        Always ends in a BrokerOutcome: a BrokerError, any other exception and a CancelledError that nobody
        asked for (:func:`stray_cancel`) are this broker's error outcome; only a real cancellation of the
        running task propagates. ``outcome.sent`` tells whether an order request had gone out by then.
        A "skipped" outcome (a rule left this account out: daily loss limit, price checks...) is NOT sent to the
        owner here: its text is always in the caller's report (the open report, a late leg's notice, the end of a
        virtual entry), one message for it."""
        name = broker.name
        risk = self._plan_risk(plan)
        sent = False                # an order request went to the broker: it may exist there whatever came back
        try:
            sym = await broker.resolve_symbol(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol)
            if sym is None:
                # Named by its instrument: the pair for currencies and metals (EURJPY: its base EUR may well trade
                # there as EURUSD), the coin for crypto.
                return BrokerOutcome(name, "unsupported",
                                     f"{esc(name)}: {esc(instrument_label(plan))} bu hesapta işlem görmüyor")
            conflict = await self._hedge_conflict(broker, plan, trade, sym.broker_symbol)
            if conflict:
                return BrokerOutcome(name, "skipped", f"{esc(name)}: {conflict}", benign=True)
            kind = self._plan_kind(plan)
            if virtual is None and own_touch_wanted(broker, plan):
                # (never a broker limit on this account: it waits for its own price to reach the entry)
                return await self._register_virtual(broker, plan, trade, sym, raw_symbol, flow, ref_broker=name)
            if virtual is None and virtual_entry_wanted(broker, plan, kind):
                return await self._register_virtual(broker, plan, trade, sym, raw_symbol, flow)
            if virtual is None and broker_virtual_wanted(broker, plan, kind):
                # (never a broker limit on this account: it waits for the reference account's fill or price)
                return await self._register_virtual(broker, plan, trade, sym, raw_symbol, flow,
                                                    ref_broker=str(broker.config.reference_broker))
            entry_type = EntryType.MARKET if virtual is not None else plan.entry_type
            if getattr(broker.config, "fast_entry", False):
                # read the quote at the same time as the balance; get_quote below then reuses it (2 s cache)
                quote_task = asyncio.ensure_future(broker.get_quote(sym))
                try:
                    equity = await broker.get_equity()
                finally:
                    try:
                        await quote_task
                    except Exception:   # read again below, where an error is reported as before
                        pass
            else:
                equity = await broker.get_equity()
            ccy = self._currency.get(name, "")
            loss_limit = getattr(broker.config, "daily_loss_limit_pct", None)
            if loss_limit is None:
                loss_limit = risk.daily_loss_limit_pct
            if loss_limit > 0:
                start = guards.start_of_day(self._now(), self.config.timezone)
                realized = await self.db.realized_pnl_since(name, start)
                if guards.daily_loss_exceeded(realized, equity, loss_limit):
                    text = (f"{esc(name)}: günlük zarar sınırı ({fmt.fmt_pct(loss_limit)}) aşıldı "
                            f"(bugün {_money(realized)} {esc(ccy)}); yeni işlem açılmadı")
                    return BrokerOutcome(name, "skipped", text)
                if (getattr(broker.config, "daily_loss_include_open_risk", False)
                        and math.isfinite(equity) and equity > 0):
                    # Prop accounts: what is still at risk counts too. Realized loss of the day + the loss of this
                    # broker's open and pending positions at their current stops + this trade's own risk must
                    # stay within the limit (guards.position_open_risk says what "at risk" covers).
                    at_risk = guards.open_risk(p for tid, p in await self.db.active_broker_positions()
                                               if p.broker == name and tid != trade.id)
                    # (lot_rounding "nearest" / "up" may round the size UP: the most that may then be at the stop
                    # is what is counted before the size is known, see max_rounded_risk)
                    wanted = max_rounded_risk(broker, broker_risk_amount(broker, equity, plan))
                    if guards.daily_loss_would_exceed(realized, at_risk, wanted, equity, loss_limit):
                        total = guards.daily_loss_with_open_risk(realized, at_risk, wanted)
                        limit_text, total_text, excess_text = _over_limit_figures(equity * loss_limit / 100.0, total)
                        text = (
                            f"{esc(name)}: günlük zarar sınırı ({fmt.fmt_pct(loss_limit)} = "
                            f"{limit_text} {esc(ccy)}) aşılırdı: bugün gerçekleşen zarar "
                            f"{_money(max(0.0, -realized))} + açık ve bekleyen pozisyonların stoptaki riski "
                            f"{_money(at_risk)} + bu işlemin riski {_money(wanted)} = {total_text} {esc(ccy)}, "
                            f"yani sınırı {excess_text} {esc(ccy)} aşardı; yeni işlem açılmadı")
                        await self._log("open_skipped_open_risk", {
                            "trade_id": trade.id, "broker": name, "realized": realized, "open_risk": at_risk,
                            "new_risk": wanted, "equity": equity, "limit_pct": loss_limit})
                        return BrokerOutcome(name, "skipped", text)
            if not (math.isfinite(equity) and equity > 0):
                raise BrokerError(f"hesap değeri okunamadı veya sıfır ({equity})")
            quote = await broker.get_quote(sym)
            if not (quote.bid > 0 and quote.ask > 0):
                raise BrokerError(f"geçersiz fiyat (alış {quote.bid}, satış {quote.ask})")
            # Signal prices -> this venue's price scale (e.g. PEPE -> 1000PEPE contracts).
            mult = price_multiplier(sym.extra)
            stop = plan.stop_loss * mult
            tps = scaled_take_profits(plan.take_profits, mult)
            if virtual is not None:     # levels as moved by the trader while the entry was waiting
                stop = virtual.stop_loss if virtual.stop_loss is not None else stop
                tps = [TakeProfit(price=tp.price, close_fraction=tp.close_fraction) for tp in virtual.take_profits]
            signal_entry = plan.entry_price * mult if plan.entry_price else None
            ref_broker = (str((virtual.data or {}).get("reference_broker") or "") or None
                          if virtual is not None else None)
            offset, offset_problem = await self._compute_price_offset(
                broker, plan, quote, mult, ref_price=ref_price, ref_broker=ref_broker, raw_symbol=raw_symbol)
            if offset_problem:
                text = f"{esc(name)}: {offset_problem}"
                return BrokerOutcome(name, "skipped", text)
            if offset:
                stop = shift_price(stop, offset)
                tps = shifted_take_profits(tps, offset)
                signal_entry = shift_price(signal_entry, offset) if signal_entry else None
                if stop <= 0 or any(tp.price <= 0 for tp in tps) or (signal_entry is not None and signal_entry <= 0):
                    text = f"{esc(name)}: kaydırılmış seviyeler geçersiz; bu hesapta işlem açılmadı"
                    return BrokerOutcome(name, "skipped", text)
            tp1 = tps[0].price if tps else None
            if entry_type is EntryType.MARKET:
                problem = _price_problem(plan.side, quote, stop, tp1)
                entry = quote.entry_price_for(plan.side)
                drift = _distance_pct(entry, signal_entry) if signal_entry else 0.0
                if problem is None and drift > risk.max_entry_distance_pct:
                    problem = (f"anlık fiyat ({fmt_price(entry)}) sinyal girişinden ({fmt_price(signal_entry)}) "
                               f"{fmt.fmt_pct(drift)} uzak")
            else:
                problem = _price_problem(plan.side, quote, stop, None)
                entry = float(signal_entry or 0.0)
                if problem is None and entry > 0:
                    # A limit that is already marketable is opened at the market by MT5 brokers: only within
                    # max_entry_distance_pct (beyond it the price was probably misread).
                    live = quote.entry_price_for(plan.side)
                    marketable = live <= entry if plan.side is Side.LONG else live >= entry
                    drift = _distance_pct(live, entry)
                    if marketable and drift > risk.max_entry_distance_pct:
                        problem = (f"anlık fiyat ({fmt_price(live)}) limit girişten ({fmt_price(entry)}) "
                                   f"{fmt.fmt_pct(drift)} uzak")
            if problem:
                text = f"{esc(name)}: {esc(problem)}; bu hesapta işlem açılmadı"
                return BrokerOutcome(name, "skipped", text)

            amount = broker_risk_amount(broker, equity, plan)
            sizing_stop = stop
            if size_stop is not None:
                other = shift_price(size_stop * mult, offset)
                if other > 0 and abs(entry - other) > abs(entry - stop):
                    sizing_stop = other
            sizing_entry, size_capped = entry, False
            if entry_type is EntryType.MARKET:
                # A live price close to the stop would multiply the size: capped by the signal's own stop distance.
                sizing_entry, size_capped = market_sizing_entry(
                    plan.side, entry, sizing_stop, signal_entry,
                    getattr(risk, "max_size_multiple", DEFAULT_MAX_SIZE_MULTIPLE))
            size = await broker.size_position(sym, plan.side, sizing_entry, sizing_stop, amount)
            signal_sized: str | None = None
            if (entry_type is EntryType.MARKET and not size_capped and signal_entry
                    and getattr(broker.config, "size_from_signal_entry", False)):
                size, signal_sized = await self._signal_entry_size(
                    broker, sym, plan.side, size, signal_entry, sizing_entry, sizing_stop, amount, trade_id=trade.id)
            his_stop = shift_price((size_stop if size_stop is not None else plan.stop_loss) * mult, offset)
            fixed = fixed_r_basis(broker.config, plan.side, entry, size, sizing_entry, sizing_stop, signal_entry,
                                  his_stop)
            if fixed is not None:
                tps = fixed_r_targets(tps, fixed)
            req = OpenRequest(
                plan=plan,
                symbol=sym,
                quantity=size.quantity,
                entry_type=entry_type,
                entry_price=signal_entry if entry_type is EntryType.LIMIT else None,
                stop_loss=stop,
                take_profits=tps,
                leverage=size.leverage,
                client_tag=f"ct{plan.plan_id}",
            )
            await self._log("order_send", {"trade_id": trade.id, "broker": name, "symbol": sym.broker_symbol,
                                           "quantity": size.quantity, "risk_amount": size.risk_amount,
                                           "entry_ref": entry, "leverage": size.leverage,
                                           **({"sizing_entry": sizing_entry} if size_capped else {})})
            sent = True
            pos = await broker.open_position(req)
            pos.risk_amount = size.risk_amount
            # (for the closing headline's result in R only, see monitor.INITIAL_RISK; sizing_stop: the stop the size
            # was computed from - for a catch-up open the signal's own, farther one)
            initial = initial_risk_basis(size, sym.contract_size, sym.quote_asset, ccy, entry, sizing_entry,
                                         sizing_stop)
            # (not for a capped size: its real risk shrinks towards zero as the live price nears the stop, and a
            # result divided by it would read as a wild R; such a position's R is unknown)
            if initial is not None and isinstance(pos.data, dict) and not size_capped:
                pos.data[INITIAL_RISK] = initial
            pos.data.setdefault("price_multiplier", mult)
            if offset:
                pos.data["price_offset"] = offset
            if fixed is not None:
                pos.data[FIXED_TP] = fixed
            if getattr(broker.config, "daily_loss_include_open_risk", False):
                # What risk_amount was sized for (guards.position_open_risk scales it to the current stop). "loss":
                # what that size really loses there when it is MORE than the target (a size raised to the minimum
                # lot, risk.allow_min_qty_round_up); otherwise the target stands (rounding down is not credited).
                basis: dict[str, float] = {"entry": sizing_entry, "stop": sizing_stop, "quantity": size.quantity}
                if math.isfinite(size.est_loss_at_sl) and size.est_loss_at_sl > size.risk_amount:
                    basis["loss"] = size.est_loss_at_sl
                pos.data.setdefault("risk_basis", basis)
            if virtual is not None:
                pos.data["virtual_fired"] = {
                    "trigger_price": virtual.data.get("trigger_price"), "ref_price": ref_price,
                    "at": self._now().isoformat(),
                    **({"reference_broker": ref_broker} if ref_broker else {}),
                }
            await self._save_leg_position(trade.id, pos, flow)
            if pos.status is PositionStatus.FAILED:
                text = f"{esc(name)}: <code>{esc(pos.error or 'işlem açılamadı')}</code>"
                await self._notify(text, Severity.ERROR)
                self.monitor.note_alerted(trade.id, pos)
                return BrokerOutcome(name, "error", text, pos, sent=True)
            fill = f", giriş ~{fmt_price(pos.avg_entry_price)}" if pos.avg_entry_price else ""
            text = (f"{esc(name)}: {_qty(pos.quantity)} {esc(sym.broker_symbol)} "
                    f"({pos_status_text(pos)}), risk {_money(size.risk_amount)} {esc(ccy)}"
                    f"{fill}")
            if offset:
                text += f" ({offset_text(offset)})"
            if signal_sized:
                text += f"; {esc(signal_sized)}"
            shown = fixed_r_on(pos, fixed) if fixed is not None else None
            if fixed is not None:
                text += (f"; TP {fmt.fmt_number(fixed['r'])}R (+{_money(fixed['r'] * fixed['money'])} {esc(ccy)}): "
                         f"{fmt_price(shown if shown is not None else fixed_r_price(fixed))}")
            warnings = [*size.warnings, *(str(w) for w in pos.data.get("warnings") or [])]
            if size_capped:
                # (what the quantity really sent loses - rounded to the broker's step, its fees counted as the sizing
                # counts them - not the unrounded size: the figure a manual broker's instruction shows for it)
                real = capped_real_risk(size, sym.contract_size, sym.quote_asset, ccy, entry, sizing_entry,
                                        sizing_stop)
                warnings.insert(0, size_cap_warning(size.risk_amount, entry, sizing_entry, sizing_stop, ccy,
                                                    real=real))
            if sizing_stop != stop:
                warnings.append("miktar sinyalin ilk stopuna göre hesaplandı (stop sonradan girişe yaklaştırılmış); "
                                "şimdiki stopta risk bundan düşük")
            if warnings:
                text += " ⚠️ " + esc("; ".join(warnings))
            # Larger than the size of the signal's own stop distance, but limited: by the engine (not when the
            # multiple is 1, where the planned size simply stands) or by the adapter. Always told to the owner.
            capped = bool(pos.data.get("size_capped")) or (
                size_capped and signal_entry is not None
                and abs(sizing_entry - sizing_stop) < abs(signal_entry - sizing_stop) * (1.0 - 1e-9))
            if await self._report_position_problem(trade, pos, None):
                text += f" 🚨 <code>{esc(pos.error or protection_problem(pos) or '')}</code>"
                return BrokerOutcome(name, "partial", text, pos, sent=True, size_capped=capped)
            return BrokerOutcome(name, "ok", text, pos, sent=True, size_capped=capped)
        except BrokerError as exc:
            text = f"{esc(name)}: <code>{esc(exc)}</code>"
            if not mute_errors:
                await self._notify(text, Severity.ERROR)
            # (the order went out and its answer was lost: whether it exists there is unknown, see outcome_unknown)
            unknown = sent and outcome_unknown(exc)
            # (refused by the adapter before it sent anything: not connected / link known down)
            unavailable = isinstance(exc, BrokerUnavailableError) and not outcome_unknown(exc)
            return BrokerOutcome(name, "error", text, sent=sent, unknown=unknown, unavailable=unavailable)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise           # this task itself is being cancelled
            # Nobody cancelled this task: a call into the broker's library was cancelled from the inside (e.g.
            # MetaApi while its account is disconnected). A failure of this broker only, never of the flow.
            logger.error("%s: a broker call was cancelled without a cancel request while opening %s "
                         "(order request sent: %s)", name, plan.base_asset, sent)
            text = f"{esc(name)}: {_CANCELLED_AFTER_ORDER if sent else _CANCELLED_BEFORE_ORDER}"
            if not mute_errors:
                await self._notify(text, Severity.ERROR)
            return BrokerOutcome(name, "error", text, sent=sent, unknown=sent)
        except Exception as exc:
            logger.exception("%s: unexpected error opening %s", name, plan.base_asset)
            text = f"{esc(name)}: beklenmeyen hata <code>{esc(exc)}</code>"
            if not mute_errors:
                await self._notify(text, Severity.ERROR)
            return BrokerOutcome(name, "error", text, sent=sent, unknown=sent)    # (after the order: it may exist)

    async def _signal_entry_size(
        self, broker: Broker, sym: Any, side: Side, live: SizingResult, signal_entry: float, live_entry: float,
        stop: float, amount: float, *, trade_id: int | None = None,
    ) -> tuple[SizingResult, str | None]:
        """``size_from_signal_entry`` (the friend's tickmill): a market order is sized like the trader sizes it - on
        the signal's own entry-to-stop distance (``signal_entry``, in this broker's scale and offset), rounded down
        like his lot - but never below ``live`` (today's size from the live entry: never under 1R at the stop), and
        never losing more at the stop, from the live entry the order really gets, than 1R + lot_rounding_max_over:
        beyond that the largest lot step within it (still never below ``live``). Returns (the size, the short Turkish
        note for the open line) - (``live``, None) when the signal's distance gives no more. Every decision is logged
        ("signal_entry_size")."""
        name = broker.name
        q_live = live.quantity
        step = float(getattr(sym, "qty_step", 0) or 0)
        record: dict[str, Any] = {"trade_id": trade_id, "broker": name, "signal_entry": signal_entry,
                                  "live_entry": live_entry, "stop": stop, "live_quantity": q_live}

        async def keep(why: str) -> tuple[SizingResult, str | None]:
            await self._log("signal_entry_size", {**record, "used": False, "why": why})
            return live, None

        if not (q_live > 0 and step > 0 and math.isfinite(live.est_loss_at_sl) and live.est_loss_at_sl > 0):
            return await keep("no live size")
        per_unit_live = live.est_loss_at_sl / q_live          # (the money lost per unit from the live entry)
        try:
            at_signal = await broker.size_position(sym, side, signal_entry, stop, amount)
        except Exception as exc:                              # (a sizing refusal of the signal's distance: today's)
            logger.info("%s: no size from the signal's entry (%s); the live entry's stands", name, exc)
            return await keep(f"signal sizing refused: {exc}")
        if not (at_signal.quantity > 0 and math.isfinite(at_signal.est_loss_at_sl) and at_signal.est_loss_at_sl > 0):
            return await keep("no signal size")
        per_unit_signal = at_signal.est_loss_at_sl / at_signal.quantity
        signal_lot = sizing.floor_to_step(amount / per_unit_signal, step)      # the trader's own lot for 1R
        over = getattr(broker.config, "lot_rounding_max_over", None)
        over = float(over) if isinstance(over, (int, float)) and math.isfinite(over) and over >= 0 \
            else sizing.DEFAULT_LOT_ROUNDING_MAX_OVER
        cap = amount + over
        wanted, capped = signal_lot, False
        if wanted * per_unit_live > cap * (1 + 1e-9):
            wanted, capped = sizing.floor_to_step(cap / per_unit_live, step), True   # the largest step within it
        record.update(signal_quantity=signal_lot, wanted=wanted, capped=capped)
        if wanted <= q_live * (1 + 1e-9):
            return await keep("not more than the live size")
        # Sized again by the adapter for that quantity (its own margin and limit checks apply to it). The target is
        # set half a step inside the broker's own rounding, so that a per-lot loss that moved a little since the
        # first call (a conversion rate read again) still lands on ``wanted``.
        rounding = str(getattr(broker.config, "lot_rounding", "down") or "down")
        raw = wanted - step / 2 if rounding == "up" else wanted if rounding == "nearest" else wanted + step / 2
        try:
            sized = await broker.size_position(sym, side, live_entry, stop, raw * per_unit_live)
        except Exception as exc:
            logger.warning("%s: the signal-entry size %s was refused (%s); the live entry's stands", name, wanted, exc)
            return await keep(f"refused: {exc}")
        if abs(sized.quantity - wanted) > step * 1e-6:
            logger.warning("%s: the signal-entry size came back as %s instead of %s; the live entry's stands", name,
                           sized.quantity, wanted)
            return await keep(f"came back as {sized.quantity}")
        loss = sized.est_loss_at_sl
        await self._log("signal_entry_size", {**record, "used": True, "quantity": wanted, "loss_at_stop": loss})
        result = sized.model_copy(update={"risk_amount": amount, "warnings": list(live.warnings)})
        if capped:
            return result, (f"lot sinyal girişine göre {_qty(signal_lot)} olurdu, 1R + {fmt.fmt_number(over)} "
                            f"sınırıyla {_qty(wanted)}; stopta kayıp ~{_money(loss)}")
        return result, f"lot sinyal girişine göre ({_qty(wanted)}); stopta kayıp ~{_money(loss)}"

    async def _save_leg_position(self, trade_id: int, pos: BrokerPosition, flow: _OpenFlow | None) -> None:
        """Store the position a leg just got from its broker (at once: a crash must never lose it). Every
        position write happens under the trade lock: the leg's flow (or the monitor, for a virtual entry)
        holds it; a late leg, whose flow has finished, takes it for the write."""
        if flow is not None and flow.released:
            async with self.trade_lock(trade_id):
                await self.db.save_broker_position(trade_id, pos)
        else:
            await self.db.save_broker_position(trade_id, pos)

    # ------------------------------------------------------------------ virtual (reference-touch) entries
    async def _register_virtual(
        self, broker: Broker, plan: TradePlan, trade: TradeRecord, sym: Any, raw_symbol: str | None,
        flow: _OpenFlow | None = None, *, ref_broker: str | None = None,
    ) -> BrokerOutcome:
        """``entry_trigger: reference_touch``: no order on the broker. A PENDING position carrying
        ``data["virtual_trigger"]`` is stored (it survives a restart); the monitor watches the reference price.
        ``ref_broker`` (``reference_broker``, a forex / CFD plan): the stored entry carries ``data["reference_broker"]``
        instead and waits for that account's waiting entry of the trade to fill, or - while that account has none -
        for that account's own price to reach the level (:meth:`_reference_broker_check`). Never a broker limit."""
        name = broker.name
        mult = price_multiplier(sym.extra)
        entry = float(plan.entry_price or 0.0) * mult
        hours = self._virtual_max_hours(float(getattr(broker.config, "virtual_trigger_max_hours", 48.0)))
        # "The price ran to the first target without touching the entry" cancels a waiting entry. That rule
        # counts from the start when the market price is between the entry and the first target right now (as
        # it always did). A pullback limit starts with the price BEYOND its first target (the target lies
        # between the entry and today's price): there, and when the price is not known now, the rule starts
        # to count once the reference price has been seen between the two (see _virtual_check). The price is
        # the one the signal was just judged with (no reference reading: the offset is measured at the touch).
        # (A ``reference_broker`` entry: the same rule on that account's price, see _reference_broker_check.)
        tp_armed = True
        if plan.take_profits:
            tp1 = plan.take_profits[0].price
            price = await self._plan_price_within(plan, raw_symbol, VIRTUAL_REGISTER_PRICE_TIMEOUT_SEC)
            if price is None or not (math.isfinite(price) and price > 0):
                tp_armed = False
            else:
                tp_armed = not (price >= tp1 if plan.side is Side.LONG else price <= tp1)
        if ref_broker:
            pos = BrokerPosition(
                broker=name, broker_symbol=sym.broker_symbol, side=plan.side, status=PositionStatus.PENDING,
                quantity=0.0, remaining_quantity=0.0,
                stop_loss=plan.stop_loss * mult, take_profits=scaled_take_profits(plan.take_profits, mult),
                dry_run=self.config.dry_run,
                data={
                    "virtual_trigger": True, "virtual_state": "waiting", "trigger_price": entry,
                    "reference_broker": ref_broker, "price_multiplier": mult, "raw_symbol": raw_symbol,
                    "virtual_created_at": self._now().isoformat(), "virtual_max_hours": hours,
                    "virtual_tp_armed": tp_armed,
                },
            )
            await self._save_leg_position(trade.id, pos, flow)
            # (the owner's texts only: this outcome has a position, so it is never forwarded to the friend)
            if ref_broker == name:
                text = (f"{esc(name)}: sanal tetik kuruldu (limit emir konmadı): {esc(name)} fiyatı "
                        f"{fmt_price(plan.entry_price)} seviyesine gelince piyasa emriyle açılacak (en çok "
                        f"{fmt.fmt_number(hours)} saat beklenir)")
            else:
                text = (f"{esc(name)}: sanal tetik kuruldu (limit emir konmadı): {esc(ref_broker)} hesabındaki giriş "
                        f"emri dolunca, orada emir yoksa {esc(ref_broker)} fiyatı {fmt_price(plan.entry_price)} "
                        f"seviyesine gelince {esc(name)}'da piyasa emriyle açılacak (en çok {fmt.fmt_number(hours)} "
                        "saat beklenir)")
            if not self.config.notifier.notify_on_execution:
                await self._notify(f"🧭 #{trade.id} {esc(plan.base_asset)} {plan.side.value.upper()}: {text}",
                                   Severity.INFO)
            await self._log("virtual_registered", {"trade_id": trade.id, "broker": name, "trigger": entry,
                                                    "reference_broker": ref_broker})
            return BrokerOutcome(name, "ok", text, pos)
        ref_id = str(broker.config.reference_exchange)
        pos = BrokerPosition(
            broker=name, broker_symbol=sym.broker_symbol, side=plan.side, status=PositionStatus.PENDING,
            quantity=0.0, remaining_quantity=0.0,
            stop_loss=plan.stop_loss * mult, take_profits=scaled_take_profits(plan.take_profits, mult),
            dry_run=self.config.dry_run,
            data={
                "virtual_trigger": True, "virtual_state": "waiting", "trigger_price": entry,
                "reference_exchange": ref_id, "price_multiplier": mult, "raw_symbol": raw_symbol,
                "virtual_created_at": self._now().isoformat(), "virtual_max_hours": hours,
                "virtual_tp_armed": tp_armed,
            },
        )
        await self._save_leg_position(trade.id, pos, flow)
        text = (f"{esc(name)}: sanal tetik kuruldu: {esc(ref_label(ref_id))} fiyatı {fmt_price(plan.entry_price)} "
                f"seviyesine değince {esc(name)}'da açılacak (en çok {fmt.fmt_number(hours)} saat beklenir)")
        if not self.config.notifier.notify_on_execution:
            await self._notify(f"🧭 #{trade.id} {esc(plan.base_asset)} {plan.side.value.upper()}: {text}", Severity.INFO)
        await self._log("virtual_registered", {"trade_id": trade.id, "broker": name, "trigger": entry,
                                                "reference": ref_id})
        return BrokerOutcome(name, "ok", text, pos)

    async def _virtual_end(
        self, trade: TradeRecord, pos: BrokerPosition, status: PositionStatus, why: str, text: str,
        severity: Severity = Severity.WARNING, *, unknown: bool = False,
    ) -> BrokerPosition:
        """Terminal state of a virtual entry (CANCELLED / FAILED): it can never trigger again. ``unknown``: its order
        went out and the answer was lost (it may be open at the broker: never told "açılamadı")."""
        new = pos.model_copy(deep=True)
        new.status = status
        if unknown:
            new.data[OPEN_UNKNOWN] = True
        new.data["virtual_state"] = "cancelled" if status is PositionStatus.CANCELLED else "failed"
        new.data["virtual_end"] = why
        if status is PositionStatus.FAILED:
            new.error = why
        await self.db.save_broker_position(trade.id, new)
        self._virtual_forget(trade.id, pos.broker)
        await self._log("virtual_ended", {"trade_id": trade.id, "broker": pos.broker, "status": status.value,
                                          "why": why})
        label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()}"
        await self._notify(f"🧭 {label} {esc(pos.broker)}: {text}", severity)
        return new

    def _virtual_max_hours(self, configured: float) -> float:
        """How long a virtual entry waits: its broker's virtual_trigger_max_hours, but never longer than an unfilled
        limit entry of the owner rests (risk.pending_entry_expiry_min; 0 = no such limit): it must not open the trade
        on its account alone after the owner's limits have expired."""
        minutes = self.config.risk.pending_entry_expiry_min
        return min(configured, minutes / 60.0) if minutes and minutes > 0 else configured

    def _virtual_forget(self, trade_id: int, broker: str) -> None:
        """Drop what is kept in memory about a virtual entry that has ended (fired, cancelled or failed)."""
        self._virtual_seen.pop((trade_id, broker), None)
        self._virtual_warned.pop((trade_id, broker), None)
        self._virtual_warned.pop((trade_id, f"{broker}:busy"), None)
        self._virtual_warned.pop((trade_id, f"{broker}:refprice"), None)
        self._virtual_warned.pop((trade_id, f"{broker}:refdown"), None)
        self._virtual_warned.pop((trade_id, f"{broker}:refhistory"), None)
        self._ref_symbols.pop((trade_id, broker), None)
        self._ref_retry_at.pop((trade_id, broker), None)
        self._ref_seen.pop((trade_id, broker), None)

    async def _virtual_tick(self, trade: TradeRecord, pos: BrokerPosition, now: datetime) -> BrokerPosition:
        """One look at a waiting virtual entry (monitor hook, trade lock held): expire / gap-cancel / trigger.
        Returns the (possibly new) position. A CancelledError that nobody asked for (a broker or exchange
        library, see :func:`stray_cancel`) never leaves this hook: the entry is looked at again next pass."""
        try:
            return await self._virtual_check(trade, pos, now)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("Virtual entry %s #%s: a call was cancelled without a cancel request; next pass",
                         pos.broker, trade.id)
            return pos

    async def _virtual_range(
        self, trade: TradeRecord, pos: BrokerPosition, ref_id: str, mult: float, px: float, now: datetime
    ) -> tuple[float, float, bool, list[tuple[int, float, float]]]:
        """(lowest, highest reference price since the previous look at this entry, in the entry's price scale;
        were the candles read?; the candles that count as (open ms, low, high) in that scale). The price is
        sampled only every couple of seconds, so a touch that reverses
        between two looks (a wick) and whatever happened while the reference was unreachable or the bot was
        down are taken from the reference exchange's 1-minute candles. Only minutes that began after the entry
        was registered count (the minute it was registered in also holds prices from before the signal).
        Without candles (not offered, or the request failed) the range is just the current price ``px``."""
        lo = hi = px
        counted: list[tuple[int, float, float]] = []
        fetch = getattr(self.reference_prices, "candles", None)
        if fetch is None:
            return lo, hi, True, counted
        try:
            created = utc(datetime.fromisoformat(str(pos.data.get("virtual_created_at"))))
        except (TypeError, ValueError):
            created = utc(trade.created_at)
        created_ms = int(created.timestamp() * 1000)
        seen = self._virtual_seen.get((trade.id, pos.broker)) or pos.data.get("virtual_seen_ms") or created_ms
        try:
            seen_ms = int(seen)
        except (TypeError, ValueError):
            seen_ms = created_ms
        first_minute = -(-created_ms // _MINUTE_MS) * _MINUTE_MS            # the first minute that began after it
        since = max(seen_ms // _MINUTE_MS * _MINUTE_MS, first_minute)
        now_ms = int(now.timestamp() * 1000)
        if since > now_ms:
            return lo, hi, True, counted
        try:
            rows = await fetch(ref_id, trade.plan.base_asset, since, now_ms)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            rows = None
        except Exception:
            logger.exception("Reference candles failed for %s on %s", trade.plan.base_asset, ref_id)
            rows = None
        if rows is None:
            return lo, hi, False, counted
        for open_ms, low, high in rows:
            if open_ms >= since and low > 0 and high > 0:
                counted.append((int(open_ms), float(low) * mult, float(high) * mult))
                lo, hi = min(lo, float(low) * mult), max(hi, float(high) * mult)
        return lo, hi, True, counted

    async def _virtual_seen_now(self, trade: TradeRecord, pos: BrokerPosition, now: datetime) -> BrokerPosition:
        """Everything up to ``now`` has been looked at for this entry. Kept in memory; written to the stored
        position at most once a minute (so that after a restart the time the bot was down is checked too)."""
        now_ms = int(now.timestamp() * 1000)
        self._virtual_seen[(trade.id, pos.broker)] = now_ms
        try:
            stored = int(pos.data.get("virtual_seen_ms") or 0)
        except (TypeError, ValueError):
            stored = 0
        if stored == 0:
            try:
                stored = int(utc(datetime.fromisoformat(str(pos.data.get("virtual_created_at")))).timestamp() * 1000)
            except (TypeError, ValueError):
                stored = int(utc(trade.created_at).timestamp() * 1000)
        if now_ms - stored < _MINUTE_MS:
            return pos
        new = pos.model_copy(deep=True)
        new.data["virtual_seen_ms"] = now_ms
        await self.db.save_broker_position(trade.id, new)
        return new

    async def _virtual_check(self, trade: TradeRecord, pos: BrokerPosition, now: datetime) -> BrokerPosition:
        d = pos.data
        key = (trade.id, pos.broker)
        label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()}"
        if d.get("virtual_state") == "firing":
            # Saved just before the order was sent and never resolved: the process died in between. The order
            # may or may not exist on the broker -> never send it again.
            return await self._virtual_end(
                trade, pos, PositionStatus.FAILED, "tetikleme yarıda kaldı (yeniden başlatma)",
                "tetikleme sırasında sistem durdu; emrin gönderilip gönderilmediği bilinmiyor, tekrar "
                "GÖNDERİLMEDİ. Brokerda elle kontrol edin.", Severity.ERROR)
        if self._left_out_name(pos.broker, trade.plan):
            # (a waiting entry an older version left on a crypto topic's gold / forex trade: this account takes such
            # signals from its fx topic only now - never opened from here)
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "altın / forex yalnızca Fx konusundan",
                "kripto konusundaki altın / forex sinyali bu hesapta artık açılmıyor (Fx konusundan alınır); bekleyen "
                "sanal giriş iptal edildi, bu hesapta işlem AÇILMADI.", Severity.INFO)
        try:
            created = utc(datetime.fromisoformat(str(d.get("virtual_created_at"))))
        except (TypeError, ValueError):
            created = utc(trade.created_at)
        # (an entry stored by an earlier version may carry a longer lifetime: the current limit applies to it too)
        max_hours = self._virtual_max_hours(float(d.get("virtual_max_hours") or 48.0))
        if now - created >= timedelta(hours=max_hours):
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "süre doldu",
                f"sanal tetik {fmt.fmt_number(max_hours)} saatte tetiklenmedi, iptal edildi.", Severity.INFO)
        # The trade is over on the other accounts: a filled position there has closed and none is left (the
        # trader's trade has been played out), or every entry there ended without a fill (expired, cancelled,
        # failed). This entry must not open the trade later on its account alone.
        rows = await self.db.broker_positions(trade.id)
        ref_name = str(d.get("reference_broker") or "")
        if ref_name:
            # (a leg of the reference account that never got onto that account - failed, nothing filled - is no leg:
            # it does not end the trade; the entry then waits for that account's price, see _reference_broker_check)
            rows = [p for p in rows if not reference_leg_never_placed(p, ref_name)]
        # (a leg of another account that never held the trade - its order refused, or a waiting entry of its own that
        # ended on its own rule without a fill - says nothing about the trade: it never ends this entry)
        real = [p for p in rows if p.broker != pos.broker and not is_virtual_pending(p) and not leg_never_held(p)]
        if real and not any(p.status in ACTIVE_POSITION for p in real):
            if any(p.status is PositionStatus.CLOSED for p in real):
                return await self._virtual_end(
                    trade, pos, PositionStatus.CANCELLED, "diğer hesaplarda işlem kapandı",
                    "işlemin diğer hesaplardaki pozisyonları kapandı; bekleyen sanal giriş iptal edildi, bu hesapta "
                    "işlem AÇILMADI.", Severity.INFO)
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "diğer hesaplardaki girişler dolmadı",
                "işlemin diğer hesaplardaki girişleri dolmadan sona erdi (süresi doldu, iptal edildi ya da "
                "açılamadı); bekleyen sanal giriş de iptal edildi, bu hesapta işlem AÇILMADI.", Severity.INFO)
        broker = self._broker(pos.broker)       # None: not connected right now (the levels are still watched)
        if d.get("reference_broker"):
            return await self._reference_broker_check(trade, pos, broker, label, rows)
        ref_id = str(d.get("reference_exchange") or "")
        if not ref_id:
            return pos
        ref = await self._reference_mid(ref_id, trade.plan.base_asset)
        if ref is None or not (math.isfinite(ref) and ref > 0):
            last = self._virtual_warned.get(key)
            if last is None or time.monotonic() - last >= VIRTUAL_NOTE_THROTTLE_SEC:
                self._virtual_warned[key] = time.monotonic()
                await self._notify(
                    f"⚠️ #{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} {esc(pos.broker)}: "
                    f"referans fiyat ({esc(ref_id)}) alınamıyor; sanal tetik beklemeye devam ediyor "
                    "(fiyat farkı ölçülemeden işlem AÇILMAZ).", Severity.WARNING)
            return pos          # not "seen": what happens meanwhile is read from the candles afterwards
        mult = price_multiplier(d)
        px = float(ref) * mult
        long = pos.side is Side.LONG
        trigger = float(d.get("trigger_price") or 0.0)
        stop = pos.stop_loss
        tp1 = pos.take_profits[0].price if pos.take_profits else None
        lo, hi, candles_read, candles = await self._virtual_range(trade, pos, ref_id, mult, px, now)
        worst = lo if long else hi                          # the extreme towards the stop (and the entry)
        gap = None
        if stop is not None and ((long and worst <= stop) or (not long and worst >= stop)):
            gap = (f"{esc(ref_label(ref_id))} fiyatı ({fmt_price(worst / mult)}) stop seviyesini "
                   f"({fmt_price(stop / mult)}) geçti")
        elif tp1 is not None:
            # "The price ran to the first target without touching the entry: the trade idea is played out."
            # That only counts once the price has been BETWEEN the entry and that target: a pullback limit
            # starts with the price beyond its first target (the target lies between the entry and today's
            # price) and has to come back through it first. ``virtual_tp_armed`` False (set when the entry is
            # registered and when its targets are moved): not seen between yet. Missing (an entry stored by
            # an earlier version): the rule counts, as it did there.
            # Candles: only minutes that began after ``virtual_tp_ms`` (the moment the rule was armed, or the
            # targets were moved) count for it; the minute of that moment also holds earlier prices.
            now_ms = int(now.timestamp() * 1000)
            try:
                tp_ms = int(d.get("virtual_tp_ms") or 0)
            except (TypeError, ValueError):
                tp_ms = 0
            tp_from = -(-tp_ms // _MINUTE_MS) * _MINUTE_MS
            lows = [px, *(low for open_ms, low, _high in candles if open_ms >= tp_from)]
            highs = [px, *(high for open_ms, _low, high in candles if open_ms >= tp_from)]
            # the extreme towards the entry / towards the targets, for this rule
            back, ahead = (min(lows), max(highs)) if long else (max(highs), min(lows))
            reached: float | None = None
            if d.get("virtual_tp_armed", True) is False:
                if (long and back < tp1) or (not long and back > tp1):
                    # Seen between the entry and the target: from now on the rule counts. In this very look
                    # only the price right now can have gone back to the target AFTER that.
                    armed = pos.model_copy(deep=True)
                    armed.data["virtual_tp_armed"] = True
                    armed.data["virtual_tp_ms"] = now_ms
                    await self.db.save_broker_position(trade.id, armed)
                    pos, d = armed, armed.data
                    reached = px
            else:
                reached = ahead
            if reached is not None and ((long and reached >= tp1) or (not long and reached <= tp1)):
                gap = (f"{esc(ref_label(ref_id))} fiyatı ({fmt_price(reached / mult)}) ilk hedefi "
                       f"({fmt_price(tp1 / mult)}) geçti")
        if gap:
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "fiyat stop/hedefi geçti",
                f"sanal tetik iptal edildi: {gap}; giriş tetiklenmeden fiyat uzaklaştı, işlem AÇILMADI.")
        at_level = trigger > 0 and ((long and px <= trigger) or (not long and px >= trigger))
        wicked = trigger > 0 and not at_level and ((long and worst <= trigger) or (not long and worst >= trigger))
        if not (at_level or wicked):
            return await self._virtual_seen_now(trade, pos, now) if candles_read else pos
        if broker is None:
            # Touched while the account is not connected: nothing can be opened now. The touch stays "unseen",
            # so once the account is back the rule below decides (still near the level: open; else no chase).
            return pos
        if wicked:
            # Only the candle shows the touch; the price has turned back. Enter only if it is still as close to
            # the level as a market entry may be (the validator's tolerance); never chase it.
            risk = self._plan_risk(trade.plan)
            if not near_entry(px, trigger, stop, risk):
                if not d.get("virtual_missed"):
                    noted = pos.model_copy(deep=True)
                    noted.data["virtual_missed"] = {"at": now.isoformat(), "extreme": worst / mult, "price": px / mult}
                    await self.db.save_broker_position(trade.id, noted)
                    await self._log("virtual_missed", {"trade_id": trade.id, "broker": pos.broker,
                                                       "extreme": worst / mult, "price": px / mult})
                    await self._notify(
                        f"🧭 {label} {esc(pos.broker)}: tetik seviyesi görüldü ama fiyat uzaklaştı; "
                        f"{esc(pos.broker)}'da açılmadı. {esc(ref_label(ref_id))} fiyatı kısa süreliğine "
                        f"{fmt_price(worst / mult)} seviyesine geldi (tetik {fmt_price(trigger / mult)}), şimdi "
                        f"{fmt_price(px / mult)}. Fiyat seviyeye dönerse açılır; stop veya ilk hedef geçilirse "
                        "sanal giriş iptal edilir.", Severity.WARNING)
                    pos = noted
                return await self._virtual_seen_now(trade, pos, now) if candles_read else pos
        seen = (f"{esc(ref_label(ref_id))} fiyatı kısa süreliğine {fmt_price(worst / mult)} seviyesine geldi, şimdi "
                f"{fmt_price(px / mult)}" if wicked else f"{esc(ref_label(ref_id))} fiyatı {fmt_price(px / mult)}")
        at = f"{esc(ref_label(ref_id))} {fmt_price(px / mult)}"
        return await self._virtual_fire(trade, pos, broker, label, _Fire(
            mode="touch", what=f"tetik seviyesine gelindi ({at})", busy_what="tetik seviyesine gelindi",
            busy_tail="Yanıt geldiğinde fiyat hâlâ seviyedeyse açılır.", done=f"tetiklendi ({at})",
            seen=f"tetiklendi ({seen})", retry_tail="Fiyat seviyede kaldıkça sonraki kontrollerde en çok "
            f"{VIRTUAL_RETRY_MAX} kez daha denenecek.",
            head=f"sanal tetik tetiklendi ({seen}, seviye {fmt_price(trigger / mult)})",
            ref_price=float(ref), log={"ref_price": ref}))

    async def _reference_broker_check(
        self, trade: TradeRecord, pos: BrokerPosition, broker: Broker | None, label: str, rows: list[BrokerPosition]
    ) -> BrokerPosition:
        """A waiting forex / CFD entry of a ``reference_broker`` account (the three rules every waiting entry has -
        an interrupted fire, the expiry, the other accounts ended - have been applied, to ``rows``: the trade's
        positions as this look read them; the same reading decides here, so that a reference leg that has closed
        meanwhile is never taken for a fill the other rule did not see). Never a broker limit on this account:
          * the reference account's leg of the trade has filled -> MARKET here, levels shifted by the offset read now;
          * it has a waiting entry (its own limit order) -> this one waits for that order to fill;
          * it has no waiting entry in the trade (its owner's answer is awaited, a rule skipped it, it was refused, it
            ended unfilled while the trade goes on) -> the reference account's own live price (read only) decides:
            long: ask <= the entry, short: bid >= the entry -> MARKET here; no price readable (not connected, no such
            symbol there) -> it waits, the owner told (throttled); virtual_trigger_max_hours still ends it."""
        d = pos.data
        ref = str(d.get("reference_broker") or "")
        # (entry_trigger own_touch: the reference is this account itself - it has no other leg in the trade; its own
        # price decides)
        legs = [p for p in rows if p.broker == ref and ref != pos.broker]
        filled = any(reference_leg_filled(p) for p in legs)
        mult = price_multiplier(d)
        level_px = float(d.get("trigger_price") or 0.0) / mult           # the signal's scale
        level = fmt_price(level_px)
        if filled:
            if not any(p.status in ACTIVE_POSITION for p in legs):
                # That account's position of the trade has already ended (stopped out / closed) before this entry
                # was sent: the trade has played out there - never opened here afterwards on its own.
                return await self._virtual_end(
                    trade, pos, PositionStatus.CANCELLED, "referans hesaptaki pozisyon kapandı",
                    f"{esc(ref)} hesabındaki giriş dolmuş ama pozisyon bu arada kapanmış (stop / kapanış); bekleyen "
                    "sanal giriş iptal edildi, bu hesapta işlem AÇILMADI.", Severity.INFO)
            if broker is None:
                return pos          # not connected right now: decided again once it is back
            what = f"{esc(ref)} hesabındaki giriş doldu"
            return await self._virtual_fire(trade, pos, broker, label, _Fire(
                mode="reference", what=what, busy_what=what, busy_tail="Yanıt geldiğinde açılır.", done=what,
                seen=what, retry_tail=f"Sonraki kontrollerde en çok {VIRTUAL_RETRY_MAX} kez daha denenecek.",
                head=f"{what} (seviye {level}), piyasa emriyle açıldı", log={"reference_broker": ref}))
        if any(p.status in ACTIVE_POSITION for p in legs):
            # its own order waits: its fill decides (never also the price: one trigger)
            if self._broker(ref) is None:
                warn_key = (trade.id, f"{pos.broker}:refdown")
                last = self._virtual_warned.get(warn_key)
                if last is None or time.monotonic() - last >= VIRTUAL_NOTE_THROTTLE_SEC:
                    self._virtual_warned[warn_key] = time.monotonic()
                    await self._notify(
                        f"⚠️ {label} {esc(pos.broker)}: {esc(ref)} bağlı değil; {esc(ref)} hesabındaki bekleyen giriş "
                        f"emrinin dolup dolmadığı görülemiyor. {esc(pos.broker)} girişi beklemeye devam ediyor, limit "
                        "emir KONMAZ.", Severity.WARNING)
            return pos
        key = (trade.id, pos.broker)
        if time.monotonic() < self._ref_retry_at.get(key, 0.0):
            return pos              # (its last read failed: not tried again on every look)
        since = self._ref_seen.get(key) or d.get("ref_seen_msc")
        try:
            since_msc = int(since) if since is not None else None
            armed_msc = int(d["ref_armed_msc"]) if d.get("ref_armed_msc") is not None else None
            tp_from = int(d["ref_tp_msc"]) if d.get("ref_tp_msc") is not None else None
        except (TypeError, ValueError):
            since_msc = armed_msc = tp_from = None
        # (the first look: the watch starts at that account's latest tick - its server clock is never converted)
        seen = await self._reference_prices(ref, trade.plan, d.get("raw_symbol"), key, since_msc,
                                            armed_msc if since_msc is not None else None)
        if seen is None:
            self._ref_retry_at[key] = time.monotonic() + REFERENCE_PRICE_RETRY_SEC
            warn_key = (trade.id, f"{pos.broker}:refprice")
            last = self._virtual_warned.get(warn_key)
            if last is None or time.monotonic() - last >= VIRTUAL_NOTE_THROTTLE_SEC:
                self._virtual_warned[warn_key] = time.monotonic()
                await self._notify(
                    f"⚠️ {label} {esc(pos.broker)}: {esc(ref)} fiyatı okunamıyor ({esc(ref)} bağlı değil, sembolü yok "
                    f"ya da fiyat gelmiyor); {esc(pos.broker)} girişi {level} seviyesi için beklemeye devam ediyor, "
                    "limit emir KONMAZ.", Severity.WARNING)
            return pos
        self._ref_retry_at.pop(key, None)
        long = pos.side is Side.LONG
        now_msc, now_bid, now_ask = seen["now"]
        stop = pos.stop_loss / mult if pos.stop_loss is not None else None
        tp1 = pos.take_profits[0].price / mult if pos.take_profits else None
        # The whole window - the prices since the previous look and the latest one - is judged at once, like the
        # crypto watch's candles: by its extremes, never by the order inside it (a bar has none). A long enters on
        # the ask and leaves on the bid (its stop and targets), a short the other way round - as that account's own
        # orders would. The stop and the first target are judged before the entry: passed anywhere in the window,
        # the waiting entry is cancelled, whatever else the window holds.
        window = [*seen["samples"], (now_msc, now_bid, now_bid, now_ask, now_ask)]
        # (``partial``: the bar of the minute the watch started in, read because the ticks could not be: it also holds
        # prices from before the watch - counted for the stop alone, never for a touch or the first target)
        stop_window = [*window, *(seen.get("partial") or [])]
        exit_worst = min(s[1] for s in stop_window) if long else max(s[4] for s in stop_window)  # towards the stop
        entry_best = min(s[3] for s in window) if long else max(s[2] for s in window)    # towards the entry
        gap: str | None = None
        if stop is not None and ((long and exit_worst <= stop) or (not long and exit_worst >= stop)):
            gap = f"{esc(ref)} fiyatı ({fmt_price(exit_worst)}) stop seviyesini ({fmt_price(stop)}) geçti"
        armed = d.get("virtual_tp_armed", True) is not False
        armed_now = False
        if gap is None and tp1 is not None:
            # "The price ran to the first target without touching the entry: the trade idea is played out" - the
            # crypto rule: it counts once the price has been BETWEEN the entry and that target (a pullback limit
            # starts beyond its first target and has to come back through it first), and only for the prices after
            # that moment (``ref_tp_msc``, that account's server clock, stored at once: a window read again - after
            # a busy look, a restart, the bar of the current minute - never counts what came before it).
            counted = [s for s in window if tp_from is None or (s[0] is not None and s[0] > tp_from)]
            # Bars cannot be split: the bar of the minute the rule armed in also holds the prices before it. Like
            # the crypto watch, that bar does not count - except a new extreme it made after the arming (beyond the
            # one it had when the rule armed, ``ref_tp_bar``): that part came after it.
            bar = d.get("ref_tp_bar")
            if isinstance(bar, dict) and seen.get("source") == "bars":
                for s in window:
                    try:
                        if s[0] == int(bar["msc"]) and ((long and s[2] > float(bar["hi"]))
                                                         or (not long and s[1] < float(bar["lo"]))):
                            counted.append(s)
                    except (KeyError, TypeError, ValueError):
                        break
            if not armed:
                if any((long and s[1] < tp1) or (not long and s[4] > tp1) for s in counted):
                    armed = armed_now = True
                    counted = [window[-1]]            # in this very look only the price right now comes after it
                else:
                    counted = []
            if counted:
                reached = max(s[2] for s in counted) if long else min(s[3] for s in counted)
                if (long and reached >= tp1) or (not long and reached <= tp1):
                    gap = f"{esc(ref)} fiyatı ({fmt_price(reached)}) ilk hedefi ({fmt_price(tp1)}) geçti"
        if gap:
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "fiyat stop/hedefi geçti",
                f"sanal tetik iptal edildi: {gap}; giriş tetiklenmeden fiyat uzaklaştı, işlem AÇILMADI.")
        # A touch that could not be acted on at an earlier look (this account not connected / busy, its order not
        # sent) is kept on the entry (``ref_touch``) until it is: decided again now, with the price now.
        try:
            kept = float(d["ref_touch"]) if d.get("ref_touch") is not None else None
        except (TypeError, ValueError):
            kept = None
        if kept is not None:
            entry_best = min(entry_best, kept) if long else max(entry_best, kept)
        touched = level_px > 0 and ((long and entry_best <= level_px) or (not long and entry_best >= level_px))
        now_px = now_ask if long else now_bid
        at_level = (long and now_px <= level_px) or (not long and now_px >= level_px)
        near = touched and (at_level or near_entry(now_px, level_px, stop, self._plan_risk(trade.plan)))
        # fx's worker thread was busy: its history since the previous look was not read. The price now may cancel
        # (stop / first target passed), but it never opens: the window it skipped may hold a stop pass - decided at
        # the next full read (``upto_msc`` stayed at the start).
        history_pending = bool(seen.get("busy") or seen.get("unread")) and since_msc is not None
        if seen.get("unread") and since_msc is not None:
            warn_key = (trade.id, f"{pos.broker}:refhistory")
            last = self._virtual_warned.get(warn_key)
            if last is None or time.monotonic() - last >= VIRTUAL_NOTE_THROTTLE_SEC:
                self._virtual_warned[warn_key] = time.monotonic()
                await self._notify(
                    f"⚠️ {label} {esc(pos.broker)}: {esc(ref)} fiyat geçmişi (tik / dakika mumları) okunamadı; arada "
                    f"stop geçilmiş olabileceği için {esc(pos.broker)} girişi şimdilik açılmıyor, okunabilince karar "
                    "verilir.", Severity.WARNING)
        pos = await self._reference_seen(trade, pos, key, seen.get("upto_msc"),
                                         tp_armed_at=(now_msc, True, self._arming_bar(seen, now_msc, long))
                                         if armed_now else None,
                                         # (a touch near the level is kept also on a look that may not open: the
                                         # next full read decides it, after its stop / first-target checks)
                                         touch=(entry_best if near else None, near))
        d = pos.data
        if not touched or history_pending:
            return pos
        if not near:
            # Only the history shows the touch; the price has turned back further than a market entry may be
            # from the level (the validator's tolerance): never chase it, as the crypto watch does.
            if not d.get("virtual_missed"):
                noted = pos.model_copy(deep=True)
                noted.data["virtual_missed"] = {"at": self._now().isoformat(), "extreme": entry_best,
                                                "price": now_px}
                await self.db.save_broker_position(trade.id, noted)
                await self._log("virtual_missed", {"trade_id": trade.id, "broker": pos.broker,
                                                   "extreme": entry_best, "price": now_px, "reference_broker": ref})
                await self._notify(
                    f"🧭 {label} {esc(pos.broker)}: tetik seviyesi görüldü ama fiyat uzaklaştı; "
                    f"{esc(pos.broker)}'da açılmadı. {esc(ref)} fiyatı kısa süreliğine {fmt_price(entry_best)} "
                    f"seviyesine geldi (tetik {level}), şimdi {fmt_price(now_px)}. Fiyat seviyeye dönerse açılır; "
                    "stop veya ilk hedef geçilirse sanal giriş iptal edilir.", Severity.WARNING)
                pos = noted
            return pos
        if broker is None:
            return pos              # (touched while this account is not connected: decided again once it is back)
        at = (f"{esc(ref)} {fmt_price(now_px)}" if at_level
              else f"{esc(ref)} kısa süreliğine {fmt_price(entry_best)}, şimdi {fmt_price(now_px)}")
        what = f"{esc(ref)} fiyatı giriş seviyesine geldi ({at})"
        return await self._virtual_fire(trade, pos, broker, label, _Fire(
            mode="price", what=what, busy_what=what, busy_tail="Yanıt geldiğinde fiyat hâlâ seviyedeyse açılır.",
            done=what, seen=what,
            retry_tail=f"Fiyat seviyede kaldıkça sonraki kontrollerde en çok {VIRTUAL_RETRY_MAX} kez daha denenecek.",
            head=f"{what}, seviye {level}; piyasa emriyle açıldı",
            ref_price=(now_bid + now_ask) / 2.0,
            log={"reference_broker": ref, "ref_bid": now_bid, "ref_ask": now_ask, "source": seen.get("source")}))

    async def _reference_prices(
        self, name: str, plan: TradePlan, raw_symbol: str | None, key: tuple[int, str], since_msc: int | None,
        armed_msc: int | None,
    ) -> dict[str, Any] | None:
        """What a waiting entry that watches the account ``name``'s price needs from it, read only, in the signal's
        scale: its adapter's ``price_since`` (MetaTrader: the latest tick and every price since the previous look,
        see Mt5Broker.price_since) - or, for an adapter without it, the latest quote alone. None when nothing can be
        read (not connected, no such symbol, no price now)."""
        ref = self._broker(name)
        if ref is None:
            return None
        reader = getattr(ref, "price_since", None)
        if reader is None:
            reader = getattr(getattr(ref, "inner", None), "price_since", None)     # (a dry-run wrapper)
        if reader is None:
            quote = await self._reference_broker_quote(name, plan, raw_symbol, cache=key)
            if quote is None:
                return None
            return {"now": (None, quote.bid, quote.ask), "samples": [], "source": None, "upto_msc": None}
        try:
            sym = self._ref_symbols.get(key)
            if sym is None:
                sym = await ref.resolve_symbol(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol)
                if sym is None:
                    return None
                self._ref_symbols[key] = sym
            data = await reader(sym.broker_symbol, since_msc, armed_msc)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("%s: the reference price read was cancelled without a cancel request", name)
            return None
        except BrokerError as exc:      # (expected now and then - not connected, market closed: no traceback)
            self._ref_symbols.pop(key, None)
            logger.warning("%s: the reference prices of %s could not be read: %s", name, plan.base_asset, exc)
            return None
        except Exception:
            self._ref_symbols.pop(key, None)
            logger.exception("%s: the reference prices of %s could not be read", name, plan.base_asset)
            return None
        m = price_multiplier(sym.extra)
        try:
            msc, bid, ask = data["now"]
            samples = [(s[0], s[1] / m, s[2] / m, s[3] / m, s[4] / m) for s in data.get("samples") or []]
            partial = [(s[0], s[1] / m, s[2] / m, s[3] / m, s[4] / m) for s in data.get("partial") or []]
            out = {"now": (msc, float(bid) / m, float(ask) / m), "samples": samples, "source": data.get("source"),
                   "upto_msc": data.get("upto_msc"), "busy": bool(data.get("busy")),
                   "unread": bool(data.get("unread")), "partial": partial}
        except (KeyError, IndexError, TypeError, ValueError):
            logger.error("%s: unexpected price_since answer for %s", name, plan.base_asset)
            return None
        if not (out["now"][1] > 0 and out["now"][2] > 0):
            return None
        return out

    @staticmethod
    def _arming_bar(seen: dict[str, Any], now_msc: Any, long: bool) -> dict[str, Any] | None:
        """The bar of the minute the first-target rule arms in (bars only), with the extreme it has at that moment
        towards the target, on the bid side as bars are kept (a long: its high, a short: its low - the ask moves with
        the bar's spread); see the bar rule in _reference_broker_check."""
        if seen.get("source") != "bars" or now_msc is None:
            return None
        minute = int(now_msc) // _MINUTE_MS * _MINUTE_MS
        for s in seen.get("samples") or []:
            if s[0] == minute:
                return {"msc": minute, "hi": s[2], "lo": s[1]}
        return None

    async def _reference_seen(self, trade: TradeRecord, pos: BrokerPosition, key: tuple[int, str],
                              upto_msc: Any, *, tp_armed_at: tuple[Any, bool, Any] | None = None,
                              touch: tuple[float | None, bool] | None = None) -> BrokerPosition:
        """The reference account's prices up to ``upto_msc`` (its server's clock) have been looked at: the next look
        starts there (kept in memory; stored at most once a minute, so that a restart also looks at the time the bot
        was down). The first look's ``upto_msc`` is also when the watch started (``ref_armed_msc``, stored at once:
        no bar of an earlier minute is read). ``tp_armed_at``: (server ms, True, the bar of that minute or None) - the
        first-target rule counts from that moment on (``ref_tp_msc`` / ``ref_tp_bar``, stored at once). ``touch``:
        (price, True) a touch near the level to keep until it is acted on (``ref_touch``, stored at once);
        (None, False) the price is far from the level now: a kept touch is dropped (never chased)."""
        try:
            upto = int(upto_msc) if upto_msc is not None else None
        except (TypeError, ValueError):
            upto = None
        if upto is not None:
            self._ref_seen[key] = upto
        try:
            stored = int(pos.data.get("ref_seen_msc") or 0)
        except (TypeError, ValueError):
            stored = 0
        first = upto is not None and pos.data.get("ref_armed_msc") is None
        due = upto is not None and (first or stored == 0 or upto - stored >= _MINUTE_MS)
        keep, near = touch if touch is not None else (None, True)
        touch_change = (keep is not None and pos.data.get("ref_touch") != keep) or (
            not near and pos.data.get("ref_touch") is not None)
        if not due and tp_armed_at is None and not touch_change:
            return pos
        new = pos.model_copy(deep=True)
        if first:
            new.data["ref_armed_msc"] = upto
        if due:
            new.data["ref_seen_msc"] = upto
        if tp_armed_at is not None:
            at, armed, bar = tp_armed_at
            new.data["virtual_tp_armed"] = armed
            if at is not None:
                new.data["ref_tp_msc"] = int(at)
            else:
                new.data.pop("ref_tp_msc", None)
            if bar is not None:
                new.data["ref_tp_bar"] = bar
            else:
                new.data.pop("ref_tp_bar", None)
        if keep is not None:
            new.data["ref_touch"] = keep
        elif not near:
            new.data.pop("ref_touch", None)
        await self.db.save_broker_position(trade.id, new)
        return new

    async def _virtual_fire(
        self, trade: TradeRecord, pos: BrokerPosition, broker: Broker, label: str, fire: _Fire
    ) -> BrokerPosition:
        """Send the order of a waiting virtual entry - the one fire path of every kind of waiting entry. At most one
        order is ever sent for it: its state "firing" is stored before the order goes out (a restart in between ends
        it, never sends it again) and the account counts as busy for new signals until it is answered."""
        d = pos.data
        if await self._is_paused():
            return await self._virtual_end(
                trade, pos, PositionStatus.CANCELLED, "bot duraklatılmış",
                f"{fire.what} ama yeni işlem açma duraklatılmış (/durdur); sanal giriş iptal edildi, işlem AÇILMADI.")
        running = self._leg_running.get(pos.broker)
        if running is not None and not running.done():
            # Another signal's open is in flight on this account: no second open at the same time (its hedge /
            # daily-loss / margin checks would race, see _open_leg). The touch stays "unseen": the next pass
            # decides again (still at the level: open; only seen on the candle and gone: no chase). Normally
            # that is a matter of a second; the owner is told only when that other open is a late one.
            busy_key = (trade.id, f"{pos.broker}:busy")
            last = self._virtual_warned.get(busy_key)
            if (any(name == pos.broker for _tid, name in self._late_legs)
                    and (last is None or time.monotonic() - last >= VIRTUAL_NOTE_THROTTLE_SEC)):
                self._virtual_warned[busy_key] = time.monotonic()
                await self._notify(
                    f"🧭 {label} {esc(pos.broker)}: {fire.busy_what} ama {esc(pos.broker)} önceki bir emrine "
                    f"hâlâ yanıt vermedi; yanıt gelene kadar {esc(pos.broker)} hesabına yeni emir gönderilmiyor. "
                    f"{fire.busy_tail}", Severity.WARNING)
            return pos

        # Touched: from here on at most one order may ever be sent (state saved BEFORE sending).
        fired = pos.model_copy(deep=True)
        fired.data["virtual_state"] = "firing"
        await self.db.save_broker_position(trade.id, fired)
        # While this order is on its way the account is busy for new signals too (their leg waits, _open_leg).
        marker: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._leg_running[pos.broker] = marker
        try:
            outcome = await self._open_on_broker(
                broker, trade.plan, trade, d.get("raw_symbol"), virtual=fired, ref_price=fire.ref_price,
                mute_errors=True)
        finally:
            if self._leg_running.get(pos.broker) is marker:
                del self._leg_running[pos.broker]
            marker.set_result(None)
        if outcome.position is None:
            if outcome.kind == "error" and not outcome.sent:
                # Nothing was sent to the broker (its symbol, balance or price could not be read): the entry is
                # not lost for that. It goes back to waiting and is tried again on the next passes.
                failures = int(d.get("virtual_retries") or 0) + 1
                if failures <= VIRTUAL_RETRY_MAX:
                    again = pos.model_copy(deep=True)
                    again.data["virtual_state"] = "waiting"
                    again.data["virtual_retries"] = failures
                    await self.db.save_broker_position(trade.id, again)
                    await self._log("virtual_retry", {"trade_id": trade.id, "broker": pos.broker,
                                                      "failures": failures, "text": outcome.text})
                    if failures == 1:
                        await self._notify(
                            f"🧭 {label}: {fire.seen} ama {esc(pos.broker)} hesabına ulaşılamadı, emir "
                            f"gönderilmedi: {outcome.text}\n{fire.retry_tail}", Severity.WARNING)
                    return again        # the touch stays "unseen": the next pass looks at it again
            if outcome.kind == "error":
                await self._notify(outcome.text, Severity.ERROR)     # (muted in _open_on_broker)
            status = PositionStatus.CANCELLED if outcome.kind in ("skipped", "unsupported") else PositionStatus.FAILED
            if outcome.unknown:
                # The order went out and its answer was lost: it may have opened there. Never "açılmadı"; it is not
                # sent again (the entry ends here).
                return await self._virtual_end(
                    trade, pos, status, outcome.kind,
                    f"{fire.done}; {_unknown_open_text([pos.broker])}. Emir tekrar gönderilmeyecek, sanal giriş sona "
                    f"erdi: {outcome.text}", Severity.ERROR, unknown=True)
            return await self._virtual_end(
                trade, pos, status, outcome.kind,
                f"{fire.done} ama işlem açılmadı, sanal giriş iptal edildi: {outcome.text}")
        new = outcome.position
        self._virtual_forget(trade.id, pos.broker)
        icon = "✅" if outcome.kind == "ok" else "⚠️"
        word = "açıldı" if new.status is not PositionStatus.FAILED else "açılamadı"
        # Instructions the trader gave while this order was on its way (an optional broker's entry is fired under its
        # position lock, outside the trade lock): their management legs wait for this lock and are applied to the
        # position now, each reported when done (_late_manage_done).
        queued = [leg.what for leg in self._late_manages.get((trade.id, pos.broker), []) if not leg.task.done()]
        then = ""
        if queued and new.status in ACTIVE_POSITION:
            then = ("\n• ⏳ Emir yanıt beklerken gelen talimat bu pozisyona şimdi uygulanıyor ("
                    + esc("; ".join(queued)) + "); sonucu ayrıca bildirilecek.")
        # The headline names the account: only this broker's entry was waiting (the others are not touched here).
        await self._notify(
            f"{icon} <b>{label} {esc(pos.broker)} hesabında {word}</b> — {fire.head}\n• {outcome.text}{then}",
            Severity.INFO if outcome.kind == "ok" else Severity.ERROR)
        await self._log("virtual_fired", {"trade_id": trade.id, "broker": pos.broker, **fire.log,
                                          "status": new.status.value, "kind": outcome.kind})
        return new

    async def _report_position_problem(
        self, trade: TradeRecord, pos: BrokerPosition, previous_error: str | None
    ) -> bool:
        """Tell the owner (ERROR, always - independent of notify_on_execution) when an adapter returned a
        position without a working stop, or a new ``pos.error`` (TP not placed, SL not resized,
        emergency close...). True if something was reported."""
        problem = protection_problem(pos)
        if problem is not None:
            await self._notify(unprotected_alert_text(trade, pos, problem), Severity.ERROR)
            self.monitor.note_alerted(trade.id, pos)
            return True
        if pos.error and pos.error != previous_error:
            await self._notify(
                f"⚠️ {esc(pos.broker)}: #{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} "
                f"({_POS_STATUS_TR.get(pos.status, pos.status.value)}): <code>{esc(pos.error)}</code>",
                Severity.ERROR,
            )
            self.monitor.note_alerted(trade.id, pos)
            return True
        return False

    # ------------------------------------------------------------------ management
    async def _handle_management(
        self, action: ParsedAction, chat_id: int, *, reply_to: StoredMessage | None = None,
        route: TopicRoute | None = None,
    ) -> None:
        ev = await self._evaluate_management(action, chat_id, reply_to, route=route)
        if ev.ignored is None and ev.trade is not None and ev.trade.status in ACTIVE_TRADE:
            # The trader's "Stop" / "kapattık" often comes right after the stop hit: sync the trade with its
            # venues first, so a position that just closed is not "closed" again (or asked about).
            fresh = await self._refresh_trade(ev.trade)
            if fresh.status is not ev.trade.status:
                ev = await self._evaluate_management(action, chat_id, reply_to, route=route)
        if ev.ignored is not None:
            await self._ignore_management(ev, chat_id)
            return
        if not ev.automatic:
            await self._ask_eval(ev, chat_id)
            return
        assert isinstance(ev.plan, ManagementPlan)
        await self.execute_management(ev.plan)

    async def _refresh_trade(self, trade: TradeRecord) -> TradeRecord:
        """Sync one trade's positions now (like a monitor pass). Never raises; the stored trade after it.
        An optional broker's position is synced outside the trade lock and waited for (without the lock) until
        its sync has been running TURN_WAIT_SEC (2 s), not at all when that broker's last sync of it or its
        latest heartbeat check failed (Monitor.settle_optional): one that does not answer keeps its stored state,
        and its sync goes on in the background."""
        try:
            async with self.trade_lock(trade.id):
                await self.monitor.sync_trade(trade.id)
            await self.monitor.settle_optional(trade.id)
            return await self.db.get_trade(trade.id) or trade
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("Sync of trade #%s before managing it was cancelled without a cancel request", trade.id)
            return trade
        except Exception:
            logger.exception("Sync of trade #%s before managing it failed", trade.id)
            return trade

    async def _ignore_management(self, ev: Evaluation, chat_id: int) -> None:
        """A management instruction for a trade that is already over: nothing to do, the owner is not asked."""
        action = ev.action
        logger.info("Management %s for a finished trade ignored: %s (messages %s)",
                    action.action.value, ev.ignored, action.used_message_ids)
        await self._log("manage_ignored", {
            "chat_id": chat_id, "trade_id": ev.trade.id if ev.trade else None, "reason": ev.ignored,
            "action": action.model_dump(mode="json"),
        })
        if ev.trade is not None and self._ends_trade(action.action, action.close_fraction):
            # The trade counts as over, but one of its brokers has not answered the open yet: if that order
            # opens after all, it is closed at once (the trader's trade is over).
            self._close_late_legs(ev.trade.id, "trader işlemi kapattı / iptal etti")
            await self._late_state(update=self._late_legs_of(ev.trade.id))
        elif ev.trade is not None:
            # Any other change (stop, targets, a partial close) cannot reach an order that has not been answered
            # yet: the owner is told when that order answers.
            for leg in self._late_legs_of(ev.trade.id):
                leg.missed.append(action.summary_tr or action.action.value)
        unknown = (_note_unknown(ev.trade.note)[0]
                   if ev.trade is not None and ev.trade.status is TradeStatus.FAILED else [])
        if unknown:
            # An order of the trade may exist at a broker without the bot managing it: the owner is always told that
            # this instruction did not reach it (whatever notify_on_ignored says).
            await self._notify(
                f"⚠️ Yok sayıldı: {esc(action.summary_tr or action.action.value)} — {esc(ev.ignored or '')}. "
                f"Kontrol edin: emir {_accounts(unknown)} açıldıysa bu talimatı orada elle uygulayın.",
                Severity.WARNING,
            )
        elif self.config.notifier.notify_on_ignored:
            await self._notify(
                f"💬 Yok sayıldı: {esc(action.summary_tr or action.action.value)} — {esc(ev.ignored or '')}; "
                "yapılacak bir şey yok.",
                Severity.INFO,
            )

    async def execute_management(self, plan: ManagementPlan, *, notify: bool = True, hide_others: bool = False) -> str:
        """Apply ``plan`` to every active broker position of the trade. Returns an HTML result text.
        Runs as a critical section (see :meth:`execute_open`)."""
        return await self._critical_section(self._execute_management(plan, notify, hide_others),
                                            f"manage-{plan.trade_id}-{plan.plan_id}")

    async def _execute_management(self, plan: ManagementPlan, notify: bool, hide_others: bool = False) -> str:
        # ``hide_others`` (the friend's /pozkapat, restricted to his accounts): the text returned says nothing of the
        # trade's other accounts (where it goes on, the closing summary with their results); a closing summary goes
        # to the owner by itself instead.
        # ``plan.brokers``: only those accounts (the owner's /pozkapat): the trade goes on on the others, so nothing
        # that stands for the whole trade (its stop / targets, the other accounts' late opens) is touched.
        only = frozenset(plan.brokers)
        why_end = "bu hesap için /pozkapat yazdınız" if only else "trader işlemi kapattı / iptal etti"
        async with self.trade_lock(plan.trade_id):
            trade = await self.db.get_trade(plan.trade_id)
            if trade is None:
                return f"#{plan.trade_id} işlemi bulunamadı."
            if trade.status not in ACTIVE_TRADE:
                text = f"#{trade.id} işlemi aktif değil ({trade.status.value})."
                if self._ends_trade(plan.action, plan.close_fraction):
                    # Not active (any more), but a broker may still owe the answer to its open: closed on arrival.
                    marked = self._close_late_legs(trade.id, why_end, only)
                    text += self._late_close_note(marked)
                    await self._late_state(update=self._late_legs_of(trade.id))
                return text
            before = trade                  # as it was: the report shows the stop / targets as old -> new
            positions = await self.db.broker_positions(trade.id)
            if only and self._ends_trade(plan.action, plan.close_fraction):
                # Closing these accounts would leave the trade with no position while another account's open is
                # still unanswered: the trade would count as ended and that open be closed on arrival. Not done.
                # (a position whose close is owed is ending too; an open already marked to close does not count)
                others = [p for p in positions if p.status in ACTIVE_POSITION and p.broker not in only
                          and close_wanted(p) is None]
                waiting_open = sorted({leg.broker for leg in self._late_legs_of(trade.id)
                                       if leg.broker not in only and not leg.close_on_arrival})
                if waiting_open and not others and hide_others:
                    return (f"⏳ #{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} "
                            f"({_names(sorted(only))}): işlemin başka bir hesaptaki açılış emri henüz yanıtlanmadı; "
                            f"şimdi kapatılırsa o emir de kapatılır. Hiçbir pozisyon kapatılmadı; biraz sonra tekrar "
                            f"deneyin.")
                if waiting_open and not others:
                    return (f"⏳ #{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} "
                            f"({_names(sorted(only))}): {_names(waiting_open)} hesabının açılış emri henüz "
                            f"yanıtlanmadı; şimdi kapatılırsa işlem bitmiş sayılır ve o hesapta da kapatılır. "
                            f"{_names(sorted(only))} hesabında hiçbir pozisyon kapatılmadı; biraz sonra tekrar deneyin.")
            active = [p for p in positions if p.status in ACTIVE_POSITION and (not only or p.broker in only)]
            flow = _OpenFlow()
            answered, waiting = await self._run_manage_legs(plan, trade, active, flow)
            outcomes: list[BrokerOutcome] = [answered[p.broker] for p in active]
            changed = {o.position.broker: o.position for o in outcomes if o.position is not None}
            merged = [changed.get(p.broker, p) for p in positions]
            ok = any(o.kind in ("ok", "partial") for o in outcomes)
            owed_to = [o.broker for o in outcomes if o.deferred]
            # (a late leg whose position is stored already - it has answered, its booking is still to come - is
            # managed through that position by this flow, not queued as well: never applied twice)
            in_flight = [leg for leg in self._late_legs_of(trade.id)
                         if leg.broker not in answered and (not only or leg.broker in only)]
            # Such a late leg may still hold an OLDER stop / older targets for its catch-up (queued while its open was
            # unanswered, see _book_late_leg): this plan supersedes them where this flow applied it, owes it (the bot
            # applies it later) or is still applying it (a late management leg) - the catch-up must never put the
            # older level back over it. Kept where this plan was refused outright: the older one is then still the
            # closest that position gets to the trader's level. (Partial closes are size targets: kept.)
            part = _OWED_PART.get(plan.action)
            if part in ("sl", "tp"):
                for leg in self._late_legs_of(trade.id):
                    if only and leg.broker not in only:
                        continue
                    here = answered.get(leg.broker)
                    if here is not None and (here.deferred or here.kind not in ("error", "unsupported", "filtered")):
                        leg.missed_plans = [m for m in leg.missed_plans if _OWED_PART.get(m.action) != part]
            # The instruction stands for the trade: applied on a broker, owed to those that could not take it now
            # while none refused it (the bot applies it there later, see _want_manage), or - no position anywhere yet -
            # waiting for a broker that has not answered the trade's open (applied to what it opens, _book_late_leg).
            refused = any(o.kind in ("error", "partial") and not o.deferred for o in outcomes)
            accepted = ok or (bool(owed_to) and not refused) or (not outcomes and bool(in_flight))
            update: dict[str, Any] = {}
            if accepted and plan.action is ActionType.MOVE_SL and not only:
                new_sl = plan.new_stop_loss if plan.new_stop_loss is not None else trade.plan.entry_price
                if new_sl is not None:
                    update["current_stop_loss"] = new_sl
            if accepted and plan.action is ActionType.MOVE_TP and not only:
                update["current_take_profits"] = list(plan.take_profits)
            if merged:
                status = rollup_status(merged)
                if status is not trade.status:
                    update["status"] = status
            if update:
                trade = await self.db.update_trade(trade.id, **update)
            # This flow ends the trade: the owner gets the closing summary the monitor would have sent (it no longer
            # will, the status is final), with the result of every position - also those that ended at their venue
            # earlier (e.g. binance's TP filled before the trader's "kapattık").
            final = update.get("status")
            summary = (closing_summary_text(trade, merged, final)
                       if final is not None and final not in ACTIVE_TRADE else None)
            # Brokers that have not answered this trade's open yet: there is no position to apply this to now.
            ends = self._ends_trade(plan.action, plan.close_fraction)
            if ends:
                pending = self._close_late_legs(trade.id, why_end, only)
                late_lines = [f"• ⏳ {esc(n)}: açılış emri henüz yanıtlanmadı; açılırsa hemen kapatılacak"
                              for n in pending]
            else:
                pending = [leg.broker for leg in in_flight]
                for leg in in_flight:
                    if accepted:
                        leg.missed_plans.append(plan)       # applied to its position as soon as it is known
                    else:
                        leg.missed.append(plan.summary_tr or plan.action.value)
                then = "açılırsa bu değişiklik ona hemen uygulanacak" if accepted else "bu değişiklik ona uygulanmadı"
                late_lines = [f"• ⏳ {esc(n)}: açılış emri henüz yanıtlanmadı; {then}" for n in pending]
            # A broker whose open outcome was unknown (the order went out and its answer was lost: it may be open
            # there, without a stop) has no position of this trade for the bot to manage: every report says so.
            unknown_open, maybe_open = unknown_open_brokers(trade, positions)
            late_names = {leg.broker for leg in self._late_legs_of(trade.id)}
            todo = "pozisyonu elle kapatın" if ends else "bu değişikliği elle uygulayın"
            unknown_lines = [
                f"• {esc(n)}: "
                + ("açılış emri gönderilmiş olabilir, sonucu bilinmiyordu" if n in maybe_open
                   else "açılış emrinin sonucu bilinmiyordu")
                + f"; bot bu hesapta pozisyon yönetmiyor. Emir açıldıysa {todo}."
                for n in unknown_open if n not in late_names and (not only or n in only)]
            # (what is now promised to the late legs survives a restart: the restart notice names it)
            await self._late_state(update=self._late_legs_of(trade.id))
            label_text = f"#{trade.id} {trade.plan.base_asset} {trade.plan.side.value.upper()}"
            late = [self._watch_late_manage(plan, trade, name, task, label_text, ok) for name, task in waiting.items()]
            flow.released = True        # a late leg (an optional broker) books its own result under the trade lock

        try:
            if accepted:
                await self._remember_applied(plan, trade, before)
            for o in outcomes:
                if o.kind == "error":
                    await self._management_leg_failed(plan, trade.id, o)
            label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()}"
            if only:
                label += f" ({_names(sorted(only))})"
            lines = (([f"• {o.text}" for o in outcomes] + late_lines + unknown_lines)
                     or ["• Aktif broker pozisyonu yok."])
            if only and not hide_others:
                # Where the trade goes on, as it stands: never a position whose close is owed, never an open that is
                # to be closed on arrival.
                still = [f"{esc(p.broker)} ({pos_status_text(p)})" for p in merged
                         if p.broker not in only and p.status in ACTIVE_POSITION and close_wanted(p) is None]
                still += [f"{esc(leg.broker)} (açılış emri yanıt bekliyor)" for leg in self._late_legs_of(trade.id)
                          if leg.broker not in only and not leg.close_on_arrival]
                if still:
                    lines.append("• İşlem diğer hesaplarda sürüyor: " + ", ".join(dict.fromkeys(still)) + ".")
            slow = [o.broker for o in outcomes if o.kind == "late"]
            failed = [o for o in outcomes if o.kind in ("error", "partial") and not o.deferred]
            # What still follows (each broker's line below says it too): the headline never reads "uygulandı" alone
            # while a broker of the trade has not got it yet.
            also = " da" if ok else ""
            follows: list[str] = []
            if slow:
                follows.append(f"{esc(', '.join(slow))} yanıtı bekleniyor")
            if owed_to:
                follows.extend(self._owed_follows([o for o in outcomes if o.deferred], also))
            if pending and ends:
                follows.append(f"{_names(pending)} açılırsa hemen kapatılacak")
            elif pending and accepted:
                one = len(set(pending)) == 1
                follows.append(f"{_names(pending)} açılış emrine yanıt verince {'ona' if one else 'onlara'}{also} "
                               "uygulanacak")
            if not outcomes and not follows:
                head = f"⚠️ {label}: uygulanacak pozisyon yok"
            elif not outcomes:
                head = f"⏳ {label}: " + "; ".join(follows)        # (no position yet: only brokers in flight)
            elif ok and not failed and not follows and all(o.held for o in outcomes):
                head = f"⏸ {label}: trader kapattı; hedef bekleniyor (aşağıda)"
            elif ok and not failed and not follows:
                # The plan summary already starts with the trade label and is written before the fact
                # ("#1 BTC SHORT: pozisyonun tamamı kapatılacak"): the outcome lines below say what was done.
                head = f"✅ {label}: uygulandı"
            elif ok and not failed:
                head = f"⏳ {label}: uygulandı; " + "; ".join(follows)
            elif ok:
                head = f"⚠️ {label}: kısmen uygulandı" + "".join(f"; {f}" for f in follows)
            elif follows and not failed:
                head = (f"⏳ {label}: " + ("şimdi uygulanamadı; " if owed_to else "") + "; ".join(follows)
                        + ("; sonuç ayrıca bildirilecek" if slow else ""))
            else:
                head = f"🚨 {label}: uygulanamadı" + "".join(f"; {f}" for f in follows)
            # (also when the only result is a broker whose open is still unanswered: what happens to it is said)
            if notify and (ok or slow or owed_to or pending) and self.config.notifier.notify_on_execution:
                await self._notify(f"{head}\n{fmt.format_management(plan, trade, before=before)}\n\n"
                                   + "\n".join(lines), Severity.INFO)
            if summary is not None and (notify or hide_others) and self.config.notifier.notify_on_execution:
                await self._notify(summary, Severity.INFO)          # (as the monitor's: only with notify_on_execution)
            await self._log("manage_done", {
                "trade_id": trade.id, "action": plan.action.value, "plan": plan.model_dump(mode="json"),
                "outcomes": [{"broker": o.broker, "kind": o.kind, "text": o.text} for o in outcomes],
            })
        finally:
            for leg in late:
                leg.announced.set()     # the late results may be reported now (always after this report)
        # A caller that reports the result itself (notify=False: /hepsini_kapat) gets the summary in its text; with
        # notify it went out on its own already (an approval's result text does not repeat it).
        return "\n".join([head, *lines, *([summary] if summary is not None and not notify and not hide_others
                                          else [])])

    # ------------------------------------------------------------------ broker legs of a management flow
    async def _run_manage_legs(
        self, plan: ManagementPlan, trade: TradeRecord, active: list[BrokerPosition], flow: _OpenFlow
    ) -> tuple[dict[str, BrokerOutcome], dict[str, asyncio.Task[BrokerOutcome]]]:
        """Apply ``plan`` to every active position at once, each in its own task. The owner's brokers are waited
        for until they have answered (as before); an optional broker's position only OPTIONAL_LEG_GRACE_SEC (not
        at all while its position is busy with a call that has not been answered, see Monitor.position_stuck): such a leg
        gets the "late" outcome and goes on in the background (never cancelled), see :meth:`_late_manage_done`.
        Returns (outcome per broker, still running leg task per broker)."""
        if not active:
            return {}, {}
        started = asyncio.get_running_loop().time()
        tasks: dict[str, asyncio.Task[BrokerOutcome]] = {}
        for pos in active:
            task = asyncio.ensure_future(self._manage_leg(plan, trade, pos, flow))
            task.set_name(f"manage-{plan.trade_id}-{plan.plan_id}-{pos.broker}")
            tasks[pos.broker] = task
        optional = {pos.broker for pos in active if self._own_lock_leg(pos)}
        await self._wait_legs(tasks, optional, started, required_sec=None, all_optional_sec=None, blocked=flow.blocked)
        firing = {pos.broker for pos in active if self._virtual_firing(pos)}
        outcomes: dict[str, BrokerOutcome] = {}
        waiting: dict[str, asyncio.Task[BrokerOutcome]] = {}
        for name, task in tasks.items():
            if task.done():
                outcomes[name] = self._leg_outcome(name, task)
            elif name in firing:
                # Its virtual entry has just been triggered and the market order has not been answered yet: the
                # instruction is applied to the position that order opens, as soon as the broker answers.
                waiting[name] = task
                then = ("pozisyon açılırsa hemen kapatılacak" if self._ends_trade(plan.action, plan.close_fraction)
                        else "pozisyon açılırsa bu değişiklik ona hemen uygulanacak")
                outcomes[name] = BrokerOutcome(
                    name, "late", f"⏳ {esc(name)}: sanal tetik az önce tetiklendi, açılış emrine yanıt bekleniyor; "
                                  f"{then}, sonuç ayrıca bildirilecek")
            else:
                waiting[name] = task
                outcomes[name] = BrokerOutcome(
                    name, "late", f"⏳ {esc(name)}: yanıt bekleniyor; sonuç ayrıca bildirilecek")
        return outcomes, waiting

    @staticmethod
    def _virtual_firing(pos: BrokerPosition) -> bool:
        """A waiting virtual entry whose market order is being sent right now (stored state "firing")."""
        return is_virtual_pending(pos) and (pos.data or {}).get("virtual_state") == "firing"

    def _own_lock_leg(self, pos: BrokerPosition) -> bool:
        """A position of a connected optional broker, its waiting virtual entry included: managed under its own
        position lock (:meth:`Monitor.position_lock`), and its leg is waited for only OPTIONAL_LEG_GRACE_SEC.
        (The monitor looks at such a virtual entry under that lock too, and sends its market order from there when
        the level is touched: a management leg that comes meanwhile waits for that order's answer outside the
        trade lock and is then applied to the position it opened.)"""
        broker = self._broker(pos.broker)
        return broker is not None and self._is_optional(broker)

    async def _manage_leg(
        self, plan: ManagementPlan, trade: TradeRecord, pos: BrokerPosition, flow: _OpenFlow
    ) -> BrokerOutcome:
        """One broker's part of a management flow. The owner's brokers: as before (the flow holds the trade
        lock). An optional broker's position: under its own position lock, which the monitor's sync of it holds
        too (one call about that position at a time, without the trade lock); a position that was busy is read
        again first. (A waiting virtual entry whose market order was being sent meanwhile is an open position by
        then: the plan is applied to it, e.g. a close closes it at once.)"""
        if not self._own_lock_leg(pos):
            return await self._manage_position(plan, trade, pos)
        name = pos.broker
        if self.monitor.position_stuck(trade.id, name):
            flow.blocked.add(name)      # busy with a call that has not been answered: the flow does not wait for this
        async with self.monitor.position_turn(trade.id, name) as waited:
            if waited:
                fresh = next((p for p in await self.db.broker_positions(trade.id) if p.broker == name), None)
                if fresh is not None and fresh.status is PositionStatus.FAILED and self._virtual_firing(pos):
                    # The virtual entry's market order (sent while this leg waited) gave no position: refused, or no
                    # answer (then it may exist at the broker; its own message said what the broker answered).
                    if self._ends_trade(plan.action, plan.close_fraction):
                        return BrokerOutcome(
                            name, "error", f"{esc(name)}: sanal tetik emri bu hesapta pozisyon açmadı ya da sonucu "
                            f"alınamadı (ayrı mesaja bakın); kapatılacak kayıtlı pozisyon yok. Emir {esc(name)} "
                            "hesabında açıldıysa elle kapatın", fresh)
                    return BrokerOutcome(name, "skipped", f"{esc(name)}: sanal tetik emri bu hesapta pozisyon "
                                         "açmadı ya da sonucu alınamadı (ayrı mesaja bakın); bu değişiklik uygulanmadı",
                                         fresh)
                if fresh is None or fresh.status not in ACTIVE_POSITION:
                    if fresh is not None and fresh.status is PositionStatus.CANCELLED:
                        gone = "giriş bu arada iptal edilmiş, bu hesapta işlem açılmadı"
                    elif fresh is not None and fresh.status is PositionStatus.FAILED:
                        gone = "işlem bu hesapta açılamamış"
                    else:
                        gone = "pozisyon bu arada kapanmış"
                    return BrokerOutcome(name, "skipped", f"{esc(name)}: {gone}; değişiklik gerekmedi", fresh,
                                         benign=True)
                pos = fresh
            return await self._manage_position(plan, trade, pos)

    def _watch_late_manage(
        self, plan: ManagementPlan, trade: TradeRecord, name: str, task: asyncio.Task[BrokerOutcome], label: str,
        flow_ok: bool,
    ) -> _LateManage:
        """Start the background task that books a management leg that missed its grace when it answers. It counts
        as a running order flow: shutdown waits for it like for any critical section."""
        what = (plan.summary_tr or plan.action.value).removeprefix(f"{label}: ")
        leg = _LateManage(trade.id, name, label, task, flow_ok, what=what)
        self._late_manages.setdefault((trade.id, name), []).append(leg)
        logger.warning("Management %s of trade #%s: %s has not answered within %.0fs; the flow finishes without it "
                       "and its leg continues in the background", plan.plan_id, trade.id, name, OPTIONAL_LEG_GRACE_SEC)
        watcher = asyncio.ensure_future(self._late_manage_done(leg, plan))
        watcher.set_name(f"late-manage-{plan.trade_id}-{plan.plan_id}-{name}")
        self._critical.add(watcher)
        watcher.add_done_callback(self._critical_done)
        watcher.add_done_callback(self._orphan_done)
        # (dropped when the watcher has ended, after its booking: also when it never ran)
        watcher.add_done_callback(lambda _t, leg=leg: self._forget_late_manage(leg))
        return leg

    def _forget_late_manage(self, leg: _LateManage) -> None:
        queued = self._late_manages.get((leg.trade_id, leg.broker), [])
        if leg in queued:
            queued.remove(leg)
        if not queued:
            self._late_manages.pop((leg.trade_id, leg.broker), None)

    async def _late_manage_done(self, leg: _LateManage, plan: ManagementPlan) -> None:
        """Wait (in the background, without holding any lock) until a late management leg has answered, then book
        it under the trade lock and tell the owner: always, whatever notify_on_execution says (the flow's report
        said that the result follows)."""
        name = leg.broker
        summary: str | None = None
        try:
            await asyncio.wait({leg.task})          # never cancelled: its request may already be at the broker
            await leg.announced.wait()
            outcome = self._leg_outcome(name, leg.task)
            async with self.trade_lock(leg.trade_id):
                before = await self.db.get_trade(leg.trade_id)
                text, severity = await self._book_late_manage(leg, plan, outcome)
                after = await self.db.get_trade(leg.trade_id)
                if (before is not None and after is not None and before.status in ACTIVE_TRADE
                        and after.status not in ACTIVE_TRADE):
                    # This late answer ended the trade: the closing summary, as the monitor would have sent it.
                    summary = closing_summary_text(after, await self.db.broker_positions(after.id), after.status)
            if outcome.kind == "ok" or outcome.kind == "partial":
                if not leg.flow_ok:
                    trade = await self.db.get_trade(leg.trade_id)
                    if trade is not None:
                        await self._remember_applied(plan, trade)
            elif outcome.kind == "error":
                await self._management_leg_failed(plan, leg.trade_id, outcome)
        except Exception as exc:
            logger.exception("Late management leg %s of trade #%s could not be booked", name, leg.trade_id)
            text, severity = (
                f"🚨 <b>{esc(leg.label)}</b> — {esc(name)} geç yanıt verdi ama sonucu işlenirken hata oluştu: "
                f"<code>{esc(exc)}</code>\n{esc(name)} hesabında bu işlemin pozisyonunu elle kontrol edin.",
                Severity.ERROR,
            )
        await self._notify(text, severity)
        if summary is not None and self.config.notifier.notify_on_execution:
            await self._notify(summary, Severity.INFO)

    async def _book_late_manage(
        self, leg: _LateManage, plan: ManagementPlan, outcome: BrokerOutcome
    ) -> tuple[str, Severity]:
        """Trade lock held. The late leg has written its position itself (under its position lock): update what
        the flow could not (the trade's stop / targets when no other broker applied the plan, its status).
        Returns (HTML message, severity)."""
        trade = await self.db.get_trade(leg.trade_id)
        if trade is None:
            raise KeyError(f"trade {leg.trade_id} not found")
        positions = await self.db.broker_positions(trade.id)
        ok = outcome.kind in ("ok", "partial")
        update: dict[str, Any] = {}
        if ok and plan.action is ActionType.MOVE_SL:
            new_sl = plan.new_stop_loss if plan.new_stop_loss is not None else trade.plan.entry_price
            if new_sl is not None and trade.current_stop_loss != new_sl:
                update["current_stop_loss"] = new_sl
        if ok and plan.action is ActionType.MOVE_TP and list(trade.current_take_profits) != list(plan.take_profits):
            update["current_take_profits"] = list(plan.take_profits)
        if positions and trade.status in ACTIVE_TRADE:
            status = rollup_status(positions)
            if self._has_late_open_leg(trade.id) and status not in ACTIVE_TRADE and trade.status is TradeStatus.OPENING:
                status = TradeStatus.OPENING        # another broker's open is still in flight: it decides
            if status is not trade.status:
                update["status"] = status
        if update:
            trade = await self.db.update_trade(trade.id, **update)
        lines = [f"• {outcome.text}"]
        if update.get("status") is TradeStatus.CLOSED:
            lines.append("• İşlem kapandı.")
        elif update.get("status") is TradeStatus.CANCELLED:
            lines.append("• İşlem iptal edildi.")
        await self._log("manage_late_done", {"trade_id": trade.id, "broker": leg.broker, "kind": outcome.kind,
                                             "action": plan.action.value, "text": outcome.text,
                                             "status": trade.status.value})
        if outcome.kind == "ok":
            icon, severity = "✅", Severity.INFO
        elif outcome.kind in ("skipped", "unsupported", "filtered"):
            icon, severity = "ℹ️", Severity.INFO
        elif outcome.kind == "partial":
            icon, severity = "⚠️", Severity.ERROR
        else:
            icon, severity = "🚨", Severity.ERROR
        return f"{icon} <b>{esc(leg.label)}</b> — {esc(leg.broker)} geç yanıt verdi\n" + "\n".join(lines), severity

    async def _management_leg_failed(self, plan: ManagementPlan, trade_id: int, outcome: BrokerOutcome) -> None:
        """Hook: one broker leg of a management plan ended in an error (``outcome.kind == "error"``), also a late one
        when it finally answers. The owner has been told already (by the leg). A failed close / cancel that ends the
        trade needs nothing here: the leg has remembered it on the position (:meth:`_want_close`) and the monitor
        tries it again (Monitor._retry_close)."""
        return None

    def _has_late_open_leg(self, trade_id: int) -> bool:
        """A broker of this trade has not answered its open yet (a late leg is in flight)."""
        return any(tid == trade_id for tid, _broker in self._late_legs)

    def _late_manage_queued(self, trade_id: int, broker: str) -> bool:
        """A management leg of this optional broker's position missed its grace and has not been booked yet (it books
        the trade's roll-up itself, see :meth:`_late_manage_done`)."""
        return bool(self._late_manages.get((trade_id, broker)))

    @staticmethod
    def _ends_trade(kind: ActionType, close_fraction: float | None) -> bool:
        """A cancel, or a close of the whole position: after it the trader's trade is over."""
        return kind is ActionType.CANCEL or (
            kind is ActionType.CLOSE and (close_fraction is None or close_fraction >= 0.999))

    def _late_legs_of(self, trade_id: int) -> list[_LateLeg]:
        return [leg for (tid, _name), leg in self._late_legs.items() if tid == trade_id]

    @staticmethod
    def _late_close_note(brokers: list[str]) -> str:
        """HTML (leading space) for a result text: the trade has no position to close, but ``brokers`` have not
        answered its open yet and were marked by :meth:`_close_late_legs`. Empty without such brokers."""
        if not brokers:
            return ""
        return (f" ⏳ {', '.join(esc(n) for n in brokers)}: bu işlemin açılışına henüz yanıt vermedi; açılırsa "
                "hemen kapatılacak.")

    def _close_late_legs(self, trade_id: int | None, why: str, brokers: Collection[str] = ()) -> list[str]:
        """Mark the late legs of a trade (None: of every trade): whatever they still open is closed at once
        when they answer (see :meth:`_book_late_leg`). ``brokers``: only those accounts' legs (empty: every
        account). Returns "broker" names marked."""
        marked: list[str] = []
        for (tid, name), leg in self._late_legs.items():
            if (trade_id is None or tid == trade_id) and (not brokers or name in brokers):
                leg.close_on_arrival = leg.close_on_arrival or why
                marked.append(name)
        return marked

    async def _held_close(self, plan: ManagementPlan, trade: TradeRecord, pos: BrokerPosition,
                          broker: Broker) -> BrokerOutcome | None:
        """``tp_at_r_from``: the trader's close of the whole position (his message - never the owner's /pozkapat or
        closing every trade, which carry no source message or name their accounts) while ``pos`` is at least that many
        R in profit is not followed: the position waits for its fixed target or its stop. None: close as usual (also
        when the price cannot be read)."""
        basis = (pos.data or {}).get(FIXED_TP)
        if (plan.action is not ActionType.CLOSE or not isinstance(basis, dict) or not basis.get("from")
                or plan.brokers or not plan.source_message_ids or pos.status is not PositionStatus.OPEN
                or (plan.close_fraction is not None and plan.close_fraction < 0.999)):
            return None
        target = fixed_r_on(pos, basis)
        if target is None:
            return None         # (no target of his was moved there: nothing to wait for)
        quote = await self._live_quote(broker, trade)
        r = position_r(pos, basis, quote) if quote is not None else None
        if r is None or not (float(basis["from"]) - 1e-9 <= r < float(basis["r"])):
            return None
        new = pos.model_copy(deep=True)
        new.data[CLOSE_HELD] = {"at": self._now().isoformat(), "r": round(r, 4), "plan_id": plan.plan_id}
        await self.db.save_broker_position(trade.id, new)
        stop = fmt_price(pos.stop_loss) if pos.stop_loss is not None else "yok"
        text = (f"{esc(pos.broker)}: trader kapattı ama pozisyon +{fmt.fmt_number(round(r, 2))}R; KAPATILMADI, "
                f"{fmt.fmt_number(basis['r'])}R hedefi ({fmt_price(target)}) ya da stop ({stop}) bekleniyor")
        await self._log("close_held", {"trade_id": trade.id, "broker": pos.broker, "r": r, "target": target})
        return BrokerOutcome(pos.broker, "ok", text, new, held=True)

    async def _live_quote(self, broker: Broker, trade: TradeRecord) -> Quote | None:
        try:
            sym = await broker.resolve_symbol(trade.plan.base_asset, trade.plan.quote_asset, trade.plan.market_type)
            return await broker.get_quote(sym) if sym is not None else None
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.warning("%s: live quote for %s was cancelled without a cancel request", broker.name,
                           trade.plan.base_asset)
            return None
        except Exception as exc:
            logger.debug("%s: no live quote for %s: %s", broker.name, trade.plan.base_asset, exc)
            return None

    async def _want_close(
        self, trade: TradeRecord, pos: BrokerPosition, plan: ManagementPlan, *, failed: str | None = None,
        due_in: float | None = None, unknown: bool = False,
    ) -> BrokerPosition:
        """Remember on the stored position that the bot wants it closed / its pending entry cancelled (the trader's
        trade is over): before the request is sent (``failed`` None) and when it has not worked (``failed``: why).
        The monitor tries it again from then on (Monitor._retry_close); the position counts as ended for the
        trade checks meanwhile (:meth:`_closing`). ``due_in``: the monitor's own try is due only this many seconds
        from now (a task of the engine is about to send it). ``unknown``: the failed try went out and its answer was
        lost - it may have worked (kept in the wish as "unknown": Monitor._close_wish_done words the end so).
        Returns the position with the wish. Never raises."""
        now = self._now()
        wish = dict(close_wanted(pos) or {})        # an earlier wish keeps its start and its count
        wish.setdefault("since", now.isoformat())
        wish["plan_id"] = plan.plan_id
        wish["why"] = plan.summary_tr or plan.action.value
        failures = int(wish.get("attempts") or 0)
        if failed is not None:
            failures += 1
            wish.update(last_error=failed[:500], last_try=now.isoformat())
            if unknown:
                wish["unknown"] = True
        wish["attempts"] = failures
        delay = close_retry_delay(failures) if due_in is None else due_in
        wish["next_at"] = (now + timedelta(seconds=delay)).isoformat()
        wish.pop("held", None)
        new = pos.model_copy(deep=True)
        new.data[CLOSE_WANTED] = wish
        new.data.pop(MANAGE_WANTED, None)       # (a stop / target / partial close still owed to it no longer matters)
        try:
            await self.db.save_broker_position(trade.id, new)
        except Exception:
            logger.exception("Close wish of %s trade #%s could not be stored", pos.broker, trade.id)
        return new

    @staticmethod
    def _close_failed_text(name: str, pos: BrokerPosition, reason: str, *, unknown: bool = False) -> str:
        """HTML: a close / cancel that ends the trade did not work on this broker (the monitor retries it).
        ``unknown``: its request went out (or may have) and the answer was lost: it may have worked - never "could not
        be closed / cancelled"."""
        if unknown:
            if pos.status is PositionStatus.PENDING:
                what = "iptal isteğinin sonucu alınamadı; bekleyen girişin iptal edilip edilmediği"
                end = "iptal edilince"
            else:
                what, end = "kapatma emrinin sonucu alınamadı; pozisyonun kapanıp kapanmadığı", "kapanınca"
            return (f"{esc(name)}: {what} bilinmiyor (<code>{esc(reason)}</code>); bot {esc(name)} hesabını her "
                    f"kontrolde okuyup gerekirse yeniden deneyecek ve {end} haber verecek")
        what = "bekleyen giriş iptal edilemedi" if pos.status is PositionStatus.PENDING else "pozisyon kapatılamadı"
        return f"{esc(name)}: {what} (<code>{esc(reason)}</code>); bot her kontrolde yeniden deneyecek"

    # ------------------------------------------------------------------ changes the bot still owes a position
    @staticmethod
    def _keepable(plan: ManagementPlan, pos: BrokerPosition) -> bool:
        """A change that can be owed to ``pos`` and applied later (MANAGE_WANTED): a stop / target move, and a partial
        close of a filled position. (A close or cancel of the whole trade is a close wish instead, see _want_close; a
        partial close of an entry that has not filled is skipped, as it would be now.)"""
        if plan.action in (ActionType.MOVE_SL, ActionType.MOVE_TP):
            return True
        frac = plan.close_fraction if plan.close_fraction is not None else 1.0
        return (plan.action is ActionType.CLOSE and frac < 0.999 and pos.status is PositionStatus.OPEN
                and pos.remaining_quantity > 0)

    @staticmethod
    def _reduce_target(pos: BrokerPosition, frac: float, wish: dict[str, Any] | None = None) -> float:
        """The size that is to stay open once ``frac`` of the position is closed: of what is open now or - while an
        earlier partial close is still owed to it (``wish``, default: its MANAGE_WANTED "reduce") - of what that one
        leaves. A second try never closes the same part twice.
        While a venue read showed less open on an exchange account than the record (VENUE_BELOW_RECORD: an earlier
        close went through, its answer lost and not booked yet), what is open is at most what the venue showed then
        (plus what the record has grown by since, e.g. the rest of the entry filled): a partial close sized from the
        venue that does not get through now and is owed keeps that size, whichever way it failed (refused, no answer,
        held, cut off, not connected) - never one worked out from the record that the venue has reached already."""
        base = pos.remaining_quantity
        owed = (wish if wish is not None else (manage_wanted(pos) or {})).get("reduce")
        if isinstance(owed, dict):
            try:
                base = min(base, max(0.0, float(owed.get("to"))))
            except (TypeError, ValueError):
                pass
        below = (pos.data or {}).get(VENUE_BELOW_RECORD)
        if isinstance(below, dict):
            try:
                venue = float(below.get("venue"))
            except (TypeError, ValueError):
                venue = math.nan
            if math.isfinite(venue):
                try:
                    grown = max(0.0, pos.remaining_quantity - float(below.get("record")))
                except (TypeError, ValueError):
                    grown = 0.0
                base = min(base, max(0.0, venue) + (grown if math.isfinite(grown) else 0.0))
        return max(0.0, base * (1.0 - frac))

    def _owe(self, trade: TradeRecord, pos: BrokerPosition, plan: ManagementPlan, wish: dict[str, Any],
             *, to: float | None = None) -> None:
        """Put the change of ``plan`` into ``wish`` (the MANAGE_WANTED of ``pos``): the latest stop / targets replace
        older ones (kept as the trader gave them: a price in the signal's scale, or "to the entry"; this broker's scale
        and offset are applied when it is applied), a partial close lowers the size that is to stay open (``to``: that
        size, when the caller has worked it out already - e.g. from the venue's size)."""
        label = f"#{trade.id} {trade.plan.base_asset} {trade.plan.side.value.upper()}: "
        item: dict[str, Any] = {"plan_id": plan.plan_id,
                                "what": (plan.summary_tr or plan.action.value).removeprefix(label)}
        if plan.action is ActionType.MOVE_SL:
            wish["sl"] = {**item, "to_entry": bool(plan.move_sl_to_entry), "price": plan.new_stop_loss}
        elif plan.action is ActionType.MOVE_TP:
            wish["tp"] = {**item, "levels": [[tp.price, tp.close_fraction] for tp in plan.take_profits]}
        elif plan.action is ActionType.CLOSE:
            frac = plan.close_fraction if plan.close_fraction is not None else 1.0
            prev = wish.get("reduce")
            wish["reduce"] = {**item, "to": to if to is not None else self._reduce_target(pos, frac, wish)}
            if isinstance(prev, dict) and prev.get(_LOST_AT):
                # (an earlier partial close of it whose answer was lost is still held: a merged one keeps that hold)
                wish["reduce"][_LOST_AT] = prev[_LOST_AT]

    def _lost_hold_left(self, item: object) -> float:
        """Seconds the owed partial close ``item`` (MANAGE_WANTED "reduce") is still held because an earlier try of
        it on a MetaTrader-family account lost its answer (_LOST_REDUCE_HOLD_SEC after _LOST_AT); 0 when not held."""
        if not isinstance(item, dict):
            return 0.0
        at = _when(item.get(_LOST_AT))
        if at is None:
            return 0.0
        return max(0.0, _LOST_REDUCE_HOLD_SEC - (self._now() - at).total_seconds())

    async def _want_manage(
        self, trade: TradeRecord, pos: BrokerPosition, plan: ManagementPlan, *, failed: str | None,
        to: float | None = None, lost_hold: bool = False,
    ) -> BrokerPosition:
        """Remember on the stored position that the change of ``plan`` could not be applied to it now (``failed``:
        why; None: the broker is not connected). The bot applies it after the next successful venue sync of the
        position and when the broker connects (:meth:`_owed_after_connect`); only its own later tries that fail are
        counted and spaced out (CLOSE_RETRY_BACKOFF_SEC, see :meth:`_apply_owed`): the trader's newest instruction is
        always tried at the first chance. ``lost_hold``: a partial close on a MetaTrader-family account whose answer
        was lost - its retry is held _LOST_REDUCE_HOLD_SEC (see _LOST_AT). Returns the position with the wish. Never
        raises."""
        now = self._now()
        wish = dict(manage_wanted(pos) or {})
        wish.setdefault("since", now.isoformat())
        self._owe(trade, pos, plan, wish, to=to)
        if lost_hold and isinstance(wish.get("reduce"), dict):
            wish["reduce"][_LOST_AT] = now.isoformat()
        if failed is not None:
            wish.update(last_error=failed[:500], last_try=now.isoformat())
        wish["attempts"] = int(wish.get("attempts") or 0)
        wish["next_at"] = now.isoformat()
        hold = self._lost_hold_left(wish.get("reduce"))
        if hold > 0 and not any(isinstance(wish.get(k), dict) for k in _OWED_PARTS if k != "reduce"):
            # (only the held partial close is owed: nothing is due before the hold ends; an owed stop / target move
            # keeps the wish due at once and _apply_owed skips the held part)
            wish["next_at"] = (now + timedelta(seconds=hold)).isoformat()
        wish.pop("told", None)          # (a new instruction: a failed later try is told once more)
        new = pos.model_copy(deep=True)
        new.data[MANAGE_WANTED] = wish
        try:
            await self.db.save_broker_position(trade.id, new)
        except Exception:
            logger.exception("Owed change of %s trade #%s could not be stored", pos.broker, trade.id)
        await self._log("manage_owed", {"trade_id": trade.id, "broker": pos.broker, "action": plan.action.value,
                                        "error": failed, "wish": wish})
        return new

    @staticmethod
    def _owed_text(name: str, reason: str | None, why: str | None = None, *, hold: bool = False) -> str:
        """HTML: a stop / target move or a partial close could not be applied to this broker now and is owed to it
        (``reason`` None: the broker is not connected). ``why`` (BrokerOutcome.deferred_why) words what happened:
        no answer, a refusal, or another error. ``hold``: a partial close held after a lost answer (_LOST_AT): with
        ``why`` "no_answer" its own answer was lost; otherwise it was merged into such a held one and not sent."""
        if hold and reason is not None:
            if why == "no_answer":
                return (f"{esc(name)}: <code>{esc(reason)}</code>; {esc(name)} hesabından yanıt alınamadı, kısmi "
                        "kapatmanın gerçekleşip gerçekleşmediği şimdi bilinmiyor. Bot yaklaşık bir dakika bekleyip "
                        "pozisyonu yeniden okuyacak; kapanmamış kısım varsa yeniden deneyecek ve sonucu bildirecek")
            return (f"{esc(name)}: <code>{esc(reason)}</code>; bu kapatma bekleyen kısmi kapatmaya eklendi. Bot "
                    "önceki emrin sonucunu görmek için yaklaşık bir dakika bekleyip pozisyonu yeniden okuyacak, sonra "
                    "yalnızca kapanması gereken kısmı kapatıp sonucu bildirecek")
        if reason is None:
            return (f"{esc(name)}: broker bağlı değil; değişiklik şimdi uygulanamadı. {esc(name)} bağlanınca bot "
                    "uygulayacak ve haber verecek")
        if why == "no_answer":
            return (f"{esc(name)}: <code>{esc(reason)}</code>; {esc(name)} hesabından yanıt alınamadı, değişiklik "
                    "şimdi doğrulanamadı. Bot yeniden deneyecek ve uygulayınca haber verecek")
        if why == "refused":
            return (f"{esc(name)}: <code>{esc(reason)}</code>; {esc(name)} değişikliği reddetti. Bot sonraki "
                    "kontrollerde yeniden deneyecek ve uygulayınca haber verecek")
        return (f"{esc(name)}: <code>{esc(reason)}</code>; değişiklik şimdi uygulanamadı. Bot sonraki kontrollerde "
                "yeniden deneyecek ve uygulayınca haber verecek")

    @staticmethod
    def _owed_follows(owed: list[BrokerOutcome], also: str) -> list[str]:
        """HTML parts of a management headline for the brokers a change is owed to, by why it was not applied now
        (BrokerOutcome.deferred_why, worded as in :meth:`_owed_text`). ``also``: " da" when it was applied elsewhere."""
        by: dict[str, list[str]] = {}
        for o in owed:
            by.setdefault(o.deferred_why or "error", []).append(o.broker)
        parts: list[str] = []
        for why in ("not_connected", "no_answer", "refused", "error"):
            names = list(dict.fromkeys(by.get(why, [])))
            if not names:
                continue
            one = len(names) == 1
            if why == "not_connected":
                parts.append(f"{_names(names)} bağlanınca {'ona' if one else 'onlara'}{also} uygulanacak")
            elif why == "no_answer":
                parts.append(f"{_names(names)} hesab{'ından' if one else 'larından'} yanıt alınamadı; bot yeniden "
                             "deneyecek")
            elif why == "refused":
                parts.append(f"{_names(names)} reddetti; bot sonraki kontrollerde yeniden deneyecek")
            else:
                parts.append(f"{_names(names)}: bot sonraki kontrollerde yeniden deneyecek")
        return parts

    @staticmethod
    def _without_owed(pos: BrokerPosition, part: str) -> BrokerPosition:
        """``pos`` without the ``part`` of its MANAGE_WANTED (without the whole wish when nothing is left)."""
        wish = (pos.data or {}).get(MANAGE_WANTED)
        if not isinstance(wish, dict) or part not in wish:
            return pos
        new = pos.model_copy(deep=True)
        rest = {k: v for k, v in wish.items() if k != part}
        if any(k in rest for k in _OWED_PARTS):
            new.data[MANAGE_WANTED] = rest
        else:
            new.data.pop(MANAGE_WANTED, None)
        return new

    def _owed_done(self, pos: BrokerPosition, plan: ManagementPlan) -> BrokerPosition:
        """``plan`` has just been applied to ``pos``: an older change of the same kind still owed to it is superseded
        (a stop, the targets: the newer ones are in place) or done (a partial close: this close counted it)."""
        part = _OWED_PART.get(plan.action)
        return self._without_owed(pos, part) if part is not None else pos

    @staticmethod
    def _owed_what(wish: dict[str, Any]) -> str:
        """Plain text: the instructions a MANAGE_WANTED holds ("stop 1.162 (giriş) seviyesine çekilecek; ...")."""
        return "; ".join(str(wish[k].get("what") or k) for k in _OWED_PARTS if isinstance(wish.get(k), dict))

    @staticmethod
    def _min_close(pos: BrokerPosition) -> float:
        """The smallest size a close of this position can take (its volume step / minimum where its adapter keeps
        them): an owed partial close with less than this still above its target is done."""
        d = pos.data or {}
        sizes: list[float] = []
        for key in ("volume_step", "volume_min", "qty_step", "min_qty"):
            try:
                size = float(d.get(key) or 0.0)
            except (TypeError, ValueError):
                continue
            if math.isfinite(size) and size > 0:
                sizes.append(size)
        return max(sizes) * (1.0 - 1e-9) if sizes else 1e-9

    def _owed_plan(
        self, trade: TradeRecord, pos: BrokerPosition, part: str, item: dict[str, Any], *, held: float | None = None
    ) -> tuple[ManagementPlan | None, float | None, str | None]:
        """(plan that applies an owed ``part`` to ``pos``, the size a partial close closes down to, None) - or (None,
        None, what to tell) when there is nothing left to send for it (a partial close that is done already).
        ``held``: the size the venue holds when it is below the record (see :meth:`_venue_reduce_check`): a partial
        close is then of what is above the target there."""
        base: dict[str, Any] = {
            "plan_id": str(item.get("plan_id") or uuid.uuid4().hex[:10]), "trade_id": trade.id,
            "source_chat_id": trade.plan.source_chat_id, "summary_tr": str(item.get("what") or ""),
            "created_at": self._now(),
        }
        if part == "sl":
            price = item.get("price")
            return ManagementPlan(action=ActionType.MOVE_SL, new_stop_loss=None if price is None else float(price),
                                  move_sl_to_entry=bool(item.get("to_entry")), **base), None, None
        if part == "tp":
            levels = [TakeProfit(price=float(px), close_fraction=float(fr)) for px, fr in item.get("levels") or []]
            if not levels:
                return None, None, None
            return ManagementPlan(action=ActionType.MOVE_TP, take_profits=levels, **base), None, None
        try:
            target = max(0.0, float(item.get("to")))
        except (TypeError, ValueError):
            return None, None, None
        if pos.status is not PositionStatus.OPEN or pos.remaining_quantity <= 0:
            return None, None, None
        now_open = held if held is not None and held > 0 else pos.remaining_quantity
        left = now_open - target
        if left < self._min_close(pos):
            return None, None, f"kısmi kapatma tamam (kalan {_qty(now_open)})"
        # (close_fraction only words the plan; the size comes from the target. Below 1: never a close of the trade)
        frac = min(0.99, left / now_open)
        return ManagementPlan(action=ActionType.CLOSE, close_fraction=frac, **base), target, None

    async def _venue_reduce_check(
        self, trade: TradeRecord, pos: BrokerPosition
    ) -> tuple[Literal["send", "gone", "hold", "wait"], float | None, str | None]:
        """Before a partial close that is still owed to ``pos`` (MANAGE_WANTED "reduce") is sent again. An exchange
        account (ccxt) closes by size and its sync does not re-read the open size (it only notices a flat venue), so
        an earlier try whose answer was lost may have gone through while the record still shows the old size: such a
        close is never sent again unless the venue shows that the earlier try did not execute. Returns (verdict, the
        size the venue holds, why):
          "send"  not an exchange account (its sync reads the open size), or the venue holds the bot's whole record;
          "gone"  the venue holds less than the record: an earlier try went through (fully or partly) - never resent;
          "hold"  cannot tell now (the venue size cannot be read, or another trade of the bot holds the same venue
                  position, see Monitor._shared_venue_doubt): nothing is sent, tried again later;
          "wait"  the venue shows nothing in this direction: the next venue read settles it (as for a close retry);
                  or it holds the whole record while the adapter still looks for an earlier close of ours whose answer
                  was lost (``_UNCONFIRMED_CLOSES`` without an order id): a venue read cannot rule out that it executes
                  after the read, so nothing is sent until the adapter has booked it (then the record shows what is
                  left) or found that it never reached the venue. Not a failed try; ``why`` says so.
        Never raises (a real cancellation excepted)."""
        broker = self._broker(pos.broker)
        if broker is None or not is_live_ccxt(broker) or pos.status is not PositionStatus.OPEN:
            return "send", None, None
        if int((pos.data or {}).get(VENUE_FLAT_SEEN) or 0) > 0:
            return "wait", None, None
        try:
            doubt = await self.monitor._shared_venue_doubt(broker, trade, pos)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            doubt = "borsadaki miktar okunamadı (istek yarıda kaldı)"
        except Exception:
            logger.exception("%s: shared venue check of %s failed", pos.broker, pos.broker_symbol)
            doubt = "borsadaki miktar okunamadı"
        if doubt is not None:
            return "hold", None, doubt
        size = await self._venue_size(broker, pos)
        if size is None:
            return "hold", None, ("borsadaki pozisyon miktarı okunamadı; önceki kapatma emrinin gerçekleşip "
                                  "gerçekleşmediği bilinmiyor")
        tol = self._venue_tol(pos)
        if size < tol:
            return "wait", size, None
        if size < pos.remaining_quantity - tol:
            return "gone", size, None
        if self._lost_close_held(pos):
            return "wait", size, ("önceki kapatma emrinin sonucu henüz bilinmiyor (yanıtı alınamadı, bot borsada "
                                  "arıyor)")
        return "send", size, None

    @staticmethod
    def _lost_close_held(pos: BrokerPosition) -> bool:
        """The exchange adapter still holds a close of ours whose request got no answer and that the venue has not
        shown yet (``_UNCONFIRMED_CLOSES`` entry without an order id): it may still execute."""
        held = (pos.data or {}).get(_UNCONFIRMED_CLOSES)
        return isinstance(held, list) and any(isinstance(u, dict) and not u.get("order_id") for u in held)

    def _lost_hold_again(self, pos: BrokerPosition) -> BrokerPosition:
        """``pos`` with its owed partial close held again from now (_LOST_AT): a retry of it lost its answer too."""
        wish = (pos.data or {}).get(MANAGE_WANTED)
        if not isinstance(wish, dict) or not isinstance(wish.get("reduce"), dict):
            return pos
        new = pos.model_copy(deep=True)
        new.data[MANAGE_WANTED] = {**wish, "reduce": {**wish["reduce"], _LOST_AT: self._now().isoformat()}}
        return new

    @staticmethod
    def _lost_wait_over(pos: BrokerPosition) -> BrokerPosition:
        """``pos`` without the 'told' flag of a long wait for an earlier lost close (the wait has ended)."""
        wish = (pos.data or {}).get(MANAGE_WANTED)
        if not isinstance(wish, dict) or _LOST_WAIT_TOLD not in wish:
            return pos
        new = pos.model_copy(deep=True)
        new.data[MANAGE_WANTED] = {k: v for k, v in wish.items() if k != _LOST_WAIT_TOLD}
        return new

    async def _lost_wait_notice(
        self, trade: TradeRecord, pos: BrokerPosition, item: dict[str, Any], why: str
    ) -> BrokerPosition:
        """An owed partial close on an exchange account is not sent because the adapter still holds an earlier close
        of ours whose answer was lost (:meth:`_venue_reduce_check` "wait" with ``why``). The safe wait goes on; once it
        has lasted _LOST_WAIT_NOTICE_SEC since the change was first owed, the owner is told once (no retry count, no
        back-off). Returns ``pos`` with the flag that says so (stored by the caller). Never raises (a real
        cancellation excepted)."""
        wish = (pos.data or {}).get(MANAGE_WANTED)
        if not isinstance(wish, dict) or wish.get(_LOST_WAIT_TOLD):
            return pos
        since = _when(wish.get("since"))
        if since is None or (self._now() - since).total_seconds() < _LOST_WAIT_NOTICE_SEC:
            return pos
        new = pos.model_copy(deep=True)
        new.data[MANAGE_WANTED] = {**wish, _LOST_WAIT_TOLD: True}
        held = (pos.data or {}).get(_UNCONFIRMED_CLOSES)
        never = isinstance(held, list) and all(
            int(u.get("misses") or 0) == 0 for u in held if isinstance(u, dict) and not u.get("order_id"))
        found = ("borsada aranamıyor (sorgulara yanıt yok)" if never else "bot onu borsada henüz bulamadı")
        name = esc(pos.broker)
        label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} {name}"
        what = str(item.get("what") or "kısmi kapatma")
        try:
            await self._log("manage_owed_lost_wait", {"trade_id": trade.id, "broker": pos.broker, "why": why,
                                                      "since": wish.get("since"), "to": item.get("to")})
            await self._notify(
                f"⚠️ {label}: bekleyen kısmi kapatma ({esc(what)}) hâlâ gönderilmedi: önceki kapatma emrinin sonucu "
                f"bilinmiyor ve {found}. Bot emri bulana ya da borsaya ulaşmadığını görene kadar göndermeyecek; "
                f"{name} hesabını kontrol edin, gerekirse elle kapatın.", Severity.WARNING)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
        except Exception:
            logger.exception("Long-wait notice of %s trade #%s could not be sent", pos.broker, trade.id)
        return new

    async def _venue_size(self, broker: Any, pos: BrokerPosition) -> float | None:
        """The size an exchange account's venue holds for ``pos`` (its adapter's public ``venue_position_size``),
        bounded to READ_TIMEOUT_SEC; None when it cannot be read. Never raises (a real cancellation excepted)."""
        read = getattr(broker, "venue_position_size", None)     # (the exchange adapter's public read)
        if read is None:
            return None
        try:
            return await asyncio.wait_for(read(pos.broker_symbol, pos.side), READ_TIMEOUT_SEC)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
        except Exception:
            logger.exception("%s: venue size of %s could not be read", pos.broker, pos.broker_symbol)
        return None

    async def _venue_others(self, trade: TradeRecord, pos: BrokerPosition) -> float:
        """What the bot's other active positions hold in the same venue position as ``pos`` (same exchange account,
        symbol and direction: one venue position, see Monitor._shared_venue_doubt), by their records; 0 when none (or
        when they cannot be read)."""
        symbol = (pos.broker_symbol or "").strip().upper()
        try:
            rows = await self.db.active_broker_positions()
        except Exception:
            logger.exception("Positions sharing %s %s could not be read", pos.broker, pos.broker_symbol)
            return 0.0
        return sum(p.remaining_quantity for tid, p in rows
                   if tid != trade.id and p.broker == pos.broker and p.side is pos.side and not is_virtual_pending(p)
                   and p.status is PositionStatus.OPEN and (p.broker_symbol or "").strip().upper() == symbol)

    def _venue_tol(self, pos: BrokerPosition) -> float:
        """How far a venue's size may be from the record and still count as the same."""
        return max(self._min_close(pos) / 2, abs(pos.remaining_quantity) * 1e-6)

    def _venue_seen(self, pos: BrokerPosition, size: float | None) -> BrokerPosition:
        """``pos`` after a read of its venue that gave ``size``: with VENUE_BELOW_RECORD when the venue held less than
        the record (above nothing: that is a flat venue, settled by the next read), without it when it held the
        record. Unchanged (the same object) when ``size`` is None or nothing changes."""
        if size is None:
            return pos
        tol = self._venue_tol(pos)
        below = tol <= size < pos.remaining_quantity - tol
        had = isinstance((pos.data or {}).get(VENUE_BELOW_RECORD), dict)
        if not below and (not had or size < tol):
            return pos
        new = pos.model_copy(deep=True)
        if below:
            new.data[VENUE_BELOW_RECORD] = {"venue": size, "record": pos.remaining_quantity,
                                            "at": self._now().isoformat()}
        else:
            new.data.pop(VENUE_BELOW_RECORD, None)
        return new

    def _reduce_gone_text(self, trade: TradeRecord, pos: BrokerPosition, what: str, size: float) -> str:
        """HTML: an owed partial close is not sent again, the venue shows that an earlier try went through."""
        label = f"#{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} {esc(pos.broker)}"
        return (f"⚠️ {label}: bekleyen kısmi kapatma ({esc(what)}): önceki kapatma emri borsada gerçekleşmiş "
                f"görünüyor (borsada {_qty(size)} açık, kayıtta {_qty(pos.remaining_quantity)}); tekrar "
                f"gönderilmedi, {esc(pos.broker)} hesabını kontrol edin.")

    async def _reduce_short(
        self, plan: ManagementPlan, trade: TradeRecord, before: BrokerPosition, new: BrokerPosition, target: float,
        after: float | None, *, retry: bool,
    ) -> BrokerOutcome:
        """A partial close on an exchange account that is to end at ``target`` did not get there: the record shows
        more and the venue holds ``after`` (None: it could not be read). Its adapter may have booked an earlier close
        of ours that went through only now and sent nothing new, or the venue executed less. Never counted as done:
        the rest stays owed to the position with this target (MANAGE_WANTED) and is sent after the next venue read
        (Monitor -> _owed_tick -> _apply_owed), which also tells the owner when it is done. ``retry``: an owed change
        the bot is applying itself (:meth:`_apply_owed` keeps it owed and books the try). The position ``new`` is
        stored."""
        name = new.broker
        said = new.error if new.error and new.error != before.error else None
        if after is not None:
            core = (f"kısmi kapatma henüz tamamlanmadı: borsada {_qty(after)} açık, bu talimatla {_qty(target)} açık "
                    "kalmalı")
            then = f"Bot {esc(name)} hesabını yeniden okuyup kalan kısmı kapatacak ve bitince haber verecek"
        else:
            core = (f"kısmi kapatmanın sonucu doğrulanamadı: borsadaki miktar şimdi okunamadı, bu talimatla "
                    f"{_qty(target)} açık kalmalı")
            then = f"Bot {esc(name)} hesabını yeniden okuyup gerekirse kalan kısmı kapatacak ve sonucu bildirecek"
        if said:
            core += f" (<code>{esc(said)}</code>)"
        await self._log("manage_reduce_short", {"trade_id": trade.id, "broker": name, "target": target,
                                                 "venue": after, "stored": new.remaining_quantity, "error": said,
                                                 "retry": retry})
        if protection_problem(new) is not None:
            await self._report_position_problem(trade, new, before.error)
        elif said:
            self.monitor.note_alerted(trade.id, new)        # (the adapter's words are in this line)
        if retry:
            await self.db.save_broker_position(trade.id, new)
            return BrokerOutcome(name, "error", f"{esc(name)}: {core}", new)
        stored = await self._want_manage(
            trade, new, plan, to=target,
            failed=f"kısmi kapatma tamamlanmadı (borsada {_qty(after)}, hedef {_qty(target)})")
        text = f"{esc(name)}: {core}. {then}"
        await self._notify(f"#{trade.id} {text}", Severity.ERROR)
        return BrokerOutcome(name, "error", text, stored, deferred=True, deferred_why="error")

    async def _apply_owed(
        self, trade: TradeRecord, pos: BrokerPosition
    ) -> tuple[BrokerPosition, list[str], str | None]:
        """Apply what the bot still owes ``pos`` (MANAGE_WANTED): the latest stop (its own entry price for "to the
        entry") and the latest targets, in this broker's price scale and with its offset (setting the same levels
        again is harmless), and a partial close down to the size that is to stay open (only what is still above it
        is closed: never twice). The caller has just read the venue (or has just got the position from it) and holds
        the lock the position is written under. Returns (stored position with what is still owed, what was done as
        HTML texts, why the rest could not be done or None). A failed try is counted; the next one is due
        CLOSE_RETRY_BACKOFF_SEC later. Nothing is told here - except that a partial close on an exchange account is
        dropped because the venue shows an earlier try went through (:meth:`_venue_reduce_check`): told at once, it
        is never tried again."""
        name = pos.broker
        own = f"{esc(name)}: "
        cur = pos
        done: list[str] = []
        problem: str | None = None
        held = False
        for part in _OWED_PARTS:
            item = ((cur.data or {}).get(MANAGE_WANTED) or {}).get(part)
            if not isinstance(item, dict) or cur.status not in ACTIVE_POSITION:
                continue
            venue: float | None = None          # the venue's size, when it is below the record
            if part == "reduce" and self._lost_hold_left(item) > 0:
                # A MetaTrader-family account: an earlier try lost its answer and may still execute; nothing is sent
                # before the hold ends (the venue reads after it show what happened). Not a failed try.
                continue
            if part == "reduce":
                # An exchange account: the earlier try may have gone through (lost answer); the venue decides.
                verdict, size, why = await self._venue_reduce_check(trade, cur)
                if verdict == "wait":
                    if why is not None:
                        cur = await self._lost_wait_notice(trade, cur, item, why)
                    else:
                        cur = self._lost_wait_over(cur)
                    continue            # (the next venue read settles it: not a failed try)
                cur = self._lost_wait_over(cur)
                if verdict == "hold":
                    held = True
                    problem = problem or f"kısmi kapatma emri gönderilmedi: {esc(why or '')}"
                    continue
                cur = self._venue_seen(cur, size)
                if verdict == "gone" and size is not None:
                    try:
                        target: float | None = max(0.0, float(item.get("to")))
                    except (TypeError, ValueError):
                        target = None
                    if target is None or size - target < self._min_close(cur):
                        # The venue holds no more than the size that is to stay open: the earlier try went through
                        # (the record is behind). Never sent again; told at once.
                        what = str(item.get("what") or "kısmi kapatma")
                        await self._log("manage_owed_reduce_gone", {
                            "trade_id": trade.id, "broker": name, "venue": size, "stored": cur.remaining_quantity,
                            "to": item.get("to")})
                        await self._notify(self._reduce_gone_text(trade, cur, what, size), Severity.WARNING)
                        cur = self._without_owed(cur, part)
                        continue
                    # An earlier try went through only in part, or a later partial close was merged into this one
                    # (its target is lower): only what the venue holds above the target is closed, never more.
                    venue = size
            plan, reduce_to, nothing = self._owed_plan(trade, cur, part, item, held=venue)
            if plan is None:
                if nothing:
                    done.append(nothing)
                cur = self._without_owed(cur, part)
                continue
            outcome = await self._manage_position(plan, trade, cur, retry=True, reduce_to=reduce_to, venue=venue)
            if outcome.position is not None:
                cur = outcome.position          # (stored by _manage_position; an applied part is no longer owed)
            if outcome.kind in ("ok", "partial", "skipped"):
                done.append(outcome.text.removeprefix(own))
                cur = self._without_owed(cur, part)
            else:
                if part == "reduce" and outcome.unknown and not is_live_ccxt(self._broker(name)):
                    # (this retry lost its answer too: it may still execute - held again, see _LOST_AT)
                    cur = self._lost_hold_again(cur)
                if problem is None:     # (the other parts are still tried: a refused stop must not hold a close)
                    problem = outcome.text.removeprefix(own)
        wish = dict((cur.data or {}).get(MANAGE_WANTED) or {})
        new = cur.model_copy(deep=True)
        if cur.status not in ACTIVE_POSITION or not any(k in wish for k in _OWED_PARTS):
            new.data.pop(MANAGE_WANTED, None)
        else:
            if held:
                wish["held"] = True         # (the owner's notice says nothing was sent: _owed_tick)
            else:
                wish.pop("held", None)
            if problem is not None:
                now = self._now()
                failures = int(wish.get("attempts") or 0) + 1
                wish.update(attempts=failures, last_error=problem[:500], last_try=now.isoformat(),
                            next_at=(now + timedelta(seconds=close_retry_delay(failures))).isoformat())
            hold = self._lost_hold_left(wish.get("reduce"))
            if hold > 0 and not any(isinstance(wish.get(k), dict) for k in _OWED_PARTS if k != "reduce"):
                # (only a held partial close is left: nothing is due before its hold ends)
                due = _when(wish.get("next_at"))
                end = self._now() + timedelta(seconds=hold)
                if due is None or due < end:
                    wish["next_at"] = end.isoformat()
            new.data[MANAGE_WANTED] = wish
        await self.db.save_broker_position(trade.id, new)
        await self._log("manage_owed_try", {"trade_id": trade.id, "broker": name, "done": done, "problem": problem,
                                            "left": new.data.get(MANAGE_WANTED)})
        return new, done, problem

    async def _drop_owed(self, trade: TradeRecord, pos: BrokerPosition, wish: dict[str, Any]) -> BrokerPosition:
        """What was still owed to ``pos`` no longer applies: the position has ended (the owner is told once), its
        trade has ended, or it is to be closed. Returns the stored position without it."""
        new = pos.model_copy(deep=True)
        new.data.pop(MANAGE_WANTED, None)
        await self.db.save_broker_position(trade.id, new)
        what = self._owed_what(wish)
        await self._log("manage_owed_dropped", {"trade_id": trade.id, "broker": pos.broker,
                                                "status": pos.status.value, "what": what})
        if pos.status in (PositionStatus.CLOSED, PositionStatus.CANCELLED) and what:
            ended = "pozisyon kapandı" if pos.status is PositionStatus.CLOSED else "giriş iptal edildi"
            await self._notify(
                f"ℹ️ #{trade.id} {esc(trade.plan.base_asset)} {trade.plan.side.value.upper()} {esc(pos.broker)}: "
                f"bekleyen değişiklik ({esc(what)}) uygulanamadan {ended}.", Severity.INFO)
        return new

    async def _owed_tick(
        self, broker: Broker, trade: TradeRecord, pos: BrokerPosition, now: datetime
    ) -> BrokerPosition:
        """Monitor hook (Monitor.owed_hook): right after a successful venue sync of a position that carries
        MANAGE_WANTED, under the lock of that sync (the trade lock; an optional broker's position: its position lock).
        Applies what is owed when it is due and tells the owner once it is done; tells once more (only once) when a
        later try fails too; drops it when the position or its trade has ended meanwhile. Never raises (a real
        cancellation excepted)."""
        try:
            wish = (pos.data or {}).get(MANAGE_WANTED)
            if not isinstance(wish, dict):
                return pos
            fresh = await self.db.get_trade(trade.id) or trade
            if pos.status not in ACTIVE_POSITION or fresh.status not in ACTIVE_TRADE or close_wanted(pos) is not None:
                return await self._drop_owed(fresh, pos, wish)
            due = _when(wish.get("next_at"))
            if due is not None and utc(now) < due:
                return pos
            new, done, problem = await self._apply_owed(fresh, pos)
            label = f"#{fresh.id} {esc(fresh.plan.base_asset)} {fresh.plan.side.value.upper()} {esc(pos.broker)}"
            if done:
                await self._notify(f"✅ {label}: daha önce uygulanamayan değişiklik şimdi uygulandı — "
                                   + "; ".join(done) + ".", Severity.INFO)
            left = (new.data or {}).get(MANAGE_WANTED)
            if problem is not None and isinstance(left, dict) and not left.get("told"):
                left = {**left, "told": True}
                new = new.model_copy(deep=True)
                new.data[MANAGE_WANTED] = left
                await self.db.save_broker_position(fresh.id, new)
                if left.get("held"):
                    # (a partial close on an exchange account that may have gone through: nothing was sent)
                    tail = (f"Bot kısmi kapatmayı ancak borsadaki miktar önceki emrin gerçekleşmediğini gösterirse "
                            f"gönderecek; {esc(pos.broker)} hesabını kontrol edin.")
                else:
                    tail = (f"Bot tekrar deneyecek ve uygulayınca haber verecek; isterseniz {esc(pos.broker)} "
                            "hesabında elle de ayarlayabilirsiniz.")
                await self._notify(
                    f"⚠️ {label}: bekleyen değişiklik ({esc(self._owed_what(left))}) yine uygulanamadı: {problem}. "
                    + tail, Severity.WARNING)
            return new
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            logger.error("Owed change of %s trade #%s cut off (no cancel request); tried again later", pos.broker,
                         trade.id)
            return pos
        except Exception:
            logger.exception("Owed change of %s trade #%s failed; tried again later", pos.broker, trade.id)
            return pos

    async def _over_for_trader(self, trade: TradeRecord) -> bool:
        """:meth:`_closing`, or every active position of the trade has his close held (tp_at_r_from: it waits for its
        fixed target there): either way the trader's trade is over - not shown to the parser, never a conflict for
        his next signal, never guessed as the trade of a message. (Its positions stay: a no_hedge account still holds
        one, and stop / target messages that name it still reach it.)"""
        if trade.status not in ACTIVE_TRADE:
            return False
        try:
            active = [p for p in await self.db.broker_positions(trade.id) if p.status in ACTIVE_POSITION]
        except Exception:
            logger.exception("Positions of trade #%s could not be read", trade.id)
            return False
        return bool(active) and all(close_wanted(p) is not None or close_held(p) for p in active)

    async def _closing(self, trade: TradeRecord) -> bool:
        """Every active position of this active trade waits for the bot's own close / cancel (it failed, or is on
        its way): the trader's trade is over. Such a trade counts as ended for the opposite-trade check of a new
        signal, for finding the trade of a management message and in the open trades shown to the parser. (Its
        positions are still there: the per-broker hedge rule and max_open_trades still count them.)"""
        if trade.status not in ACTIVE_TRADE:
            return False
        try:
            return trade_closing(await self.db.broker_positions(trade.id))
        except Exception:
            logger.exception("Positions of trade #%s could not be read", trade.id)
            return False

    @staticmethod
    async def _cancel_remainder_at_entry(broker: Any, pos: BrokerPosition) -> tuple[BrokerPosition, str | None]:
        """Cancel the unfilled rest of a partly filled limit entry after its stop went to the entry. Returns (the
        position, None) or (the position as it was, why it could not be cancelled). Never raises (a real
        cancellation excepted)."""
        cancel = getattr(broker, "cancel_entry_remainder", None)
        if cancel is None:
            return pos, "bu hesapta otomatik iptal edilemiyor; borsada elle iptal edin"
        try:
            new = await cancel(pos)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise
            return pos, "broker bağlantısı yanıt vermeden kesildi; borsada kontrol edin"
        except Exception as exc:
            logger.warning("%s: the rest of the entry could not be cancelled at break-even: %s", pos.broker, exc)
            return pos, f"{exc}; borsada elle iptal edin"
        if entry_remainder_resting(new):
            return new, "iptal henüz doğrulanmadı; borsada kontrol edin"
        return new, None

    @staticmethod
    def _cancel_text(name: str, virtual: bool, new: BrokerPosition) -> str:
        """HTML: what a cancel of a waiting entry did, after the status the broker returned. An entry that had filled
        (wholly or partly) when the cancel came is closed by the adapter at the market price: CLOSED."""
        if virtual:
            return f"{esc(name)}: sanal tetik iptal edildi"
        if new.status is PositionStatus.CLOSED:
            if 0 < new.filled_quantity < new.quantity * (1.0 - 1e-9):
                return (f"{esc(name)}: girişin dolan kısmı ({_qty(new.filled_quantity)}) piyasa fiyatından kapatıldı, "
                        "dolmayan kısmı iptal edildi")
            return f"{esc(name)}: giriş emri bu arada dolmuştu; pozisyon piyasa fiyatından kapatıldı"
        return f"{esc(name)}: bekleyen giriş iptal edildi"

    async def _manage_position(
        self, plan: ManagementPlan, trade: TradeRecord, pos: BrokerPosition, *, retry: bool = False,
        reduce_to: float | None = None, venue: float | None = None,
    ) -> BrokerOutcome:
        """Apply ``plan`` to one position. A close / cancel that ends the trader's trade and does not work is
        remembered on the position (CLOSE_WANTED, :meth:`_want_close`); a stop / target move or a partial close that
        cannot be applied now (the broker is not connected, refused it or did not answer) is remembered too
        (MANAGE_WANTED, :meth:`_want_manage`): the bot applies it later and tells the owner then.
        ``retry``: the bot is applying such an owed change itself (:meth:`_apply_owed`): its failure is neither told
        nor remembered here (the caller books it). ``reduce_to``: a partial close closes down to this size instead of
        ``plan.close_fraction`` of what is open. ``venue``: the size an exchange account's venue holds when it is below
        the record (the caller has just read it): such a close is sized from it.
        A partial close on an exchange account that is to end at a known size (an owed one, one merged with an owed
        one, one sized from the venue) counts as done only when the record or the venue shows that size: its adapter
        may have booked an earlier close of ours that went through only now and sent nothing new (it cannot know how
        the size was worked out), or the venue may have executed less. Otherwise it stays owed with that size and is
        sent after the next venue read."""
        name = pos.broker
        virtual = is_virtual_pending(pos)
        broker: Any = _VirtualEntryOps() if virtual else self._broker(name)
        if not retry and not virtual and broker is not None:
            held = await self._held_close(plan, trade, pos, broker)
            if held is not None:
                return held
        # "Stop girişe" while this entry is still resting (the trader is at break-even): the entry is cancelled, not
        # given a stop at the entry - a fill there later would be a fresh full-risk trade the trader no longer has.
        be_cancel = (not virtual and plan.action is ActionType.MOVE_SL and plan.move_sl_to_entry
                     and pos.status is PositionStatus.PENDING)
        # A close / cancel that ends the trader's trade (or such a break-even cancel) is remembered on the position
        # before it is sent, and kept while it has not worked: the monitor tries it again (a waiting virtual entry
        # is only a stored row).
        owed = not virtual and (self._ends_trade(plan.action, plan.close_fraction) or be_cancel)
        # Any other change (a stop / target move, a partial close of a filled position) that cannot be applied now is
        # owed to the position and applied later (a waiting virtual entry is only a stored row: always applied).
        keep = not virtual and not owed and self._keepable(plan, pos)
        if broker is None:
            text = f"{esc(name)}: broker bağlı değil; değişiklik uygulanamadı"
            if owed:
                await self._want_close(trade, pos, plan, failed="broker bağlı değil")
                text = self._close_failed_text(name, pos, "broker bağlı değil")
            elif retry:
                return BrokerOutcome(name, "error", text)
            elif keep:
                await self._want_manage(trade, pos, plan, failed=None)
                text = self._owed_text(name, None)
                await self._notify(f"#{trade.id} {text}", Severity.ERROR)
                return BrokerOutcome(name, "error", text, deferred=True, deferred_why="not_connected")
            await self._notify(f"#{trade.id} {text}" if owed else text, Severity.ERROR)
            return BrokerOutcome(name, "error", text)
        if owed:
            pos = await self._want_close(trade, pos, plan)
        remainder_problem: str | None = None
        try:
            new: BrokerPosition
            mult = price_multiplier(pos.data)
            offset = stored_offset(pos.data)   # fixed when the position was opened, never recomputed
            if virtual and plan.action is ActionType.MOVE_SL and plan.move_sl_to_entry:
                # The trader is at break-even. If the price came back to the entry now, this entry would open with
                # the original stop while the trader's own trade ends flat: it is not opened any more.
                new = await broker.cancel_entry(pos)
                new.data["virtual_end"] = "stop girişe çekildi"
                text = (f"{esc(name)}: stop girişe çekildiği için bekleyen sanal giriş iptal edildi "
                        "(bu hesapta işlem açılmayacak)")
            elif be_cancel:
                new = await broker.cancel_entry(pos)    # (a fill found now is closed by the adapter, near the entry)
                text = (f"{esc(name)}: stop girişe çekildiği için bekleyen giriş iptal edildi "
                        "(bu hesapta işlem açılmayacak)")
                if new.status is PositionStatus.CLOSED:
                    text = (f"{esc(name)}: stop girişe çekildi; giriş emri tam o sırada dolmuştu, pozisyon hemen "
                            "kapatıldı")
            elif plan.action is ActionType.MOVE_SL:
                signal_sl = (shift_price(plan.new_stop_loss * mult, offset)
                             if plan.new_stop_loss is not None else None)
                if plan.move_sl_to_entry:
                    sl = pos.avg_entry_price or signal_sl
                else:
                    sl = signal_sl
                if sl is None:
                    raise _LevelRefused("yeni stop seviyesi bilinmiyor")
                if pos.status is PositionStatus.OPEN:
                    q = await self._live_quote(broker, trade)
                    long = pos.side is Side.LONG
                    if q is not None and ((long and sl >= q.bid) or (not long and sl <= q.ask)):
                        raise _LevelRefused(
                            f"yeni stop ({fmt_price(sl)}) anlık fiyatın ({fmt_price(q.bid if long else q.ask)}) "
                            "yanlış tarafında; stop taşınmadı"
                        )
                new = await broker.update_stop_loss(pos, sl)
                text = f"{esc(name)}: stop {fmt_price(sl)}"
                if plan.move_sl_to_entry and entry_remainder_resting(new):
                    # A partly filled limit: its unfilled rest goes too (break-even; a fill at the entry now would
                    # be new full risk). The filled part keeps its stop at the entry.
                    new, remainder_problem = await self._cancel_remainder_at_entry(broker, new)
                    text += ("; dolmayan kalan giriş iptal edildi" if remainder_problem is None
                             else f"; dolmayan kalan giriş iptal edilemedi (<code>{esc(remainder_problem)}</code>)")
            elif plan.action is ActionType.MOVE_TP:
                # Never re-arm a level that already filled on THIS position (the rest is split over the others).
                done = _match_levels([tp.price for tp in plan.take_profits], filled_tp_prices(pos))
                levels = [tp for tp, hit in zip(plan.take_profits, done) if not hit]
                if not levels:
                    if not virtual and isinstance((pos.data or {}).get(MANAGE_WANTED), dict):
                        # (older targets still owed to it are superseded by these, which have all filled here)
                        await self.db.save_broker_position(trade.id, self._owed_done(pos, plan))
                    return BrokerOutcome(name, "skipped",
                                         f"{esc(name)}: hedeflerin hepsi bu hesapta zaten gerçekleşmiş; TP değişmedi")
                tps = shifted_take_profits(scaled_take_profits(levels, mult), offset)
                fixed = (pos.data or {}).get(FIXED_TP)
                if isinstance(fixed, dict):
                    tps = fixed_r_targets(tps, fixed)       # (tp_at_r: his far targets stay at the fixed one)
                new = await broker.update_take_profits(pos, tps)
                if virtual:
                    # The first target of a waiting virtual entry changed: whether the price has been between
                    # the entry and it is found out again, from now on (see _virtual_check).
                    new.data["virtual_tp_armed"] = False
                    new.data["virtual_tp_ms"] = int(self._now().timestamp() * 1000)
                    if new.data.get("reference_broker"):
                        # (that account's prices are kept in its server's clock: only those after the ones looked
                        # at so far count for the new target, see _reference_broker_check)
                        upto = self._ref_seen.get((trade.id, pos.broker)) or new.data.get("ref_seen_msc")
                        if upto is not None:
                            new.data["ref_tp_msc"] = int(upto)
                        new.data.pop("ref_tp_bar", None)
                # (tp_at_r: the levels as the venue rounded them - the fixed target is computed, not a price of his)
                shown = new.take_profits if isinstance(fixed, dict) and new.take_profits else tps
                text = f"{esc(name)}: TP " + " / ".join(fmt_price(tp.price) for tp in shown)
                if len(levels) < len(plan.take_profits):
                    text += " (gerçekleşen hedef tekrar konmadı)"
            elif plan.action is ActionType.CLOSE:
                frac = plan.close_fraction if plan.close_fraction is not None else 1.0
                if pos.status is PositionStatus.PENDING:
                    if frac < 0.999:
                        return BrokerOutcome(name, "skipped", f"{esc(name)}: giriş dolmadı; kısmi kapatma yapılmadı")
                    new = await broker.cancel_entry(pos)
                    text = self._cancel_text(name, virtual, new)
                else:
                    # Signal fraction is of what is still open; the adapter wants a fraction of the filled size. What
                    # is to stay open: that fraction of what is open now - or, while an earlier partial close is still
                    # owed to this position (MANAGE_WANTED), of what that one leaves (``reduce_to``: given).
                    broker_frac = 1.0
                    owed_reduce = isinstance((manage_wanted(pos) or {}).get("reduce"), dict)
                    # (an exchange account whose venue showed less than the record: VENUE_BELOW_RECORD)
                    behind = (frac < 0.999 and not virtual and is_live_ccxt(broker)
                              and isinstance((pos.data or {}).get(VENUE_BELOW_RECORD), dict))
                    venue_open: float | None = venue    # the venue's size when it is below the record
                    if (owed_reduce and reduce_to is None and frac < 0.999 and not virtual
                            and self._lost_hold_left((manage_wanted(pos) or {}).get("reduce")) > 0):
                        # The owed earlier partial close lost its answer on a MetaTrader-family account and may
                        # still execute: this one is not sent from the record now; it is merged into the owed one
                        # (its target) and applied when the hold ends, after the venue has been read (_LOST_AT).
                        raise _ReduceHeld("kısmi kapatma emri gönderilmedi: önceki kısmi kapatma emrinin sonucu "
                                          "henüz bilinmiyor (yanıtı alınamadı)")
                    if (owed_reduce or behind) and reduce_to is None and venue is None and frac < 0.999 and not virtual:
                        # The earlier partial close still owed to this position is part of this one. On an exchange
                        # account it may have gone through (lost answer) while the record shows the old size: the
                        # venue decides (:meth:`_venue_reduce_check`). When it went through it is never sent again
                        # and this close is of what the venue holds; when that cannot be told now, nothing is sent.
                        # (The same while an earlier read showed the venue below the record.)
                        verdict, size, why = await self._venue_reduce_check(trade, pos)
                        if verdict in ("hold", "wait"):
                            raise _ReduceHeld("kısmi kapatma emri gönderilmedi: "
                                              + (why or "borsada bu yönde pozisyon görünmüyor"))
                        if verdict == "gone":
                            venue_open = size
                        pos = self._venue_seen(pos, size)
                    # The size that is to stay open, when this close has one: what the owed earlier partial close
                    # leaves (``reduce_to``, or merged here) and never more than this fraction of what the venue holds.
                    target: float | None = None
                    if frac < 0.999 and pos.filled_quantity > 0 and pos.remaining_quantity > 0 and (
                            reduce_to is not None or owed_reduce or venue_open is not None):
                        target = reduce_to if reduce_to is not None else self._reduce_target(pos, frac)
                        if venue_open is not None and reduce_to is None:
                            target = min(target, venue_open * (1.0 - frac))
                        now_open = venue_open if venue_open is not None else pos.remaining_quantity
                        broker_frac = min(1.0, max(0.0, now_open - target) / pos.filled_quantity)
                    elif frac < 0.999 and pos.filled_quantity > 0 and pos.remaining_quantity > 0:
                        broker_frac = min(1.0, frac * pos.remaining_quantity / pos.filled_quantity)    # (as before)
                    elif frac < 0.999:
                        broker_frac = frac
                    new = await broker.close_position(pos, broker_frac)
                    after: float | None = None      # the venue's size after this close (read only when needed)
                    if (target is not None and is_live_ccxt(broker) and new.status in ACTIVE_POSITION
                            and new.remaining_quantity - target >= self._min_close(new)):
                        # The record shows more than the target: the venue decides whether it was reached.
                        after = await self._venue_size(broker, new)
                        if after is not None:
                            after = max(0.0, after - await self._venue_others(trade, new))
                        new = self._venue_seen(new, after)
                        if after is None or after - target >= self._min_close(new):
                            return await self._reduce_short(plan, trade, pos, new, target, after, retry=retry)
                    if reduce_to is not None:
                        left = after if after is not None else new.remaining_quantity
                        held_before = venue_open if venue_open is not None else pos.remaining_quantity
                        closed = round(max(0.0, held_before - left), 8)
                        text = f"{esc(name)}: {_qty(closed)} kapatıldı (kalan {_qty(left)})"
                    else:
                        text = f"{esc(name)}: {'tamamı' if frac >= 0.999 else fmt.fmt_pct(frac * 100)} kapatıldı"
                    if venue_open is not None:
                        text += (f" (önceki kapatma emri borsada gerçekleşmiş görünüyordu: borsada {_qty(venue_open)} "
                                 f"açık, kayıtta {_qty(pos.remaining_quantity)}; o kısım tekrar gönderilmedi, bu "
                                 f"kapatma borsadaki miktardan yapıldı; {esc(name)} hesabını kontrol edin)")
            else:  # CANCEL
                if pos.status is PositionStatus.PENDING:
                    new = await broker.cancel_entry(pos)
                    text = self._cancel_text(name, virtual, new)
                else:
                    new = await broker.close_position(pos, 1.0)
                    text = f"{esc(name)}: pozisyon kapatıldı"
            incomplete = owed and new.status in ACTIVE_POSITION
            if incomplete:
                # Answered, but not (all) gone: some legs not closed, the close order did not execute, leftover
                # orders not cancelled... Tried again by the monitor until it has worked.
                new = await self._want_close(trade, new, plan, failed=new.error or "pozisyon hâlâ açık")
                what = "bekleyen giriş iptali" if new.status is PositionStatus.PENDING else "kapatma"
                text = f"{esc(name)}: {what} tamamlanmadı; bot her kontrolde yeniden deneyecek"
            elif owed and CLOSE_WANTED in new.data:
                new = new.model_copy(deep=True)
                new.data.pop(CLOSE_WANTED, None)        # done
            if not virtual and not owed:
                new = self._owed_done(new, plan)        # an older owed change of the same kind: superseded / done
            await self.db.save_broker_position(trade.id, new)
            if (virtual or be_cancel) and new.status is PositionStatus.CANCELLED:
                if virtual:
                    self._virtual_forget(trade.id, name)
                if not self.config.notifier.notify_on_execution:
                    # Otherwise nothing would tell the owner that this account will not take the trade any more.
                    await self._notify(f"🧭 #{trade.id} {esc(trade.plan.base_asset)} "
                                       f"{trade.plan.side.value.upper()}: {text}", Severity.INFO)
            if new.realized_pnl is not None and new.status not in ACTIVE_POSITION:
                text += f" (K/Z {new.realized_pnl:+.2f})"
            if await self._report_position_problem(trade, new, pos.error):
                # Applied, but the adapter reported a problem (some legs failed, TP not placed, no stop...).
                text += f" 🚨 <code>{esc(new.error or protection_problem(new) or '')}</code>"
                return BrokerOutcome(name, "partial", text, new)
            if incomplete or remainder_problem is not None:
                await self._notify(f"#{trade.id} {text}", Severity.ERROR)        # (the adapter reported nothing)
                return BrokerOutcome(name, "partial", text, new)
            return BrokerOutcome(name, "ok", text, new)
        except BrokerError as exc:
            text = f"{esc(name)}: <code>{esc(exc)}</code>"
            lost = False
            if owed:
                lost = outcome_unknown(exc)         # (sent and its answer lost: it may have worked)
                await self._want_close(trade, pos, plan, failed=str(exc), unknown=lost)
                text = self._close_failed_text(name, pos, str(exc), unknown=lost)
            elif retry:
                # (the caller books it; ``unknown``: its answer was lost - a held partial close is held again)
                return BrokerOutcome(name, "error", text, unknown=outcome_unknown(exc))
            elif keep and not isinstance(exc, _LevelRefused):
                # A partial close on a MetaTrader-family account whose answer was lost may still execute after the
                # next venue read: its retry is held (_LOST_AT). A held one that a new partial close was merged into
                # (_ReduceHeld above) keeps its hold.
                hold = plan.action is ActionType.CLOSE and not is_live_ccxt(broker)
                lost_hold = hold and outcome_unknown(exc)
                await self._want_manage(trade, pos, plan, failed=str(exc), lost_hold=lost_hold)
                why = _owed_why(exc)
                # (on such an account _ReduceHeld only comes from the hold check above: merged into a held one)
                text = self._owed_text(name, str(exc), why, hold=lost_hold or (hold and isinstance(exc, _ReduceHeld)))
                await self._notify(f"#{trade.id} {text}", Severity.ERROR)
                return BrokerOutcome(name, "error", text, deferred=True, deferred_why=why)
            await self._notify(f"#{trade.id} {text}", Severity.ERROR)
            return BrokerOutcome(name, "error", text, unknown=lost)     # (unknown: _closed_on_arrival_line)
        except asyncio.CancelledError:
            if not stray_cancel():
                raise           # this task itself is being cancelled
            # A call into the broker's library was cancelled from the inside: this broker's failure only; the
            # other brokers of the trade are still managed.
            logger.error("%s: a broker call was cancelled without a cancel request while managing trade %s",
                         name, trade.id)
            cut = "broker bağlantısı yanıt vermeden kesildi"
            text = (f"{esc(name)}: {cut}; değişikliğin uygulanıp uygulanmadığını "
                    "brokerda elle kontrol edin")
            if owed:
                # The monitor reads the venue before it tries again: a close that went through is not sent twice.
                # (Cut off without an answer: the request may have gone out and worked.)
                await self._want_close(trade, pos, plan, failed=cut, unknown=True)
                text = self._close_failed_text(name, pos, cut, unknown=True)
            elif retry:
                return BrokerOutcome(name, "error", f"{esc(name)}: {cut}", unknown=True)   # (may have gone out)
            elif keep:
                # Tried again after the venue was read: a stop / the targets are set once more (the same levels), a
                # partial close closes only what is still above the size that is to stay open.
                # (a partial close on a MetaTrader-family account cut off like this may still execute: held, _LOST_AT)
                lost_hold = plan.action is ActionType.CLOSE and not is_live_ccxt(broker)
                await self._want_manage(trade, pos, plan, failed=cut, lost_hold=lost_hold)
                text = self._owed_text(name, cut, "no_answer", hold=lost_hold)
                await self._notify(f"#{trade.id} {text}", Severity.ERROR)
                return BrokerOutcome(name, "error", text, deferred=True, deferred_why="no_answer")
            await self._notify(f"#{trade.id} {text}", Severity.ERROR)
            return BrokerOutcome(name, "error", text, unknown=owed)
        except Exception as exc:
            logger.exception("%s: unexpected error managing trade %s", name, trade.id)
            text = f"{esc(name)}: beklenmeyen hata <code>{esc(exc)}</code>"
            if owed:
                await self._want_close(trade, pos, plan, failed=f"beklenmeyen hata: {exc}")
                text = self._close_failed_text(name, pos, f"beklenmeyen hata: {exc}")
            elif retry:
                return BrokerOutcome(name, "error", text)
            elif keep:
                await self._want_manage(trade, pos, plan, failed=f"beklenmeyen hata: {exc}")
                why = "no_answer" if no_answer(exc) else "error"
                text = self._owed_text(name, f"beklenmeyen hata: {exc}", why)
                await self._notify(f"#{trade.id} {text}", Severity.ERROR)
                return BrokerOutcome(name, "error", text, deferred=True, deferred_why=why)
            await self._notify(f"#{trade.id} {text}", Severity.ERROR)
            return BrokerOutcome(name, "error", text)

    # ------------------------------------------------------------------ the owner's friend (/arkadas)
    async def friend_chat(self) -> int | None:
        """The friend's chat id the owner set (``/arkadas``), or None."""
        try:
            raw = await self.db.get_state(_FRIEND_KEY)
        except Exception:
            logger.exception("Could not read the friend's chat")
            return None
        return raw if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0 else None

    async def set_friend_chat(self, chat_id: int | None) -> None:
        """Store (None: remove) the friend's chat and hand it to the notifier. Raises when it cannot be stored. The
        open catch-up questions the earlier friend was to answer go to the owner now, with their buttons."""
        old = self._friend_chat
        if chat_id is None:
            await self.db.set_state(_FRIEND_KEY, None)
        else:
            await self.db.set_state(_FRIEND_KEY, int(chat_id))
        self._hand_friend(chat_id)
        await self._log("friend_chat", {"set": chat_id is not None})
        if old is not None and old != chat_id:
            await self._questions_to_owner(old)

    async def _questions_to_owner(self, old: int) -> None:
        ask_owner = getattr(self.notifier, "ask_owner", None)
        for item in await self._catch_up_pending():
            if (item.catch_up or {}).get("decider") != old:
                continue
            async with self._conf_lock(item.id):
                conf = await self._get_confirmation(item.id)
                if conf is None or conf.status is not ConfirmationStatus.PENDING:
                    continue
                conf.catch_up = {**(conf.catch_up or {}), "decider": None}     # the owner answers it now
                await self._save_confirmation(conf)
                if callable(ask_owner):
                    try:
                        await ask_owner(conf)
                    except Exception:
                        logger.exception("Could not give the owner the catch-up question %s", conf.id)

    async def load_friend(self) -> None:
        """Read the friend's chat and hand it to the notifier (serve() does it before the notifier starts)."""
        self._hand_friend(await self.friend_chat())

    async def _load_friend(self) -> None:
        await self.load_friend()

    def _hand_friend(self, chat_id: int | None) -> None:
        self._friend_chat = int(chat_id) if chat_id else None
        set_friend = getattr(self.notifier, "set_friend", None)
        if callable(set_friend):
            try:
                set_friend(chat_id)
            except Exception:
                logger.exception("The notifier did not take the friend's chat")

    # ------------------------------------------------------------------ confirmations
    async def _catch_up_store(self) -> dict[str, Any]:
        try:
            data = await self.db.get_state(_CATCH_UP_KEY, {}) or {}
        except Exception:
            logger.exception("Could not read the catch-up questions")
            return {}
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _catch_up_load(raw: Any) -> PendingConfirmation | None:
        try:
            conf = PendingConfirmation.model_validate(raw)
        except Exception:
            logger.exception("A stored catch-up question could not be read")
            return None
        return conf.model_copy(update={"created_at": utc(conf.created_at), "expires_at": utc(conf.expires_at)})

    async def _catch_up_pending(self) -> list[PendingConfirmation]:
        """The catch-up questions still waiting for the owner (oldest first)."""
        out = [c for c in map(self._catch_up_load, (await self._catch_up_store()).values())
               if c is not None and c.status is ConfirmationStatus.PENDING]
        return sorted(out, key=lambda c: c.created_at)

    async def _get_confirmation(self, conf_id: str) -> PendingConfirmation | None:
        """A confirmation by id: the confirmations table, else the catch-up questions (:data:`_CATCH_UP_KEY`)."""
        conf = await self.db.get_confirmation(conf_id)
        if conf is not None:
            return conf
        raw = (await self._catch_up_store()).get(conf_id)
        return self._catch_up_load(raw) if raw is not None else None

    async def _save_confirmation(self, conf: PendingConfirmation) -> None:
        """Store a confirmation: a catch-up question under :data:`_CATCH_UP_KEY` (never in the table, see there),
        every other one in the table as before. Answered / expired questions older than CATCH_UP_QUESTION_KEEP_SEC
        are dropped then."""
        if conf.kind != "catch_up":
            await self.db.save_confirmation(conf)
            return
        async with self._catch_up_lock:
            # (read here without _catch_up_store's "nothing on error": a failed read raises and nothing is written -
            # writing a store read as empty would drop every other question)
            data = await self.db.get_state(_CATCH_UP_KEY, {}) or {}
            if not isinstance(data, dict):
                raise TypeError(f"stored catch-up questions are not a mapping ({type(data).__name__})")
            data[conf.id] = conf.model_dump(mode="json")
            keep = self._now() - timedelta(seconds=CATCH_UP_QUESTION_KEEP_SEC)
            for key in list(data):
                old = self._catch_up_load(data[key]) if key != conf.id else None
                if key != conf.id and (old is None or (old.status is not ConfirmationStatus.PENDING
                                                       and old.created_at < keep)):
                    del data[key]
            await self.db.set_state(_CATCH_UP_KEY, data)

    async def _close_catch_up_questions(self, why: str) -> None:
        """Close every catch-up question that still waits (the bot stops: it would be answered by whatever version
        runs next, perhaps much later); the owner is told on each of them. Never raises."""
        try:
            pending = await self._catch_up_pending()
        except Exception:
            logger.exception("Could not read the catch-up questions at shutdown")
            return
        for item in pending:
            lock = self._conf_lock(item.id)
            try:
                await asyncio.wait_for(lock.acquire(), CLOSE_QUESTION_WAIT_SEC)
            except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
                if isinstance(exc, asyncio.CancelledError) and not stray_cancel():
                    raise
                # (an answer of the owner is being handled right now; the question stays stored: this version
                # restores it at its next start, an older one never reads it)
                logger.warning("Catch-up question %s is busy; left open at shutdown", item.id)
                continue
            try:
                conf = await self._get_confirmation(item.id)
                if conf is None or conf.status is not ConfirmationStatus.PENDING:
                    continue            # (answered meanwhile)
                name = esc((conf.catch_up or {}).get("broker") or "?")
                await self._finish(conf, ConfirmationStatus.EXPIRED, f"⌛ {why}; {name} hesabında işlem açılmadı.")
            except Exception:
                logger.exception("Could not close the catch-up question %s", item.id)
            finally:
                lock.release()

    async def _new_conf_id(self) -> str:
        while True:
            conf_id = secrets.token_hex(3)
            if conf_id not in self._conf_locks and await self._get_confirmation(conf_id) is None:
                return conf_id

    async def _ask_eval(self, ev: Evaluation, chat_id: int, *, conf_id: str | None = None,
                        early: dict[str, Any] | None = None) -> PendingConfirmation:
        return await self._ask(ev.kind, ev.action, ev.plan, ev.issues, ev.market_price, chat_id,
                               ev.action.used_message_ids, conf_id=conf_id, early=early)

    async def _ask(
        self,
        kind: ConfKind,
        action: ParsedAction,
        plan: TradePlan | ManagementPlan | None,
        issues: list[ValidationIssue],
        market_price: float | None,
        chat_id: int,
        source_ids: list[int],
        *,
        conf_id: str | None = None,
        early: dict[str, Any] | None = None,
    ) -> PendingConfirmation:
        """``early``: the accounts that took this open without waiting (:meth:`_open_early`); a question built on
        another one (a correction, an edit, a re-ask) carries it on, so an approval never sends them it again."""
        now = self._now()
        conf_id = conf_id or await self._new_conf_id()
        conf = PendingConfirmation(
            id=conf_id, kind=kind, action=action, plan=plan, issues=list(issues), market_price=market_price,
            source_chat_id=chat_id, source_message_ids=list(source_ids), created_at=now,
            expires_at=now + timedelta(seconds=self.config.notifier.confirm_timeout_sec),
            early=dict(early) if early else None,
        )
        await self._post_question(conf)
        await self._log("confirmation_asked", {
            "id": conf_id, "kind": kind, "chat_id": chat_id, "message_ids": list(source_ids),
            "issues": [i.code for i in issues], "has_plan": plan is not None,
        })
        logger.info("Asked owner (%s %s): %s", kind, conf_id, [i.code for i in issues])
        return conf

    async def _post_question(self, conf: PendingConfirmation) -> None:
        """Store ``conf``, send it to the owner (with its buttons) and start its expiry."""
        async with self._conf_lock(conf.id):   # a very fast tap waits until the message id is stored
            await self._save_confirmation(conf)
            try:
                msg_id = await self.notifier.ask_confirmation(conf)
            except Exception:
                logger.exception("ask_confirmation failed for %s", conf.id)
                msg_id = None
            if msg_id is None:
                logger.error("Confirmation %s could not be delivered to the owner", conf.id)
            conf.bot_message_id = msg_id
            await self._save_confirmation(conf)
        self._arm_expiry(conf)

    def _arm_expiry(self, conf: PendingConfirmation) -> None:
        self._disarm_expiry(conf.id)
        task = self._spawn(self._expire_later(conf.id, utc(conf.expires_at)), f"expire-{conf.id}")
        self._expiry_tasks[conf.id] = task

    def _disarm_expiry(self, conf_id: str) -> None:
        task = self._expiry_tasks.pop(conf_id, None)
        if task is not None and task is not asyncio.current_task():
            task.cancel()

    async def _expire_later(self, conf_id: str, at: datetime) -> None:
        await asyncio.sleep(max(0.0, (at - self._now()).total_seconds()))
        if self._expiry_tasks.get(conf_id) is asyncio.current_task():
            del self._expiry_tasks[conf_id]
        await self._expire(conf_id)

    async def _expire(self, conf_id: str) -> None:
        async with self._conf_lock(conf_id):
            conf = await self._get_confirmation(conf_id)
            if conf is None or conf.status is not ConfirmationStatus.PENDING:
                return
            if utc(conf.expires_at) > self._now() + timedelta(seconds=0.5):
                self._arm_expiry(conf)     # extended meanwhile (correction requested)
                return
            conf.status = ConfirmationStatus.EXPIRED
            conf.awaiting_correction = False
            await self._save_confirmation(conf)
            await self._record_confirmation_outcome(conf)
            if conf.kind == "catch_up":
                text = f"⌛ Süre doldu; {esc((conf.catch_up or {}).get('broker') or '?')} hesabında işlem açılmadı."
            elif conf.early and conf.kind != "manage":
                text = "⌛ Süre doldu; " + await self._early_kept_text(conf)
            else:
                text = ("⌛ Süre doldu, değişiklik uygulanmadı." if conf.kind == "manage"
                        else "⌛ Süre doldu, işlem açılmadı.")
            try:
                await self.notifier.close_confirmation(conf, text)
            except Exception:
                logger.exception("close_confirmation failed for %s", conf_id)
            await self._log("confirmation_expired", {"id": conf_id})

    async def _finish(self, conf: PendingConfirmation, status: ConfirmationStatus, text: str, *,
                      refused: str | None = None) -> None:
        """``refused``: the owner approved but the bot itself refused (paused, limit, price...): stored as
        REJECTED, remembered per message as "auto_refused" with this reason (not as the owner's no)."""
        conf.status = status
        conf.awaiting_correction = False
        await self._save_confirmation(conf)
        await self._record_confirmation_outcome(conf, ("auto_refused", refused) if refused else None)
        self._disarm_expiry(conf.id)
        try:
            await self.notifier.close_confirmation(conf, text)
        except Exception:
            logger.exception("close_confirmation failed for %s", conf.id)
        await self._log("confirmation_" + status.value, {"id": conf.id, "result": text})

    async def handle_confirmation(self, conf_id: str, approved: bool, *, by_friend: bool = False) -> str:
        """``by_friend``: the owner's friend (the optional broker's owner, ``/arkadas``) pressed it: only a catch-up
        question may be answered so; anything else is refused before it is even looked at."""
        if approved and not self._accepting:
            return SHUTDOWN_TEXT     # stays pending: restored (with its expiry) after the restart
        if approved and self._starting:
            return STARTING_TEXT     # stays pending: the owner's brokers are still being connected
        async with self._conf_lock(conf_id):
            conf = await self._get_confirmation(conf_id)
            if conf is None:
                return "Bu onay bulunamadı."
            if by_friend and (conf.kind != "catch_up" or self._friend_chat is None
                              or (conf.catch_up or {}).get("decider") != self._friend_chat):
                # (only a catch-up question that was given to this friend: never another one, never a forged press)
                logger.warning("Confirmation %s (%s) pressed from the friend's chat: refused", conf_id, conf.kind)
                return "Bu soruyu yalnızca bot sahibi cevaplayabilir."
            if conf.status is not ConfirmationStatus.PENDING:
                return f"Bu onay artık geçerli değil ({_CONF_STATUS_TR.get(conf.status, conf.status.value)})."
            if utc(conf.expires_at) <= self._now():
                text = "⌛ Bu onayın süresi dolmuş; işlem yapılmadı."
                note = await self._early_kept_note(conf) if conf.kind != "manage" else ""
                text += f" {note}" if note else ""
                await self._finish(conf, ConfirmationStatus.EXPIRED, text)
                return text
            if conf.kind == "catch_up":
                name = esc((conf.catch_up or {}).get("broker") or "?")
                if by_friend:
                    who, approval = f" (yanıtlayan: {name} hesabının sahibi)", f"{name} hesabının sahibinin onayıyla"
                elif self._friend_chat is not None:         # (the friend reads along: name the owner)
                    who, approval = " (yanıtlayan: bot sahibi)", "bot sahibinin onayıyla"
                else:
                    who, approval = "", "onayınızla"
                if not approved:
                    text = f"❌ Hayır{who}: {name} hesabında işlem açılmadı."
                    await self._finish(conf, ConfirmationStatus.REJECTED, text)
                    await self._log("catch_up_declined", {"id": conf.id, **self._catch_up_ref(conf),
                                                          **({"by_friend": True} if by_friend else {})})
                    return text
                return await self._approve_catch_up(conf, who=who, approval=approval)
            if not approved:
                text = ("❌ İptal edildi; " + await self._early_kept_text(conf)
                        if conf.early and conf.kind != "manage" else "❌ İptal edildi; işlem yapılmadı.")
                await self._finish(conf, ConfirmationStatus.REJECTED, text)
                return text
            if conf.plan is None:
                return "Önce düzeltme gerekli: ✏️ Düzelt'e basıp doğrusunu yazın."
            if isinstance(conf.plan, TradePlan):
                return await self._approve_open(conf, conf.plan)
            return await self._approve_management(conf, conf.plan)

    @staticmethod
    def _early_trade_id(conf: PendingConfirmation) -> int | None:
        try:
            return int((conf.early or {}).get("trade_id"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return None

    async def _early_trade(self, conf: PendingConfirmation) -> TradeRecord | None:
        """The trade the confirm_open: false accounts opened for ``conf`` before the answer (None: none / unknown)."""
        trade_id = self._early_trade_id(conf)
        return await self.db.get_trade(trade_id) if trade_id is not None else None

    @staticmethod
    def _early_done(conf: PendingConfirmation) -> list[str]:
        """The accounts that are never sent ``conf``'s signal again: they took it (or may have) before the answer."""
        info = conf.early or {}
        return [str(n) for n in (info.get("done") or [])]

    async def _early_ended_alone(self, trade: TradeRecord) -> bool:
        """Did the early accounts' trade end only because their own waiting entries ended by their own rules (expiry,
        the price passed the stop or reached the first target before the entry, a refusal at the touch) - never
        filled, and not by the trader (a cancel, "stop girişe")? Then nothing of the trade was played out by the
        trader: an approval opens the other accounts as a fresh trade, with its own price check - what an "Evet" did
        before confirm_open existed (on every route, with or without reference_broker)."""
        rows = await self.db.broker_positions(trade.id)
        return bool(rows) and all(
            p.status in (PositionStatus.CANCELLED, PositionStatus.FAILED) and not reference_leg_filled(p)
            and (p.data or {}).get("virtual_end") not in (None, "stop girişe çekildi")
            for p in rows)

    @staticmethod
    def _same_signal(a: TradePlan, b: TradePlan) -> bool:
        """The same trade idea: asset / pair, side and route (a correction or an edit may have changed one)."""
        return same_pair(a, b) and a.side is b.side and (a.route or None) == (b.route or None)

    async def _early_kept_note(self, conf: PendingConfirmation) -> str:
        """HTML sentence: the early accounts' trade stays (empty when there is none, or it has ended); while their
        order is still unanswered (the trade is being sent), it says so instead of calling it open."""
        if not conf.early:
            return ""
        names = [str(n) for n in (conf.early.get("brokers") or [])]
        trade = await self._early_trade(conf)
        if trade is None or trade.status not in ACTIVE_TRADE:
            return ""
        if trade.status is TradeStatus.OPENING:
            return (f"{_names(names)} hesabına onay beklenmeden gönderilen emrin yanıtı bekleniyor; açılırsa #{trade.id} "
                    "işlemi normal yönetilir.")
        if await self._closing(trade):
            return f"{_names(names)} hesabındaki #{trade.id} işlemi kapanıyor (trader kapattı, kapanışı sürüyor)."
        return (f"{_names(names)} hesabındaki #{trade.id} işlemi açık kalır (onay beklenmeden açılmıştı) ve normal "
                "yönetilir.")

    async def _early_kept_text(self, conf: PendingConfirmation) -> str:
        """HTML, after "❌ İptal edildi; " / "⌛ Süre doldu; ": the others do not open, the early trade stays."""
        note = await self._early_kept_note(conf)
        return "diğer hesaplarda işlem açılmadı." + (f" {note}" if note else "")

    async def _approve_open(self, conf: PendingConfirmation, plan: TradePlan) -> str:
        """``conf.early``: accounts set to confirm_open: false took the signal before this answer (:meth:`_open_early`).
        Those of them whose early attempt sent an order (or may have: ``done``) are never sent it again; one whose
        early attempt sent nothing (a rule of its own refused it) is tried again with the others, as the question
        said. The other accounts are added to the early trade while it is active and is the same trade idea (asset,
        side, route); the levels the owner did not correct take the trade's current ones (the trader may have moved
        them meanwhile), sized from the signal's own stop. A correction / edit that changed the idea opens the others
        as a trade of their own, the early accounts left out. A same-idea early trade that the trader closed or
        cancelled meanwhile is not opened on the others; one that only its own waiting-entry rules ended is no
        decision of the trader's: the others open as a fresh trade, as an "Evet" always did."""
        if await self._is_paused():
            text = "⏸ Sistem duraklatılmış; işlem açılmadı. (/devam yazıp sinyali tekrar değerlendirin.)"
            note = await self._early_kept_note(conf)
            text += f"\n{note}" if note else ""
            await self._finish(conf, ConfirmationStatus.REJECTED, text, refused="sistem duraklatılmıştı")
            return text
        async with self._holding_open_lock(plan.summary_tr or "onaylanan sinyal"):
            if not self._accepting:
                return SHUTDOWN_TEXT
            early = await self._early_trade(conf) if conf.early else None
            early_names = [str(n) for n in ((conf.early or {}).get("brokers") or [])]
            skip = self._early_done(conf) if conf.early else []
            same = early is not None and self._same_signal(plan, early.plan)
            apart = ""
            if early is not None and not same:
                # The owner's correction (or the trader's edit) made it another trade idea: the early accounts that
                # took (or may have taken) the first reading are never sent this one too; one whose early attempt
                # sent nothing takes this one like any account. The first reading's trade stays apart: the trader's
                # later replies to the signal reach the newest trade of the message (this one), so it is named.
                held = [n for n in early_names if n in skip]
                if held:
                    apart = (f"• {_names(held)}: onay beklenmeden açılan #{early.id} işlemi ilk okumayla "
                             f"({esc(early.plan.base_asset)} {early.plan.side.value.upper()}) açılmıştı; bu onay ayrı "
                             f"bir işlem olarak açıldı, {_names(held)} hesabına gönderilmedi. #{early.id} ayrı kalır: "
                             "sinyale gelen sonraki talimatlar yeni işleme uygulanır, gerekirse #"
                             f"{early.id} işlemini elle yönetin (/pozkapat).")
            into = early if same and early is not None and early.status in ACTIVE_TRADE else None
            if (same and early is not None and early.status in (TradeStatus.CLOSED, TradeStatus.CANCELLED)
                    and not await self._early_ended_alone(early)):
                how = "kapandı" if early.status is TradeStatus.CLOSED else "iptal edildi"
                text = (f"⛔ #{early.id} işlemi ({_names(skip or early_names)}) onay beklerken {how}; diğer hesaplarda "
                        "işlem açılmadı.")
                await self._finish(conf, ConfirmationStatus.REJECTED, text,
                                   refused=f"#{early.id} işlemi onay beklerken {how}")
                return text
            if into is not None and await self._closing(into):
                # The trader closed it and the bot's close of it is still owed / on its way: it is over.
                text = (f"⛔ #{into.id} işlemi ({_names(skip or early_names)}) onay beklerken kapanıyor (trader "
                        "kapattı, kapanışı sürüyor); diğer hesaplarda işlem açılmadı.")
                await self._finish(conf, ConfirmationStatus.REJECTED, text,
                                   refused=f"#{into.id} işlemi onay beklerken kapanıyordu")
                return text
            approved = plan             # (as the owner approved it: a re-ask shows this, never the trade's moves)
            size_stop: float | None = None
            base = into if into is not None else (early if same else None)
            if base is not None:
                # The trader moved the trade's stop / targets while the question waited (applied to the early
                # accounts): the others open with the trade's levels as they are now, like a catch-up open - except
                # what the owner corrected himself (his value differs from the first reading): that stands. A moved
                # stop never sizes the position (the signal's own stop does, see _open_on_broker size_stop). The same
                # for a fresh trade of the same idea (the early trade never held it, or only its own rules ended it).
                first = base.plan
                update: dict[str, Any] = {}
                if (_same_price(plan.stop_loss, first.stop_loss)
                        and not _same_price(base.current_stop_loss, first.stop_loss)):
                    update["stop_loss"] = base.current_stop_loss
                    size_stop = plan.stop_loss
                if ([tp.price for tp in plan.take_profits] == [tp.price for tp in first.take_profits]
                        and [tp.price for tp in base.current_take_profits] != [tp.price for tp in first.take_profits]):
                    update["take_profits"] = list(base.current_take_profits)
                if update:
                    plan = plan.model_copy(update=update)
            note = await self._early_kept_note(conf)
            limit = self.config.risk.max_open_trades
            # (the early accounts' trade is this signal itself: it never counts against its own approval)
            active = [t for t in await self.db.active_trades() if into is None or t.id != into.id]
            if guards.max_open_trades_reached(active, limit):
                text = (f"⛔ Açık işlem sınırına ({limit}) ulaşıldı; işlem açılmadı.\n"
                        f"{self._limit_filled_by(active)}" + (f"\n{note}" if note else ""))
                await self._finish(conf, ConfirmationStatus.REJECTED, text,
                                   refused=f"açık işlem sınırı ({limit}) doluydu")
                return text
            # Re-check existing trades like the automatic path does: since the question was asked, the
            # same signal may have been executed (a repost, or a reply built on the same message).
            known = {(i.code, i.message_tr) for i in conf.issues}
            fresh = [i for i in await self._trade_issues(plan, conf.source_chat_id,
                                                         exclude_trade=early.id if early is not None else None)
                     if (i.code, i.message_tr) not in known]
            if fresh:
                return await self._reask_open(conf, approved, fresh)
            problem = await self._approval_price_problem(plan, conf.action.symbol)
            if problem:
                text = f"⛔ {esc(problem)} — işlem açılmadı." + (f"\n{note}" if note else "")
                await self._finish(conf, ConfirmationStatus.REJECTED, text, refused=problem[:1].lower() + problem[1:])
                return text
            # Mark first: a crash during execution must never leave it approvable again.
            conf.status = ConfirmationStatus.APPROVED
            conf.awaiting_correction = False
            await self.db.save_confirmation(conf)
            self._disarm_expiry(conf.id)
            try:
                try:
                    result = await self.execute_open(plan, raw_symbol=conf.action.symbol, skip=skip, into=into,
                                                     size_stop=size_stop)
                except _IntoEnded as ended:
                    # The trader closed / cancelled it while this approval was being checked (found under its lock).
                    gone = ended.trade
                    if gone is not None and (gone.status is TradeStatus.FAILED
                                             or await self._early_ended_alone(gone)):
                        # (never held by the early accounts, or only their own waiting-entry rules ended it: as at
                        # the top of this approval, the others open as a fresh trade)
                        result = await self.execute_open(plan, raw_symbol=conf.action.symbol, skip=skip,
                                                         size_stop=size_stop)
                    else:
                        how = ("kapanıyor" if gone is not None and gone.status in ACTIVE_TRADE
                               else "kapandı" if gone is not None and gone.status is TradeStatus.CLOSED
                               else "iptal edildi")
                        text = (f"⛔ #{into.id if into is not None else '?'} işlemi ({_names(skip or early_names)}) "
                                f"onay beklerken {how}; diğer hesaplarda işlem açılmadı.")
                        await self._finish(conf, ConfirmationStatus.REJECTED, text, refused=f"işlem onay beklerken {how}")
                        return text
            except Exception as exc:
                logger.exception("execute_open failed for confirmation %s", conf.id)
                result = f"🚨 İşlem açılırken hata: <code>{esc(exc)}</code>"
            if apart:
                result += f"\n{apart}"
        await self._finish(conf, ConfirmationStatus.APPROVED, result)
        return result

    async def _reask_open(self, conf: PendingConfirmation, plan: TradePlan, fresh: list[ValidationIssue]) -> str:
        """Something new conflicts with an approved signal: do not execute; ask again showing it."""
        new_id = await self._new_conf_id()
        reasons = " ".join(i.message_tr for i in fresh)
        text = (f"♻️ Onay beklerken durum değişti: {esc(reasons)} İşlem açılmadı; yeni onay #{new_id} gönderildi "
                "(yine de açılsın istiyorsanız orada onaylayın).")
        await self._finish(conf, ConfirmationStatus.SUPERSEDED, text)
        market = await self._price(plan.base_asset, plan.quote_asset, plan.market_type, conf.action.symbol)
        # Questions about other pending confirmations are re-checked: the one it named may be resolved now.
        kept = [i for i in conf.issues if i.code not in _PENDING_CODES]
        pending = await self._pending_issues(plan, conf.source_chat_id, conf.id)
        ev = Evaluation("open", conf.action, plan, merge_issues(fresh, kept, pending),
                        market if market is not None else conf.market_price)
        await self._ask(ev.kind, ev.action, ev.plan, ev.issues, ev.market_price, conf.source_chat_id,
                        list(conf.source_message_ids), conf_id=new_id, early=conf.early)
        await self._log("approval_reasked", {"id": conf.id, "new_id": new_id, "issues": [i.code for i in fresh]})
        return text

    async def _approval_price_problem(self, plan: TradePlan, raw_symbol: str | None) -> str | None:
        price = await self._price(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol, fresh=True)
        if price is None:
            return None      # each broker re-checks its own live quote before ordering
        q = Quote(bid=price, ask=price, last=price)
        tp1 = plan.take_profits[0].price if plan.take_profits else None
        if plan.entry_type is EntryType.LIMIT and plan.entry_price:
            # A resting limit (long: the entry is below the price, short: above it) is checked against its stop
            # only, like _open_on_broker does: its first target may well lie between the entry and today's price
            # (a pullback limit). A limit that is already marketable is filled at once: checked like a market order.
            resting = price > plan.entry_price if plan.side is Side.LONG else price < plan.entry_price
            if resting:
                tp1 = None
        problem = _price_problem(plan.side, q, plan.stop_loss, tp1)
        return problem[0].upper() + problem[1:] if problem else None

    async def _approve_management(self, conf: PendingConfirmation, plan: ManagementPlan) -> str:
        trade = await self.db.get_trade(plan.trade_id)
        if trade is None or trade.status not in ACTIVE_TRADE:
            text = f"⛔ #{plan.trade_id} işlemi artık aktif değil; değişiklik uygulanmadı."
            if trade is not None and self._ends_trade(plan.action, plan.close_fraction):
                text += self._late_close_note(self._close_late_legs(trade.id, "trader işlemi kapattı / iptal etti"))
                await self._late_state(update=self._late_legs_of(trade.id))
            await self._finish(conf, ConfirmationStatus.REJECTED, text,
                               refused=f"#{plan.trade_id} işlemi artık aktif değildi")
            return text
        conf.status = ConfirmationStatus.APPROVED
        await self.db.save_confirmation(conf)
        self._disarm_expiry(conf.id)
        try:
            result = await self.execute_management(plan)
        except Exception as exc:
            logger.exception("execute_management failed for confirmation %s", conf.id)
            result = f"🚨 Uygulanırken hata: <code>{esc(exc)}</code>"
        await self._finish(conf, ConfirmationStatus.APPROVED, result)
        return result

    async def request_correction(self, conf_id: str) -> str:
        if not self._accepting:
            return SHUTDOWN_TEXT
        if self._starting:
            return STARTING_TEXT
        asked = await self._get_confirmation(conf_id)
        if asked is not None and asked.kind == "catch_up":
            decider = (asked.catch_up or {}).get("decider")
            return NO_CORRECTION_FRIEND_TEXT if decider is not None and decider == self._friend_chat \
                else NO_CORRECTION_TEXT
        # Only one confirmation waits for a correction text at a time.
        for other in await self.db.pending_confirmations():
            if other.awaiting_correction and other.id != conf_id:
                async with self._conf_lock(other.id):
                    fresh = await self.db.get_confirmation(other.id)
                    if fresh is not None and fresh.awaiting_correction:
                        fresh.awaiting_correction = False
                        await self.db.save_confirmation(fresh)
        async with self._conf_lock(conf_id):
            conf = await self.db.get_confirmation(conf_id)
            if conf is None or conf.status is not ConfirmationStatus.PENDING:
                return "Bu onay artık geçerli değil."
            conf.awaiting_correction = True
            # Give the owner time to type.
            min_expiry = self._now() + timedelta(seconds=self.config.notifier.confirm_timeout_sec)
            if utc(conf.expires_at) < min_expiry:
                conf.expires_at = min_expiry
                self._arm_expiry(conf)
            await self.db.save_confirmation(conf)
        return f"✏️ Onay #{esc(conf_id)} için düzeltmenizi bekliyorum."

    async def awaiting_correction_id(self) -> str | None:
        found = [c for c in await self.db.pending_confirmations() if c.awaiting_correction]
        return found[-1].id if found else None

    async def handle_correction(self, conf_id: str, correction_text: str) -> str:
        text = (correction_text or "").strip()
        if not text:
            return "Düzeltme metni boş."
        if not self._accepting:
            return SHUTDOWN_TEXT
        if self._starting:
            return STARTING_TEXT
        async with self._conf_lock(conf_id):
            conf = await self.db.get_confirmation(conf_id)
            if conf is None or conf.status is not ConfirmationStatus.PENDING:
                status = _CONF_STATUS_TR.get(conf.status, conf.status.value) if conf else "bulunamadı"
                return f"Bu onay artık geçerli değil ({status})."
            msgs = await self._source_messages(conf)
            reply_to = await self._reply_context(conf.source_chat_id, msgs)
            route, title = await self._conf_route(conf, msgs)
            ctx = await self._parse_context(route, title, reply_to, correction_text=text,
                                            previous_action=conf.action)
            try:
                result = await self.parser.parse(msgs, ctx)
            except Exception as exc:
                logger.warning("Correction parse failed: %s", exc)
                return f"⚠️ Düzeltme okunamadı ({esc(exc)}). Lütfen tekrar yazın."
            actions = [a for a in result.actions if a.action is not ActionType.NONE]
            if not actions:
                out = "❌ Düzeltmeye göre işlem talimatı yok; işlem yapılmadı."
                note = await self._early_kept_note(conf) if conf.kind != "manage" else ""
                out += f" {note}" if note else ""
                await self._finish(conf, ConfirmationStatus.REJECTED, out)
                return out
            action = actions[0]
            if not action.used_message_ids:
                action = action.model_copy(update={"used_message_ids": list(conf.source_message_ids)})
            ev = await self.evaluate(action, conf.source_chat_id, reply_to=reply_to, exclude_conf=conf.id,
                                     route=route, exclude_trade=self._early_trade_id(conf))
            assert ev is not None
            ev.issues = merge_issues(ev.issues, self._topic_unknown_issues(ev, route))
            if len(actions) > 1:
                ev.issues.append(_issue("multiple_actions",
                                        "Düzeltmede birden fazla talimat var; yalnızca ilki gösteriliyor."))
            new_id = await self._new_conf_id()
            await self._finish(conf, ConfirmationStatus.SUPERSEDED, f"♻️ Düzeltildi → yeni onay #{new_id}")
        # (asked, never opened at once: the early accounts' trade, if any, is carried on - never sent it again)
        new = await self._ask_eval(ev, conf.source_chat_id, conf_id=new_id, early=conf.early)
        if new.plan is None:
            return f"♻️ Düzeltme işlendi ama hâlâ eksik bilgi var (onay #{new.id}). ✏️ Düzelt ile tekrar yazın."
        return f"♻️ Düzeltme işlendi; yeni onay gönderildi (#{new.id}). Doğruysa ✅ Onayla'ya basın."

    async def _source_messages(self, conf: PendingConfirmation) -> list[StoredMessage]:
        msgs = await self._load_messages(conf.source_chat_id, conf.source_message_ids)
        if not msgs:   # deleted / never stored: give the parser what we understood
            msgs = [StoredMessage(chat_id=conf.source_chat_id, message_id=0, date=utc(conf.created_at),
                                  text=conf.action.summary_tr or "", consumed=True)]
        return msgs

    # ------------------------------------------------------------------ edits
    async def on_message_edited(self, msg: StoredMessage) -> None:
        if not self._accepting:
            logger.info("Shutting down: edit of %s/%s not processed", msg.chat_id, msg.message_id)
            return
        try:
            # A batch of this sender may be parsing / executing this very message right now. Wait for it,
            # so the lookups below see the trade or confirmation it created and the edit is never lost.
            async with self._sender_lock(stream_key(msg.chat_id, msg.sender_id, msg.topic_id)):
                fresh = await self.db.get_message(msg.chat_id, msg.message_id)
            current = fresh or msg
            trade = await self.db.find_trade_by_message(msg.chat_id, msg.message_id)
            if trade is not None:
                if trade.status in ACTIVE_TRADE:
                    await self._edited_trade_signal(trade, current)
                # A question still open for the other accounts of a trade that confirm_open: false accounts took
                # before the answer is read again too (its "Evet" must open what the message says now).
                for conf in await self.db.pending_confirmations():
                    if (conf.early and self._early_trade_id(conf) == trade.id
                            and conf.source_chat_id == msg.chat_id and msg.message_id in conf.source_message_ids):
                        await self._edited_confirmation(conf.id)
                return
            for conf in await self.db.pending_confirmations():
                if conf.source_chat_id == msg.chat_id and msg.message_id in conf.source_message_ids:
                    await self._edited_confirmation(conf.id)
                    return
            if fresh is not None and not fresh.consumed:
                await self.on_messages_ready(msg.chat_id, msg.sender_id, current.topic_id)
                return
            await self._edited_consumed_message(current)
        except Exception as exc:
            logger.exception("on_message_edited failed for %s/%s", msg.chat_id, msg.message_id)
            await self._notify(f"Düzenlenen mesaj işlenemedi: <code>{esc(exc)}</code>", Severity.ERROR)

    async def _edited_consumed_message(self, msg: StoredMessage) -> None:
        """An already handled message with no trade and no pending question was edited (e.g. read as
        "none" or dropped by the prefilter, then edited into a signal). Read the current version again;
        anything it now says is ASKED, never executed automatically."""
        age = (self._now() - utc(msg.date)).total_seconds()
        if age > EDIT_REPROCESS_MAX_AGE_SEC:
            logger.info("Edit of old message %s/%s (%.0fs) ignored", msg.chat_id, msg.message_id, age)
            return
        route, title = self._route_of([msg])
        if self.config.telegram.topics and route is None:
            logger.info("Edit of %s/%s in a topic that is not followed (%r) ignored", msg.chat_id, msg.message_id,
                        title)
            return
        if not await self._worth_reading([msg], route):
            logger.debug("Edit of %s/%s: prefilter says not relevant", msg.chat_id, msg.message_id)
            return
        reply_to = await self._reply_context(msg.chat_id, [msg])
        ctx = await self._parse_context(route, title, reply_to)
        try:
            result = await self.parser.parse([msg], ctx)
        except Exception as exc:
            await self._notify(
                f"Daha önce işlem talimatı sayılmayan bir mesaj düzenlendi ama okunamadı ({esc(exc)}).\n"
                f"Mesaj: <i>{esc(_excerpt([msg]))}</i>\nİşlem yapılmadı; gerekiyorsa elle kontrol edin.",
                Severity.WARNING,
            )
            return
        # A management instruction this message already ran (automatically or approved): the edit is
        # usually a typo fix. The same reading again is ignored; a different one is asked, saying clearly
        # that the original was already applied. Nothing is ever re-applied automatically.
        applied = await self._applied_records(msg.chat_id, [msg.message_id])
        applied_text = "; ".join(self._applied_text(r) for r in applied)
        actions = self._fill_used_ids([a for a in result.actions if a.action is not ActionType.NONE],
                                      [msg.message_id])
        if not actions:
            logger.info("Edit of %s/%s is still not a trading instruction", msg.chat_id, msg.message_id)
            if applied:
                await self._notify(
                    "✏️ Daha önce <b>uygulanmış</b> bir talimatın mesajı düzenlendi; yeni hali işlem "
                    f"talimatı içermiyor.\nUygulanan: {esc(applied_text)}\nMesaj: <i>{esc(_excerpt([msg]))}</i>\n"
                    "Uygulanan değişiklik geri alınmadı; gerekiyorsa elle kontrol edin.",
                    Severity.WARNING,
                )
            return
        edited = _issue("edited_after_read",
                        "Daha önce işlenmiş bir mesaj sonradan düzenlendi; yeni hali otomatik uygulanmaz, size "
                        "soruluyor.")
        await self._log("edited_reparsed", {"chat_id": msg.chat_id, "message_id": msg.message_id,
                                            "actions": [a.model_dump(mode="json") for a in actions],
                                            "applied": [r.get("plan_id") for r in applied]})
        for action in actions:
            if action.action is ActionType.OPEN and await self._is_paused():
                await self._notify(f"Duraklatıldı: düzenlenen sinyal atlandı ({esc(action.summary_tr or '?')})",
                                   Severity.INFO)
                continue
            ev = await self.evaluate(action, msg.chat_id, reply_to=reply_to, route=route)
            if ev is None:
                continue
            if ev.ignored is not None:
                logger.info("Edit of %s/%s: %s; ignored", msg.chat_id, msg.message_id, ev.ignored)
                continue
            if applied:
                same = [r for r in applied if self._same_as_applied(r, action, ev.plan)]
                if same:
                    logger.info("Edit of %s/%s reads the instruction already applied (%s) again; ignored",
                                msg.chat_id, msg.message_id, self._applied_text(same[0]))
                    await self._log("edited_applied_unchanged", {
                        "chat_id": msg.chat_id, "message_id": msg.message_id,
                        "plan_id": same[0].get("plan_id"), "action": action.model_dump(mode="json"),
                    })
                    continue
                plan_summary = ev.plan.summary_tr if isinstance(ev.plan, (TradePlan, ManagementPlan)) else ""
                new_text = plan_summary or action.summary_tr or action.action.value
                note = _issue(
                    "edited_after_applied",
                    f"Bu mesajdaki talimat ZATEN UYGULANDI: {applied_text}. Mesaj sonradan düzenlendi; yeni "
                    f"okuma: {new_text}. Onaylarsanız yeni okuma AYRICA uygulanır; ilk uygulanan geri alınmaz.",
                )
                ev.issues = merge_issues([note], [i for i in ev.issues if i.code != "message_already_applied"])
            else:
                ev.issues = merge_issues([edited], ev.issues)
            await self._ask_eval(ev, msg.chat_id)

    async def _edited_trade_signal(self, trade: TradeRecord, msg: StoredMessage) -> None:
        """Never auto-apply edits: build MOVE_SL / MOVE_TP proposals and ask."""
        chat_id = trade.plan.source_chat_id
        msgs = await self._load_messages(chat_id, trade.plan.source_message_ids)
        if all(m.message_id != msg.message_id for m in msgs):
            msgs.append(msg)
        reply_to = await self._reply_context(chat_id, msgs)
        route = self._route_named(trade.plan.route)
        title = self._route_of(msgs)[1]
        ctx = await self._parse_context(route, title, reply_to)
        try:
            result = await self.parser.parse(msgs, ctx)
        except Exception as exc:
            await self._notify(f"#{trade.id} sinyal mesajı düzenlendi ama okunamadı: {esc(exc)}. Elle kontrol edin.",
                               Severity.WARNING)
            return
        new_sl: float | None = None
        new_tps: list[TakeProfit] | None = None
        sl_told = tps_told = False          # read as an instruction (move the stop / targets), not as signal levels
        confidence = 1.0
        for a in result.actions:
            if a.action in (ActionType.OPEN, ActionType.INCOMPLETE):
                base, _q, _t = asset_of(a)
                if (a.side is not None and a.side is not trade.plan.side) or (base and base != trade.plan.base_asset):
                    await self._notify(
                        f"#{trade.id} sinyal mesajı düzenlendi: varlık/yön değişmiş görünüyor "
                        f"({esc(a.summary_tr)}). Açık işleme otomatik uygulanamaz; elle kontrol edin.",
                        Severity.WARNING,
                    )
                    continue
                if a.stop_loss is not None:
                    new_sl, sl_told = a.stop_loss, False
                if a.take_profits:
                    new_tps, tps_told = list(a.take_profits), False
                confidence = min(confidence, a.confidence)
            elif a.action is ActionType.MOVE_SL and a.target_trade_id in (None, trade.id):
                new_sl = a.new_stop_loss if not a.move_sl_to_entry else trade.plan.entry_price
                sl_told = True
                confidence = min(confidence, a.confidence)
            elif a.action is ActionType.MOVE_TP and a.target_trade_id in (None, trade.id) and a.take_profits:
                new_tps, tps_told = list(a.take_profits), True
                confidence = min(confidence, a.confidence)

        edited = _issue("signal_edited", "Sinyal mesajı düzenlendi.")
        proposals: list[ParsedAction] = []
        common = dict(base_asset=trade.plan.base_asset, side=trade.plan.side, target_trade_id=trade.id,
                      refers_to_message_id=msg.message_id, used_message_ids=[msg.message_id], confidence=confidence)
        # Only what the trader changed IN THE SIGNAL is proposed: the levels read from the edited text against the
        # signal's own levels (trade.plan). A stop or target moved since ("entry stop attık", new targets) is no
        # edit: a typo fix of the signal must never offer to put the original stop back (more risk again). (An
        # instruction read from the edited text is compared with the trade's current levels, as it would be applied.
        # Nothing is proposed that would not change the trade.)
        if (new_sl is not None and not _same_price(new_sl, trade.current_stop_loss)
                and (sl_told or not _same_price(new_sl, trade.plan.stop_loss))):
            proposals.append(ParsedAction(
                action=ActionType.MOVE_SL, new_stop_loss=new_sl,
                summary_tr=f"Sinyal düzenlendi: {trade.plan.base_asset} stop {fmt_price(trade.current_stop_loss)} → "
                           f"{fmt_price(new_sl)}",
                **common,
            ))
        signal_prices = sorted({tp.price for tp in trade.plan.take_profits})
        current_prices = sorted({tp.price for tp in trade.current_take_profits})
        read_prices = sorted({tp.price for tp in new_tps or []})
        if (new_tps is not None and read_prices != current_prices
                and (tps_told or read_prices != signal_prices)):
            proposals.append(ParsedAction(
                action=ActionType.MOVE_TP, take_profits=new_tps,
                summary_tr=f"Sinyal düzenlendi: {trade.plan.base_asset} hedefler → "
                           + " / ".join(fmt_price(tp.price) for tp in new_tps),
                **common,
            ))
        if not proposals:
            logger.info("Edit of %s/%s does not change trade #%s levels", msg.chat_id, msg.message_id, trade.id)
            return
        for action in proposals:
            ev = await self._evaluate_management(action, chat_id, None, route=route)
            ev.issues = merge_issues([edited], ev.issues)
            await self._ask_eval(ev, chat_id)

    async def _edited_confirmation(self, conf_id: str) -> None:
        async with self._conf_lock(conf_id):
            conf = await self.db.get_confirmation(conf_id)
            if conf is None or conf.status is not ConfirmationStatus.PENDING:
                return
            msgs = await self._source_messages(conf)
            reply_to = await self._reply_context(conf.source_chat_id, msgs)
            route, title = await self._conf_route(conf, msgs)
            ctx = await self._parse_context(route, title, reply_to)
            try:
                result = await self.parser.parse(msgs, ctx)
            except Exception as exc:
                await self._notify(f"Onay #{esc(conf_id)}: kaynak mesaj düzenlendi ama okunamadı ({esc(exc)}).",
                                   Severity.WARNING)
                return
            actions = [a for a in result.actions if a.action is not ActionType.NONE]
            if not actions:
                note = await self._early_kept_note(conf) if conf.kind != "manage" else ""
                await self._finish(conf, ConfirmationStatus.SUPERSEDED,
                                   "♻️ Mesaj düzenlendi; artık işlem talimatı görünmüyor — işlem yapılmadı."
                                   + (f" {note}" if note else ""))
                return
            action = actions[0]
            if not action.used_message_ids:
                action = action.model_copy(update={"used_message_ids": list(conf.source_message_ids)})
            ev = await self.evaluate(action, conf.source_chat_id, reply_to=reply_to, exclude_conf=conf.id,
                                     route=route, exclude_trade=self._early_trade_id(conf))
            assert ev is not None
            ev.issues = merge_issues([_issue("signal_edited", "Sinyal mesajı düzenlendi.")], ev.issues,
                                     self._topic_unknown_issues(ev, route))
            new_id = await self._new_conf_id()
            await self._finish(conf, ConfirmationStatus.SUPERSEDED, f"♻️ Mesaj düzenlendi → yeni onay #{new_id}")
        await self._ask_eval(ev, conf.source_chat_id, conf_id=new_id, early=conf.early)

    # ------------------------------------------------------------------ owner commands
    async def status_text(self) -> str:
        trades = await self.db.active_trades()
        pending = [*await self.db.pending_confirmations(), *await self._catch_up_pending()]
        mode = "🧪 DRY-RUN (gerçek emir gönderilmez)" if self.config.dry_run else "🔴 CANLI"
        paused = await self._is_paused()
        lines = [
            "📊 <b>Durum</b>",
            f"Mod: {mode}",
            "Yeni işlemler: " + ("⏸ duraklatıldı" if paused else "▶️ kopyalanıyor"),
        ]
        broker_bits = [f"✅ {esc(b.name)}" for b in self.brokers]
        broker_bits += [f"⏳ {esc(n)} (bağlanıyor)" for n in sorted(self._connecting)]
        broker_bits += [f"❌ {esc(n)}" + (" (yeniden deneniyor)" if n in self._retrying else "")
                        for n in self.failed_brokers]
        lines.append("Brokerlar: " + (", ".join(broker_bits) or "yok"))
        if self.config.telegram.topics:
            lines.append(self._routes_text())
        n_open = sum(1 for t in trades if t.status is TradeStatus.OPEN)
        n_pending = sum(1 for t in trades if t.status is TradeStatus.PENDING)
        n_virtual = sum(1 for _tid, p in await self.db.active_broker_positions() if is_virtual_pending(p))
        lines.append(f"Aktif işlem: {len(trades)} (açık {n_open}, bekleyen emir {n_pending})"
                     + (f" · sanal tetik bekleyen {n_virtual}" if n_virtual else ""))
        lines.append(f"Bekleyen onay: {len(pending)}")
        lines.append(f"Risk: 1R = {esc(self._risk_per_r_text())}")
        return "\n".join(lines)

    async def positions_text(self, accounts: Collection[str] | None = None) -> str:
        """``accounts``: only the trades these accounts are in, and only their lines (the friend's /pozisyonlar)."""
        trades = await self.db.active_trades()
        if accounts is not None:
            mine = []
            for t in trades:
                if (any(p.broker in accounts and p.status in ACTIVE_POSITION
                        for p in await self.db.broker_positions(t.id))
                        or any(leg.broker in accounts for leg in self._late_legs_of(t.id))):
                    mine.append(t)
            trades = mine
        if not trades:
            return "📂 Açık işlem yok."
        lines = [f"📂 <b>Açık işlemler</b> ({len(trades)})"]
        for t in trades:
            lines.append("")
            lines.append(fmt.format_trade_line(t) + (f" · 📁 {esc(t.plan.route)}" if t.plan.route else ""))
            hit, _share = tp_progress(t, [p for p in await self.db.broker_positions(t.id)
                                          if accounts is None or p.broker in accounts])
            tps = " / ".join(fmt_price(tp.price) + (" ✔" if h else "")
                             for tp, h in zip(t.current_take_profits, hit)) or "yok"
            price = await self._price(t.plan.base_asset, t.plan.quote_asset, t.plan.market_type)
            lines.append(f"🎯 TP: {tps}" + (f" · 💹 anlık {fmt_price(price)}" if price else ""))
            for p in await self.db.broker_positions(t.id):
                if accounts is not None and p.broker not in accounts:
                    continue
                if is_virtual_pending(p):
                    bits = [f"• {esc(p.broker)}: {pos_status_text(p)}", waiting_entry_text(p, owner=accounts is None)]
                else:
                    bits = [f"• {esc(p.broker)}: {_POS_STATUS_TR.get(p.status, p.status.value)}",
                            f"{_qty(p.remaining_quantity if p.status is PositionStatus.OPEN else p.quantity)}"]
                if p.avg_entry_price:
                    bits.append(f"giriş {fmt_price(p.avg_entry_price)}")
                if p.stop_loss is not None:
                    bits.append(f"stop {fmt_price(p.stop_loss)}")
                cs = p.data.get("contract_size")
                if (price and p.avg_entry_price and p.status is PositionStatus.OPEN
                        and isinstance(cs, (int, float)) and cs > 0):
                    direction = 1.0 if p.side is Side.LONG else -1.0
                    upnl = (price - p.avg_entry_price) * p.remaining_quantity * float(cs) * direction
                    bits.append(f"~K/Z {upnl:+.2f}")
                if p.dry_run:
                    bits.append("dry-run")
                if close_wanted(p) is not None:
                    bits.append("⏳ kapatılması bekleniyor (bot yeniden deniyor)")
                elif manage_wanted(p) is not None:
                    owed = self._owed_what(manage_wanted(p) or {})
                    bits.append(f"⏳ bekleyen değişiklik: {esc(owed)} (bot uygulamayı deniyor)")
                lines.append(" · ".join(bits))
            for leg in self._late_legs_of(t.id):
                if accounts is not None and leg.broker not in accounts:
                    continue
                lines.append(f"• {esc(leg.broker)}: ⏳ açılış sürüyor, broker henüz yanıt vermedi")
        return "\n".join(lines)

    async def balances_text(self, accounts: Collection[str] | None = None) -> str:
        """``accounts``: only these (the friend's /bakiye)."""
        lines = ["💰 <b>Bakiyeler</b>"]

        async def one(b: Broker) -> str:
            try:
                equity = await asyncio.wait_for(b.get_equity(), READ_TIMEOUT_SEC)
                free = await asyncio.wait_for(b.get_free_margin(), READ_TIMEOUT_SEC)
                ccy = self._currency.get(b.name) or await asyncio.wait_for(b.account_currency(), READ_TIMEOUT_SEC)
                tag = " <i>(dry-run)</i>" if b.kind.startswith("dry-run") else ""
                return f"• {esc(b.name)}: {_money(equity)} {esc(ccy)} (serbest {_money(free)}){tag}"
            except asyncio.CancelledError:
                if not stray_cancel():
                    raise
                return f"• {esc(b.name)}: okunamadı (broker bağlantısı yanıt vermiyor)"
            except Exception as exc:
                return f"• {esc(b.name)}: okunamadı <code>{esc(exc) or type(exc).__name__}</code>"

        lines += await asyncio.gather(*(one(b) for b in self.brokers if accounts is None or b.name in accounts))
        lines += [f"• {esc(n)}: ❌ bağlı değil" for n in self.failed_brokers if accounts is None or n in accounts]
        if len(lines) == 1:
            lines.append("Bağlı broker yok.")
        return "\n".join(lines)

    async def set_paused(self, paused: bool) -> str:
        await self.db.set_state("paused", bool(paused))
        await self._log("paused" if paused else "resumed", {})
        if paused:
            return "⏸ Yeni işlem açma durduruldu. Açık işlemler yönetilmeye devam eder."
        return "▶️ Yeni sinyaller tekrar kopyalanacak."

    async def close_all(self) -> str:
        if not self._accepting:
            return SHUTDOWN_TEXT
        if self._starting:
            return STARTING_TEXT
        trades = await self.db.active_trades()
        # Opens no broker has answered yet, also of trades that are not active (any more): closed on arrival.
        self._close_late_legs(None, "tüm işlemler kapatıldı (/kapat)")
        await self._late_state(update=list(self._late_legs.values()))
        active_ids = {t.id for t in trades}
        orphans = [
            f"• ⏳ {esc(leg.label)} — {esc(leg.broker)}: açılışa henüz yanıt gelmedi; açılırsa hemen kapatılacak"
            for leg in self._late_legs.values() if leg.trade_id not in active_ids
        ]
        if not trades:
            return "\n".join(["Kapatılacak açık işlem yok.", *orphans])
        lines = ["🔒 <b>Tüm işlemler kapatılıyor</b>"]
        now = self._now()
        for t in trades:
            plan = ManagementPlan(
                plan_id=uuid.uuid4().hex[:10], action=ActionType.CLOSE, trade_id=t.id, close_fraction=1.0,
                source_chat_id=t.plan.source_chat_id, summary_tr="tamamı kapatıldı", created_at=now,
            )
            try:
                lines.append(await self.execute_management(plan, notify=False))
            except Exception as exc:
                logger.exception("close_all: trade %s", t.id)
                lines.append(f"🚨 #{t.id}: <code>{esc(exc)}</code>")
        lines += orphans
        await self._log("close_all", {"trades": [t.id for t in trades]})
        return "\n".join(lines)

    # ------------------------------------------------------------------ /pozkapat: one account's positions
    def _account_keys(self) -> dict[str, Broker]:
        """Command name (the account's name or one of its ``aliases``, Turkish-insensitive) -> configured account."""
        keys: dict[str, Broker] = {}
        for b in self.configured_brokers:
            for word in (b.name, *(getattr(b.config, "aliases", None) or [])):
                keys.setdefault(fold_ascii(str(word)), b)
        return keys

    def _accounts_hint(self, allowed: Collection[str] | None = None) -> str:
        parts = []
        for b in self.configured_brokers:
            if allowed is not None and b.name not in allowed:
                continue
            aliases = [str(a) for a in (getattr(b.config, "aliases", None) or [])]
            parts.append(esc(b.name) + (f" ({esc(', '.join(aliases))})" if aliases else ""))
        return ", ".join(parts)

    async def account_close_request(self, args: str, *, allowed: Collection[str] | None = None,
                                    ) -> tuple[str | None, list[AccountCloseTarget]]:
        """``/pozkapat <hesap[,hesap...]> [varlık | #işlem ...]``: (problem, targets). Nothing is closed here. A problem
        (no account, an unknown account, a manual account, an unreadable filter) means no target at all: nothing is
        closed for a command that is partly wrong. Each target lists the trades whose position (or open still in
        flight) on that account the command means."""
        words = re.sub(r"\s*,\s*", ",", (args or "").strip()).split()
        keys = self._account_keys()
        if allowed is not None:
            # The friend: only his own accounts; naming them is optional ("/pozkapat", "/pozkapat xau").
            own = [b for b in self.configured_brokers if b.name in allowed]
            if not own:
                return "Size ait bir hesap yok. Hiçbir pozisyon kapatılmadı.", []
            first = [keys.get(fold_ascii(w)) for w in words[0].split(",") if w] if words else []
            if words and first and all(b is not None for b in first):
                if any(b.name not in allowed for b in first if b is not None):
                    return "Yalnızca kendi hesabınızdaki pozisyonları kapatabilirsiniz. Hiçbir pozisyon kapatılmadı.", []
            else:
                words = [",".join(b.name for b in own), *words]
        if not words:
            return (f"Kullanım: <code>/pozkapat fx1</code> · <code>/pozkapat fx1,fx2</code> · "
                    f"<code>/pozkapat fx2 xau</code>\nHesaplar: {self._accounts_hint()}"), []
        accounts: list[Broker] = []
        if not [w for w in words[0].split(",") if w]:
            return (f"Hangi hesap? Ör. <code>/pozkapat fx1</code>. Hiçbir pozisyon kapatılmadı.\nHesaplar: "
                    f"{self._accounts_hint(allowed)}"), []
        for word in (w for w in words[0].split(",") if w):
            broker = keys.get(fold_ascii(word))
            if broker is None:
                return (f"Bilinmeyen hesap: <b>{esc(word)}</b>. Hiçbir pozisyon kapatılmadı.\n"
                        f"Hesaplar: {self._accounts_hint()}"), []
            if getattr(broker.config, "type", None) == "manual":
                return (f"<b>{esc(broker.name)}</b> elle işlem hesabı; orada pozisyonu bot kapatamaz. Hiçbir pozisyon "
                        "kapatılmadı."), []
            if broker not in accounts:
                accounts.append(broker)
        trade_ids: set[int] = set()
        assets: list[tuple[str, str | None]] = []
        every = [w for w in words[1:] if fold_ascii(w) in ("hepsi", "tumu", "all")]
        if every and len(words) > 2:
            return ("<code>hepsi</code> tek başına yazılır (ör. <code>/pozkapat fx1 hepsi</code>). Hiçbir pozisyon "
                    "kapatılmadı."), []
        if every:
            words = words[:1]
        for word in words[1:]:
            if re.fullmatch(r"#\d+", word):
                trade_ids.add(int(word[1:]))
                continue
            if re.fullmatch(r"\d+", word):         # ("fx 2" for "fx2": never taken as trade #2)
                return (f"<b>{esc(word)}</b> anlaşılamadı (işlem numarası için <code>#{esc(word)}</code> yazın; hesap "
                        f"adını boşluksuz yazın). Hiçbir pozisyon kapatılmadı.\nHesaplar: "
                        f"{self._accounts_hint(allowed)}"), []
            base, quote, _market = normalize_symbol(word)
            if not base or not re.fullmatch(r"[^\W_]+(?:[./:_&-][^\W_]+)*(?:\.P)?", word, re.I) \
                    or not any(ch.isalpha() for ch in word):
                return f"<b>{esc(word)}</b> anlaşılamadı. Hiçbir pozisyon kapatılmadı.", []
            # (a currency pair names its quote too: "eurgbp" is not EURUSD; any other asset by its base)
            assets.append((base, quote if base in FIAT_CURRENCIES else None))
        trades = await self.db.active_trades()
        targets: list[AccountCloseTarget] = []
        for broker in accounts:
            matches: list[tuple[int, str]] = []
            notes: list[str] = []
            for t in trades:
                if words[1:] and not (t.id in trade_ids or any(
                        canonical_asset(t.plan.base_asset) == base and (q is None or (t.plan.quote_asset or "") == q)
                        for base, q in assets)):
                    continue
                positions = await self.db.broker_positions(t.id)
                held = [p for p in positions if p.broker == broker.name and p.status in ACTIVE_POSITION]
                late = any(leg.broker == broker.name for leg in self._late_legs_of(t.id))
                if not held and not late:
                    if broker.name in unknown_open_brokers(t, positions)[0]:
                        notes.append(f"⚠️ #{t.id} {esc(t.plan.base_asset)} {t.plan.side.value.upper()}: "
                                     f"{esc(broker.name)} hesabında açılış emrinin sonucu bilinmiyordu; bot orada "
                                     "pozisyon yönetmiyor. Emir açıldıysa pozisyonu elle kapatın.")
                    continue
                state = pos_status_text(held[0]) if held else "açılış sürüyor"
                matches.append((t.id, f"#{t.id} {t.plan.base_asset} {t.plan.side.value.upper()} ({state})"))
            what = "hepsi" if every else " ".join(words[1:])
            targets.append(AccountCloseTarget(broker=broker.name, matches=sorted(matches), what=what, notes=notes,
                                              every=bool(every)))
        return None, targets

    async def close_on_account(self, broker: str, trade_ids: Sequence[int]) -> str:
        """:meth:`close_on_accounts` for one account."""
        return await self.close_on_accounts([(broker, tid) for tid in trade_ids])

    async def close_on_accounts(self, pairs: Sequence[tuple[str, int]], *, hide_others: bool = False) -> str:
        """Close (a pending entry: cancel) each (account, trade)'s position, and only those: the trade goes on on its
        other accounts (:meth:`execute_management` with ``brokers``). The accounts of one trade go in ONE plan, so
        that they are judged together (e.g. none of them is closed while the trade's last other account has not
        answered its open yet). SHUTDOWN / STARTING text before anything is done. HTML result."""
        if not self._accepting:
            return SHUTDOWN_TEXT
        if self._starting:
            return STARTING_TEXT
        by_trade: dict[int, list[str]] = {}
        for broker, trade_id in pairs:
            names = by_trade.setdefault(int(trade_id), [])
            if broker not in names:
                names.append(broker)
        lines: list[str] = []
        now = self._now()
        for trade_id, brokers in by_trade.items():
            trade = await self.db.get_trade(trade_id)
            if trade is None:
                lines.append(f"#{trade_id} işlemi bulunamadı.")
                continue
            plan = ManagementPlan(
                plan_id=uuid.uuid4().hex[:10], action=ActionType.CLOSE, trade_id=trade_id, close_fraction=1.0,
                source_chat_id=trade.plan.source_chat_id,
                summary_tr=f"{', '.join(brokers)} hesabında kapatıldı (/pozkapat)", created_at=now, brokers=brokers,
            )
            try:
                lines.append(await self.execute_management(plan, notify=False, hide_others=hide_others))
            except Exception as exc:
                logger.exception("pozkapat: trade %s on %s", trade_id, brokers)
                lines.append(f"🚨 #{trade_id} ({esc(', '.join(brokers))}): <code>{esc(exc)}</code>")
        await self._log("pozkapat", {"closes": [[b, t] for t, bs in by_trade.items() for b in bs]})
        return "\n\n".join(lines)

    async def test_parse(self, text: str) -> str:
        now = self._now()
        msg = StoredMessage(chat_id=0, message_id=0, sender_id=None, date=now, text=text)
        ctx = ParseContext(now=now, open_trades=await self._open_trade_summaries())
        try:
            result = await self.parser.parse([msg], ctx)
        except Exception as exc:
            return f"⚠️ Okunamadı: {esc(exc)}"
        return await self.describe_actions(result.actions, chat_id=0)

    async def describe_actions(
        self, actions: list[ParsedAction], *, chat_id: int, route: TopicRoute | None = None
    ) -> str:
        """Owner-facing explanation of what would happen (no side effects). ``route``: as if the messages
        came from that forum topic (None: no topic)."""
        parts = ["🧪 <b>Deneme — işlem açılmaz</b>"]
        if route is not None:
            parts.append(f"📁 Konu: {esc(route.name)} → {esc(', '.join(route.brokers) or 'tüm brokerlar')}")
        elif self.config.telegram.topics:
            parts.append("📁 Konu bilgisi yok: tüm brokerlar ve tüm açık işlemler varsayıldı (gerçek mesajlarda "
                         "yalnızca takip edilen konular okunur).")
        if not actions:
            parts.append("Hiçbir talimat çıkmadı.")
        for action in actions:
            parts.append("")
            parts.append(fmt.format_action(action))
            if action.action is ActionType.NONE:
                unsure = self._none_is_unsure(action)
                parts.append("🤔 Emin olunamadığı için size sorulurdu." if unsure else "💬 Yok sayılırdı.")
                continue
            ev = await self.evaluate(action, chat_id, route=route)
            assert ev is not None
            if ev.ignored is not None:
                parts.append(f"💬 Yok sayılırdı: {esc(ev.ignored)}.")
                continue
            if isinstance(ev.plan, TradePlan):
                parts += ["", fmt.format_plan(ev.plan)]
            elif isinstance(ev.plan, ManagementPlan):
                parts += ["", fmt.format_management(ev.plan, ev.trade)]
            if ev.market_price is not None:
                parts.append(f"💹 Güncel fiyat: {fmt_price(ev.market_price)}")
            parts += fmt.format_issues(ev.issues)
            if ev.kind == "incomplete":
                parts.append("🧩 Devamı beklenirdi; gelmezse size sorulurdu.")
            elif ev.plan is None:
                parts.append("⛔ Bu haliyle uygulanamaz; size düzeltme sorulurdu.")
            elif ev.issues:
                parts.append("🤔 Size onay sorulurdu.")
            else:
                parts.append("✅ Otomatik uygulanırdı.")
        if await self._is_paused():
            parts.append("\n⏸ Not: yeni işlem açma şu an duraklatılmış.")
        return "\n".join(parts)

    async def preview_open(self, plan: TradePlan, *, raw_symbol: str | None = None) -> list[str]:
        """Per-broker sizing preview for a plan (read-only: never places orders). Plain text lines.
        Only the plan's route brokers (``plan.broker_names``) when it names any, like execute_open."""
        lines: list[str] = []
        risk = self._plan_risk(plan)
        brokers = self._plan_brokers(plan)
        if plan.broker_names and not brokers:
            lines.append(f"'{plan.route or '?'}' konusunun brokerı ({', '.join(plan.broker_names)}) bağlı değil; "
                         "işlem başka hesapta açılmaz")
        for b in brokers:
            try:
                if not self._takes(b, plan):
                    lines.append(f"{b.name}: kripto konusundaki altın / forex sinyalini almaz (Fx konusundan alır)"
                                 if self._fx_left_to_fx_topic(b, plan)
                                 else f"{b.name}: bu varlığa izin verilmiyor (allowed_assets)")
                    continue
                sym = await b.resolve_symbol(plan.base_asset, plan.quote_asset, plan.market_type, raw_symbol)
                if sym is None:
                    lines.append(f"{b.name}: {plan.base_asset} bu hesapta yok")
                    continue
                equity = await b.get_equity()
                ccy = self._currency.get(b.name) or await b.account_currency()
                quote = await b.get_quote(sym)
                mult = price_multiplier(sym.extra)
                offset, offset_problem = await self._compute_price_offset(b, plan, quote, mult)
                if offset_problem:
                    lines.append(f"{b.name}: {offset_problem} (işlem açılmazdı)")
                    continue
                stop = shift_price(plan.stop_loss * mult, offset)
                signal_entry = shift_price(plan.entry_price * mult, offset) if plan.entry_price else None
                amount = broker_risk_amount(b, equity, plan)
                entry = float(signal_entry or 0.0)
                warnings: list[str] = []
                live, capped = entry, False
                if plan.entry_type is EntryType.MARKET:      # sized like _open_on_broker does
                    live = quote.entry_price_for(plan.side)
                    entry, capped = market_sizing_entry(
                        plan.side, live, stop, signal_entry,
                        getattr(risk, "max_size_multiple", DEFAULT_MAX_SIZE_MULTIPLE))
                size = await b.size_position(sym, plan.side, entry, stop, amount)
                if capped:
                    real = capped_real_risk(size, sym.contract_size, sym.quote_asset, ccy, live, entry, stop)
                    warnings.append(size_cap_warning(amount, live, entry, stop, ccy, real=real))
                warnings += size.warnings
                lev = f", kaldıraç {fmt.fmt_number(size.leverage)}x" if size.leverage else ""
                lines.append(
                    f"{b.name}: {sym.broker_symbol} miktar {_qty(size.quantity)}, risk {_money(amount)} {ccy} "
                    f"(stopta ~{_money(size.est_loss_at_sl)}), büyüklük {_money(size.notional)}{lev}, "
                    f"bakiye {_money(equity)} {ccy}"
                    + (f" ({offset_text(offset)})" if offset else "")
                    + (" ⚠️ " + "; ".join(warnings) if warnings else "")
                )
            except asyncio.CancelledError:
                if not stray_cancel():
                    raise
                lines.append(f"{b.name}: broker bağlantısı yanıt vermiyor")
            except Exception as exc:
                lines.append(f"{b.name}: {exc}")
        return lines


__all__ = ["Engine", "Evaluation", "BrokerOutcome", "asset_of", "managed_asset", "merge_issues",
           "is_transient_parse_error", "filled_tp_prices", "tp_progress", "stream_key", "stray_cancel", "near_entry",
           "LEG_DEADLINE_SEC"]
