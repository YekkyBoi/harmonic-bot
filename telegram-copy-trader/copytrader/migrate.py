"""``python -m copytrader migrate``: bring an existing config.yaml up to date for this version.

Only the settings listed in :func:`plan_changes` are touched, each only when it is not already as wanted.

How the file is written
-----------------------
1. Text edit (the normal case): the file is edited as TEXT at the positions PyYAML reports for the nodes, so
   comments, key order, quoting, line endings and ``${VAR}`` placeholders stay byte for byte. An existing
   value is replaced in place, a missing key becomes a new line after the last line of its section.
2. Verification: the old and the new text are parsed again; the ONLY differences must be the planned keys
   (values, types and key order are compared) and every ``${...}`` placeholder must still be there.
3. Fallback: when the text edit is not possible (unusual layout) or does not verify, the file is rewritten
   through PyYAML instead (same values and key order, placeholders kept; comments and the original layout are
   lost) and verified the same way.
4. ``config.yaml.yedek-<timestamp>`` is written before the file is replaced. The new file must load through
   the app's real loader (with the variables of ``.env``) and show the wanted values there; otherwise the old
   content is put back and :class:`MigrationError` is raised.

Placeholders are never expanded and nothing is read from the environment into the file.
"""

from __future__ import annotations

import json
import os
import re
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from .config import AppConfig, Mt5BridgeBrokerConfig, NotifierConfig, RiskConfig, TopicRoute, load_config
from .errors import ConfigError

MAX_OPEN_TRADES = 25              # risk.max_open_trades is raised to this when it is lower
BINANCE_BROKER = "binance"        # broker names of the owner's config
FX_BROKER = "fx"
TICKMILL_BROKER = "tickmill"      # the friend's account
FX2_BROKER = "fx2"                # the owner's BEM Funding account
# The owner's own accounts that open an unsure signal without his answer (step 11; the manual breakout account is not)
FX2_TP_AT_R = 1.9               # step 14: fx2's fixed target (R) and the line above which the trader's close is held
FX2_TP_AT_R_FROM = 1.5
OWN_NO_CONFIRM_BROKERS = (BINANCE_BROKER, FX_BROKER, FX2_BROKER)
TICKMILL_COMPANY = "Tickmill"
# The friend's two requests the owner approved: 1R 45 -> 50 USD (only from exactly 45, and only together with the
# first lot_rounding of the block: a later manual 45 stays), and sizes rounded to the NEAREST lot step - rounded UP
# since the second round of requests (step 9 of plan_changes).
TICKMILL_OLD_RISK_USD, TICKMILL_NEW_RISK_USD = 45, 50
# Manual override of the Tickmill terminal search (also set by ``guncelle.py --tickmill-terminal``): the path of its
# terminal64.exe (or of its folder), or one of TERMINAL_OFF to stay on MetaApi.
TICKMILL_TERMINAL_ENV = "COPYTRADER_TICKMILL_TERMINAL"
TERMINAL_OFF = frozenset({"yok", "off", "metaapi", "kapali", "kapalı", "hayir", "hayır", "no"})
TERMINAL_EXE = "terminal64.exe"
# Step 12: the owner's own Vantage MetaTrader 5 account (his decisions: GBP account, 1R = 20 GBP, the kripto and fx
# topics, no limit order - its own price touching the entry opens it at market -, no question, no daily brake).
VANTAGE_BROKER = "vantage"
VANTAGE_COMPANY = "Vantage"
VANTAGE_ENV = ("VANTAGE_LOGIN", "VANTAGE_PASSWORD", "VANTAGE_SERVER")
VANTAGE_TERMINAL_ENV = "COPYTRADER_VANTAGE_TERMINAL"   # (guncelle.py --vantage-terminal) the terminal64.exe to use
VANTAGE_RISK, VANTAGE_CURRENCY = 20, "GBP"
VANTAGE_ROUTES = ("kripto", "fx")
# Step 15: the owner's own second Tickmill MetaTrader 5 account for the Essiloss group (his decisions, 30.11: 1R = 20 USD,
# as vantage: no question, no daily brake, a limit waits for the account's own price; only the group's two chart
# topics, only this account; the friend's group copy stays the KLAN group's alone).
ESS_BROKER = "ess"
ESS_COMPANY = "Tickmill"
ESS_ENV = ("ESS_LOGIN", "ESS_PASSWORD", "ESS_SERVER")
ESS_CHAT_ENV = "ESS_CHAT"                          # the Essiloss group's id (-100...), written into .env by the owner
ESS_TERMINAL_ENV = "COPYTRADER_ESS_TERMINAL"       # (guncelle.py --ess-terminal) the terminal64.exe to use
ESS_RISK = 20
ESS_ACCOUNT, ESS_SESSION = "essiloss", "data/telegram_essiloss"   # the owner's other Telegram account (in that group)
ESS_ROUTES = (
    {"name": "ess-kripto", "title_contains": ["Ess-crypto-charts"], "brokers": [ESS_BROKER], "kind": "crypto",
     "explicit_market_drift": "follow"},
    {"name": "ess-fx", "title_contains": ["Ess-forex-charts"], "brokers": [ESS_BROKER], "kind": "fx"},
)

_PLACEHOLDER = re.compile(r"\$\{[^}]*\}")
_PLAIN_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_YAML_WORDS = frozenset({"true", "false", "yes", "no", "on", "off", "null", "y", "n"})
_MISSING = object()


class MigrationError(ConfigError):
    """The config could not be migrated; the file on disk is the old one. ``str(err)`` is Turkish."""


class _TextEditUnsupported(Exception):
    """The text-level edit cannot be done reliably for this file (the PyYAML rewrite is used instead)."""


@dataclass
class Change:
    path: tuple[str | int, ...]            # the mapping that gets the key: keys / list indexes from the root
    key: str
    value: Any                             # bool | int | str (op "append": also a flat mapping of those)
    text: str                              # Turkish line for the owner
    check: Callable[[AppConfig], bool]     # is the wanted value effective in the loaded config?
    # "set": ``key`` of the mapping at ``path`` gets ``value``; "append": ``value`` is added at the end of the
    # (non-empty) LIST that ``key`` of that mapping holds (a scalar, or a flat mapping: a new broker block)
    op: str = "set"


# --------------------------------------------------------------------------- #
# What to change
# --------------------------------------------------------------------------- #
def _is_placeholder(value: Any) -> bool:
    return isinstance(value, str) and "${" in value


def _knows(model: Any, key: str) -> bool:
    return key in (getattr(model, "model_fields", None) or {})


def _knows_value(model: Any, key: str, value: Any) -> bool:
    """Does the installed config model take ``value`` for ``key`` (a Literal field: one of its values)?"""
    field = (getattr(model, "model_fields", None) or {}).get(key)
    if field is None:
        return False
    args = getattr(field.annotation, "__args__", None)
    return value in args if args else True


def _broker(config: AppConfig, name: str) -> Any:
    return next((b for b in config.brokers if b.name == name), None)


def _is_zero(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value == 0


# --------------------------------------------------------------------------- #
# The Tickmill MetaTrader 5 terminal on this computer
# --------------------------------------------------------------------------- #
def program_files_roots(env: Any = None) -> list[Path]:
    """The Program Files folders of this computer (64- and 32-bit), from the environment; on Windows also the
    usual places when the environment does not name them. Nothing elsewhere."""
    env = os.environ if env is None else env
    found: list[str] = [str(env[n]) for n in ("ProgramW6432", "ProgramFiles", "ProgramFiles(x86)") if env.get(n)]
    if os.name == "nt":
        found += [r"C:\Program Files", r"C:\Program Files (x86)"]
    out: list[Path] = []
    seen: set[str] = set()
    for item in found:
        key = os.path.normcase(os.path.normpath(item))
        if key not in seen:
            seen.add(key)
            out.append(Path(item))
    return out


def find_tickmill_terminals(roots: list[Path]) -> list[Path]:
    """Every terminal64.exe in a folder of ``roots`` whose name contains "Tickmill" (any case), directly in it or
    one folder below it ("Tickmill MT5 Terminal\\terminal64.exe", "Tickmill\\MT5\\terminal64.exe")."""
    return find_terminals(roots, "tickmill")


def find_terminals(roots: list[Path], word: str) -> list[Path]:
    """Every terminal64.exe in a folder of ``roots`` whose name contains ``word`` (any case), directly in it or one
    folder below it."""
    word = word.casefold()
    out: list[Path] = []
    seen: set[str] = set()

    def add(exe: Path) -> None:
        key = os.path.normcase(str(exe))
        try:
            ok = exe.is_file()
        except OSError:
            ok = False
        if ok and key not in seen:
            seen.add(key)
            out.append(exe)

    for root in roots:
        try:
            subs = sorted(root.iterdir())
        except OSError:
            continue
        for sub in subs:
            try:
                if word not in sub.name.casefold() or not sub.is_dir():
                    continue
                add(sub / TERMINAL_EXE)
                for inner in sorted(sub.iterdir()):
                    if inner.is_dir():
                        add(inner / TERMINAL_EXE)
            except OSError:
                continue
    return out


def tickmill_terminal(env: Any = None, roots: list[Path] | None = None) -> tuple[str | None, str | None]:
    """(path of the Tickmill terminal64.exe to switch to, None) or (None, one Turkish line why tickmill stays on
    MetaApi). The override (TICKMILL_TERMINAL_ENV) wins over the search."""
    env = os.environ if env is None else env
    stay = "tickmill MetaApi ile çalışmaya devam ediyor"
    how = (f"terminal başka bir yerdeyse güncellemeyi 'python guncelle.py --tickmill-terminal "
           f"\"<terminal64.exe yolu>\"' ile ya da {TICKMILL_TERMINAL_ENV} ortam değişkeniyle yapın")
    override = str(env.get(TICKMILL_TERMINAL_ENV) or "").strip().strip('"').strip()
    if override:
        if override.casefold() in TERMINAL_OFF:
            return None, f"{TICKMILL_BROKER}: MT5 terminaline geçiş {TICKMILL_TERMINAL_ENV}={override} ile kapatıldı; {stay}."
        exe = Path(override)
        if exe.is_dir():
            exe = exe / TERMINAL_EXE
        if exe.is_file() and exe.name.casefold() == TERMINAL_EXE:
            return str(exe), None
        return None, f"{TICKMILL_BROKER}: belirtilen Tickmill terminali bulunamadı ({override}); {stay}."
    found = find_tickmill_terminals(program_files_roots(env) if roots is None else roots)
    if len(found) == 1:
        return str(found[0]), None
    if not found:
        return None, (f"{TICKMILL_BROKER}: bu bilgisayarda Tickmill MT5 terminali bulunamadı (Program Files içinde adında "
                      f"Tickmill geçen klasörde {TERMINAL_EXE} yok); {stay}; {how}.")
    names = ", ".join(str(f) for f in found)
    return None, (f"{TICKMILL_BROKER}: birden fazla Tickmill MT5 terminali bulundu ({names}); hangisinin kullanılacağı "
                  f"bilinmediği için {stay}; {how}.")


def vantage_terminal(env: Any = None, roots: list[Path] | None = None) -> tuple[str | None, str | None]:
    """(path of the Vantage terminal64.exe, None) or (None, one Turkish line why the vantage account is not added).
    The override (VANTAGE_TERMINAL_ENV, guncelle.py --vantage-terminal) wins over the search of Program Files for a
    folder whose name contains "Vantage"."""
    env = os.environ if env is None else env
    stay = f"{VANTAGE_BROKER} hesabı eklenmedi"
    how = (f"terminal başka bir yerdeyse güncellemeyi 'python guncelle.py --vantage-terminal \"<terminal64.exe "
           f"yolu>\"' ile ya da {VANTAGE_TERMINAL_ENV} ortam değişkeniyle yapın")
    override = str(env.get(VANTAGE_TERMINAL_ENV) or "").strip().strip('"').strip()
    if override:
        exe = Path(override)
        if exe.is_dir():
            exe = exe / TERMINAL_EXE
        if exe.is_file() and exe.name.casefold() == TERMINAL_EXE:
            return str(exe), None
        return None, f"Vantage eklenmedi: belirtilen Vantage terminali bulunamadı ({override}); {stay}."
    found = find_terminals(program_files_roots(env) if roots is None else roots, "vantage")
    if len(found) == 1:
        return str(found[0]), None
    if not found:
        return None, (f"Vantage eklenmedi: bu bilgisayarda Vantage MT5 terminali bulunamadı (Program Files içinde "
                      f"adında Vantage geçen klasörde {TERMINAL_EXE} yok). Vantage MT5'i kurup hesabınızla giriş "
                      f"yapın, sonra güncellemeyi tekrar çalıştırın; {how}.")
    names = ", ".join(str(f) for f in found)
    return None, (f"Vantage eklenmedi: birden fazla Vantage MT5 terminali bulundu ({names}); hangisinin "
                  f"kullanılacağı bilinmediği için {stay}; {how}.")


def ess_terminal(config: AppConfig, env: Any = None, roots: list[Path] | None = None) -> tuple[str | None, str | None]:
    """(path of the Essiloss account's Tickmill terminal64.exe, None) or (None, why not). The override
    (ESS_TERMINAL_ENV, guncelle.py --ess-terminal) wins; else the ONE Program Files "Tickmill" terminal that is not
    another account's (the friend's tickmill has its own)."""
    env = os.environ if env is None else env
    stay = "Essiloss hesabı eklenmedi"
    how = (f"terminal başka bir yerdeyse güncellemeyi 'python guncelle.py --ess-terminal \"<terminal64.exe yolu>\"' "
           "ile yapın")
    override = str(env.get(ESS_TERMINAL_ENV) or "").strip().strip('"').strip()
    if override:
        exe = Path(override)
        if exe.is_dir():
            exe = exe / TERMINAL_EXE
        if exe.is_file() and exe.name.casefold() == TERMINAL_EXE:
            return str(exe), None
        return None, f"{stay}: belirtilen terminal bulunamadı ({override})."
    found = [f for f in find_terminals(program_files_roots(env) if roots is None else roots, "tickmill")
             if _other_accounts_terminal(str(f), config, own=ESS_BROKER) is None]
    if len(found) == 1:
        return str(found[0]), None
    if not found:
        return None, (f"{stay}: arkadaşınızın Tickmill terminalinden ayrı ikinci bir Tickmill MT5 terminali "
                      f"bulunamadı (Program Files içinde adında Tickmill geçen başka bir klasörde {TERMINAL_EXE} yok). "
                      f"İkinci terminali ayrı bir klasöre kurup yeni hesapla giriş yapın; {how}.")
    names = ", ".join(str(f) for f in found)
    return None, f"{stay}: birden fazla boş Tickmill terminali bulundu ({names}); {how}."


def _session_exists(config: AppConfig, session_path: str) -> bool:
    """Is there a Telethon session file for ``session_path`` (relative: beside the bot's data folder's parent, as the
    config's own session_path)?"""
    main = Path(str(config.telegram.session_path))
    base = main.parent.parent if main.is_absolute() else Path(".")
    path = Path(session_path)
    if not path.is_absolute():
        path = base / path
    return Path(str(path) + ".session").is_file()


def _ess_block(path: str) -> dict[str, Any]:
    """The ess broker block as step 15 writes it (the log-in only as placeholders)."""
    return {
        "name": ESS_BROKER, "type": "mt5_bridge", "enabled": True,
        "optional": True, "friend_account": False,
        "terminal_path": path, "broker_company": ESS_COMPANY,
        "login": "${ESS_LOGIN:-}", "password": "${ESS_PASSWORD:-}", "server": "${ESS_SERVER:-}",
        "risk_usd": ESS_RISK, "daily_loss_limit_pct": 0, "confirm_open": False, "entry_trigger": "own_touch",
    }


def _ess_changes(raw: dict[str, Any], config: AppConfig, planned: list[Change], env: Any,
                 ess: tuple[str | None, str | None] | None) -> tuple[list[Change], list[str]]:
    """Step 15: (changes, notes). Only together and only once (no ess block yet): the ess block at the end of
    ``brokers``; the owner's other Telegram account (the one in the Essiloss group: ESS_SESSION, logged in with
    "python -m copytrader login --oturum data/telegram_essiloss") reading the group ESS_CHAT, as
    ``telegram.extra_accounts``; the two routes at the end of ``telegram.topics``. Needs ESS_LOGIN (digits) /
    ESS_PASSWORD / ESS_SERVER (a Tickmill server) / ESS_CHAT (a group id) in ``env``, that session file and the
    account's own terminal. The candidate must validate first. Notes never show a value."""
    stay = "Essiloss hesabı eklenmedi"
    names = (*ESS_ENV, ESS_CHAT_ENV)
    missing = [n for n in names if not str(env.get(n) or "").strip()]
    if len(missing) == len(names):
        return [], []                                  # (not asked for: nothing to say)
    if missing:
        return [], [f"{stay}: .env'de eksik: {', '.join(missing)}"]
    if not str(env.get("ESS_LOGIN")).strip().isdigit():
        return [], [f"{stay}: .env'deki ESS_LOGIN bir hesap numarası değil (yalnızca rakam olmalı)"]
    if ESS_COMPANY.casefold() not in str(env.get("ESS_SERVER")).casefold():
        return [], [f"{stay}: .env'deki ESS_SERVER adında 'Tickmill' geçmiyor; sunucu adını MT5'teki giriş "
                    "penceresinden aynen yazın"]
    chat_text = str(env.get(ESS_CHAT_ENV)).strip()
    if not re.fullmatch(r"-\d{5,}", chat_text):
        return [], [f"{stay}: .env'deki ESS_CHAT bir grup numarası değil (-100 ile başlayan sayı olmalı)"]
    chat = int(chat_text)
    telegram = raw.get("telegram")
    if not isinstance(telegram, dict) or not isinstance(telegram.get("source_chats"), list) \
            or not isinstance(telegram.get("topics"), list) or not telegram.get("topics"):
        return [], [f"{stay}: config.yaml'daki telegram bölümü beklenen biçimde değil"]
    sources = telegram["source_chats"]
    if any(str(c).strip() == chat_text for c in sources) or telegram.get("extra_accounts"):
        return [], [f"{stay}: Essiloss grubu ya da ikinci Telegram hesabı ayarlarda zaten var; dokunulmadı"]
    if not _session_exists(config, ESS_SESSION):
        return [], [f"{stay}: ikinci Telegram hesabıyla henüz giriş yapılmamış ({ESS_SESSION}.session yok). Bot "
                    "kapalıyken '.\\venv\\Scripts\\python.exe -m copytrader login --code --oturum "
                    f"{ESS_SESSION}' ile Essiloss grubundaki hesabınızla giriş yapın"]
    if any(str(t.get("name")) in {r["name"] for r in ESS_ROUTES} for t in telegram["topics"] if isinstance(t, dict)):
        return [], [f"{stay}: ess-kripto / ess-fx konuları zaten var; dokunulmadı"]
    model = Mt5BridgeBrokerConfig
    if not _knows(type(config.telegram), "extra_accounts") or not _knows_value(model, "entry_trigger", "own_touch"):
        return [], [f"{stay}: bu sürüm gereken ayarları tanımıyor"]
    path, why = ess if ess is not None else ess_terminal(config, env)
    if path is None:
        return [], [why or f"{stay}: terminal bulunamadı"]
    owner = _other_accounts_terminal(path, config, own=ESS_BROKER)
    if owner is not None:
        return [], [f"{stay}: {path} '{owner}' hesabının terminali; yeni hesabın kendi terminal64.exe yolunu verin "
                    "(guncelle.py --ess-terminal)"]
    changes = [Change((), "brokers", _ess_block(path),
                      f"{ESS_BROKER}: Essiloss için Tickmill MT5 hesabı eklendi (type: mt5_bridge, terminal_path: "
                      f"{path}; giriş .env'deki ESS_LOGIN / ESS_PASSWORD / ESS_SERVER ile); 1R = {ESS_RISK} USD, "
                      "günlük zarar freni yok, sormadan açar, limit girişte hesabın kendi fiyatı seviyeye gelince "
                      "piyasa emriyle açılır; bağlanamazsa bot onsuz çalışır",
                      lambda c: getattr(_broker(c, ESS_BROKER), "entry_trigger", None) == "own_touch",
                      op="append")]
    changes.append(Change(("telegram",), "extra_accounts",
                          [{"name": ESS_ACCOUNT, "session_path": ESS_SESSION, "source_chats": [chat]}],
                          "ikinci Telegram hesabınız (essiloss) Essiloss grubunu okuyacak (extra_accounts); bu grup "
                          "arkadaşınızın grup kopyasına girmez",
                          lambda c: any(a.name == ESS_ACCOUNT for a in c.telegram.extra_accounts)))
    for route in ESS_ROUTES:
        changes.append(Change(("telegram",), "topics", {**route, "chats": [chat]},
                              f"{route['name']} konusu: '{route['title_contains'][0]}' → ess",
                              lambda c, n=route["name"]: any(t.name == n for t in c.telegram.topics), op="append"))
    if not _loads_with(_apply_to_data(raw, [*planned, *changes]), env, ESS_ENV):
        return [], [f"{stay}: yeni ayarlar bu sürümle doğrulanamadı; hiçbir şey eklenmedi"]
    return changes, []


def _other_accounts_terminal(path: str, config: AppConfig, own: str = TICKMILL_BROKER) -> str | None:
    """The name of the account other than ``own`` whose terminal ``path`` is (its configured terminal_path, or the
    terminal it was last connected to: its pin in the data folder), else None."""
    from .brokers.mt5_broker import read_pins
    from .config import terminal_key

    key = terminal_key(path)
    for b in config.brokers:
        if b.name != own and getattr(b, "terminal_path", None) and terminal_key(b.terminal_path) == key:
            return b.name
    for name, rec in read_pins(str(config.data_dir)).items():
        if name != own and rec.get("folder") and terminal_key(str(rec["folder"])) == key:
            return name
    return None


def _same_number(value: Any, number: float) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) == float(number)


def plan_changes(raw: dict[str, Any], config: AppConfig, *,
                 terminal: tuple[str | None, str | None] | None = None, env: Any = None,
                 vantage: tuple[str | None, str | None] | None = None,
                 ess: tuple[str | None, str | None] | None = None) -> tuple[list[Change], list[str]]:
    """(changes, notes) for the raw YAML data ``raw`` whose loaded form is ``config``.

    A key the installed config model does not know, or one whose present value is a ``${VAR}`` placeholder,
    is skipped with a note (never written). ``terminal``: the result of :func:`tickmill_terminal` (looked for on
    this computer when None, and only when the tickmill block can switch). ``env``: the environment step 12 reads
    the VANTAGE_* variables from (os.environ, with ``.env`` loaded by the config loader, when None; only whether
    they are there and usable is looked at: no value is ever written or shown). ``vantage``: the result of
    :func:`vantage_terminal` (looked for when None, and only when the vantage block is to be added)."""
    changes: list[Change] = []
    notes: list[str] = []

    def setting(path: tuple[str | int, ...], section: Any, model: Any, key: str, value: Any, text: str,
                check: Callable[[AppConfig], bool], label: str, *, wanted: Callable[[Any], bool]) -> None:
        if not _knows(model, key):
            notes.append(f"bu sürüm '{key}' ayarını tanımıyor; {label} için atlandı")
            return
        current = section.get(key, _MISSING) if isinstance(section, dict) else _MISSING
        if _is_placeholder(current):
            notes.append(f"{label}: '{key}' değeri bir ortam değişkeninden okunuyor; dokunulmadı")
            return
        if current is not _MISSING and wanted(current):
            return
        changes.append(Change(path, key, value, text, check))

    brokers = raw.get("brokers") if isinstance(raw.get("brokers"), list) else []

    def broker_index(name: str) -> int | None:
        return next((i for i, b in enumerate(brokers) if isinstance(b, dict) and str(b.get("name")) == name), None)

    # 1. Binance: no daily brake (the owner's decision), and no opposite trade on a coin that has an open one
    #    (the account is in one-way mode: the exchange would net the two; the engine skips the signal and says so).
    i = broker_index(BINANCE_BROKER)
    if i is None or _broker(config, BINANCE_BROKER) is None:
        notes.append(f"'{BINANCE_BROKER}' adlı broker yok; günlük zarar freni ve no_hedge ayarı atlandı")
    else:
        setting(("brokers", i), brokers[i], type(_broker(config, BINANCE_BROKER)), "daily_loss_limit_pct", 0,
                f"{BINANCE_BROKER}: günlük zarar freni kapatıldı (daily_loss_limit_pct: 0)",
                lambda c: _broker(c, BINANCE_BROKER).daily_loss_limit_pct == 0, BINANCE_BROKER, wanted=_is_zero)
        setting(("brokers", i), brokers[i], type(_broker(config, BINANCE_BROKER)), "no_hedge", True,
                f"{BINANCE_BROKER}: aynı coinde açık işlem varken ters yönlü sinyal atlanacak (no_hedge: true)",
                lambda c: getattr(_broker(c, BINANCE_BROKER), "no_hedge", None) is True,
                BINANCE_BROKER, wanted=lambda v: v is True)

    # 2. The owner wants every notice.
    notifier = raw.get("notifier")
    for key, text in (
        ("notify_on_execution", "bildirim: açılan ve kapanan her işlem bildirilecek (notify_on_execution: true)"),
        ("notify_on_ignored", "bildirim: işlem sayılmayan mesajlar da bildirilecek (notify_on_ignored: true)"),
    ):
        setting(("notifier",), notifier, NotifierConfig, key, True, text,
                lambda c, key=key: getattr(c.notifier, key) is True, "bildirim", wanted=lambda v: v is True)

    # 3. / 4. Risk section (created when the file has none).
    risk = raw.get("risk")
    if risk is not None and not isinstance(risk, dict):
        notes.append("'risk' bölümü beklenen biçimde değil; risk ayarları atlandı")
    else:
        present = config.risk.max_open_trades          # the effective value (the code default when not in the file)
        if present < MAX_OPEN_TRADES:
            setting(("risk",), risk, RiskConfig, "max_open_trades", MAX_OPEN_TRADES,
                    f"risk: aynı anda açık tutulabilecek işlem sayısı {present} → {MAX_OPEN_TRADES} "
                    f"(max_open_trades: {MAX_OPEN_TRADES})",
                    lambda c: c.risk.max_open_trades >= MAX_OPEN_TRADES, "risk", wanted=lambda v: False)
        setting(("risk",), risk, RiskConfig, "allow_min_qty_round_up", True,
                "risk: 1R en küçük emir miktarının altında kalırsa işlem en küçük miktarla açılacak "
                "(allow_min_qty_round_up: true)",
                lambda c: c.risk.allow_min_qty_round_up is True, "risk", wanted=lambda v: v is True)

    # 5. fx: the daily loss limit also counts the risk of the open trades.
    i = broker_index(FX_BROKER)
    if i is None or _broker(config, FX_BROKER) is None:
        notes.append(f"'{FX_BROKER}' adlı broker yok; daily_loss_include_open_risk atlandı")
    else:
        setting(("brokers", i), brokers[i], type(_broker(config, FX_BROKER)), "daily_loss_include_open_risk", True,
                f"{FX_BROKER}: günlük zarar sınırına açık işlemlerin riski de sayılacak "
                "(daily_loss_include_open_risk: true)",
                lambda c: getattr(_broker(c, FX_BROKER), "daily_loss_include_open_risk", None) is True,
                FX_BROKER, wanted=lambda v: v is True)

    # 6. Crypto topics: an explicit MARKET signal whose price has drifted is followed, not asked.
    telegram = raw.get("telegram")
    topics = telegram.get("topics") if isinstance(telegram, dict) else None
    for j, topic in enumerate(topics if isinstance(topics, list) else []):
        if not isinstance(topic, dict) or topic.get("kind") != "crypto":
            continue
        name = str(topic.get("name") or f"{j + 1}. konu")
        setting(("telegram", "topics", j), topic, TopicRoute, "explicit_market_drift", "follow",
                f"{name} konusu: 'market' yazan sinyalde fiyat girişten uzaklaşmışsa sormadan devam edilecek "
                "(explicit_market_drift: follow)",
                lambda c, j=j: c.telegram.topics[j].explicit_market_drift == "follow",
                f"{name} konusu", wanted=lambda v: v == "follow")

    # 7. tickmill (the friend's account): MetaApi -> this computer's Tickmill MetaTrader 5 terminal (type mt5_bridge),
    #    once: a block that already names a terminal_path (switched before, and maybe switched back by hand with the
    #    one line "type: metaapi") is never switched again. Every other key stays, the MetaApi ones included.
    i = broker_index(TICKMILL_BROKER)
    if i is not None and _broker(config, TICKMILL_BROKER) is not None:
        block, model = brokers[i], type(_broker(config, TICKMILL_BROKER))
        if block.get("type") == "metaapi" and "terminal_path" not in block:
            path, why = terminal if terminal is not None else tickmill_terminal()
            if path is not None:
                owner = _other_accounts_terminal(path, config)
                if owner is not None:
                    notes.append(f"{TICKMILL_BROKER}: {path} '{owner}' hesabının terminali; tickmill bu terminale "
                                 "çevrilmedi ve MetaApi ile çalışmaya devam ediyor. Tickmill'in kendi terminal64.exe "
                                 "yolunu verin.")
                    path = why = None
                elif "tickmill" not in path.casefold():
                    notes.append(f"{TICKMILL_BROKER}: dikkat, {path} klasörünün adında 'Tickmill' geçmiyor; bot bu "
                                 "terminale yalnızca içinde bir Tickmill hesabı açıksa bağlanır.")
            if path is None:
                if why:
                    notes.append(why)
            elif all(_knows(model, key) for key in ("type", "terminal_path", "broker_company")):
                text = (f"{TICKMILL_BROKER}: MetaApi yerine bu bilgisayardaki Tickmill MT5 terminali kullanılacak "
                        f"(type: mt5_bridge, terminal_path: {path}); MetaApi ayarları blokta duruyor, bu sürümde "
                        "MetaApi'ye geri dönmek için type: metaapi yazmanız yeterli (eski bir sürüme dönüş yalnızca "
                        "guncelle.py --geri-al ile)")
                changes.append(Change(("brokers", i), "type", "mt5_bridge", text,
                                      lambda c: _broker(c, TICKMILL_BROKER).type == "mt5_bridge"))
                changes.append(Change(("brokers", i), "terminal_path", path, "",
                                      lambda c, p=path: getattr(_broker(c, TICKMILL_BROKER), "terminal_path", None) == p))
                if "broker_company" not in block:
                    changes.append(Change(("brokers", i), "broker_company", TICKMILL_COMPANY, "",
                                          lambda c: getattr(_broker(c, TICKMILL_BROKER), "broker_company", None)
                                          == TICKMILL_COMPANY))
            else:
                notes.append(f"bu sürüm mt5_bridge ayarlarını tanımıyor; {TICKMILL_BROKER} MetaApi'de bırakıldı")
        # 8. The friend's requests: 1R 45 -> 50 USD and lots rounded to the nearest step. Both only together with the
        #    block's first lot_rounding: once it is there, whatever the owner writes later stays. (A version that
        #    knows lot_rounding "up" writes that instead, step 9: the lot_rounding of a block that has none is
        #    written once, by step 9.)
        if "lot_rounding" not in block:
            risk_now = block.get("risk_usd", _MISSING)
            if _same_number(risk_now, TICKMILL_OLD_RISK_USD) and _knows(model, "risk_usd"):
                changes.append(Change(
                    ("brokers", i), "risk_usd", TICKMILL_NEW_RISK_USD,
                    f"{TICKMILL_BROKER}: 1R riski {TICKMILL_OLD_RISK_USD} → {TICKMILL_NEW_RISK_USD} USD "
                    f"(risk_usd: {TICKMILL_NEW_RISK_USD})",
                    lambda c: getattr(_broker(c, TICKMILL_BROKER), "risk_usd", None) == TICKMILL_NEW_RISK_USD))
            if not _knows_value(model, "lot_rounding", "up"):
                setting(("brokers", i), block, model, "lot_rounding", "nearest",
                        f"{TICKMILL_BROKER}: lot en yakın adıma yuvarlanacak (0.125 → 0.13; stopta kayıp hedefi "
                        "%15'ten fazla aşacaksa aşağı yuvarlanır) (lot_rounding: nearest)",
                        lambda c: getattr(_broker(c, TICKMILL_BROKER), "lot_rounding", None) == "nearest",
                        TICKMILL_BROKER, wanted=lambda v: True)
        # 9. The friend's second round of requests (the owner approved them):
        #    - confirm_open: false - a signal the bot would ask about is opened on tickmill at once, as read;
        #    - fees_in_risk: false - 1R is the price loss at the stop, the commission is paid on top;
        #    - lot_rounding: up - never below 1R at the stop (at most lot_rounding_max_over, default 10, above);
        #      written where there is none, and over step 8's "nearest" (any other value is the owner's: it stays);
        #    - reference_broker: fx - FX limit entries wait for the fx account's fill / price, never a tickmill limit
        #      (only when the fx account is a MetaTrader account that is enabled).
        #    Each only when the key is not there yet (any value written by hand stays).
        setting(("brokers", i), block, model, "confirm_open", False,
                f"{TICKMILL_BROKER}: bot emin olamayıp 'açayım mı?' diye sorduğunda tickmill'de işlem beklemeden, "
                "okunduğu gibi açılacak; soru diğer hesaplar için aynen gelir (confirm_open: false)",
                lambda c: getattr(_broker(c, TICKMILL_BROKER), "confirm_open", None) is False,
                TICKMILL_BROKER, wanted=lambda v: True)
        setting(("brokers", i), block, model, "fees_in_risk", False,
                f"{TICKMILL_BROKER}: lot yalnızca stoptaki fiyat kaybına göre hesaplanacak, komisyon 1R'nin üstüne "
                "ödenir (fees_in_risk: false)",
                lambda c: getattr(_broker(c, TICKMILL_BROKER), "fees_in_risk", None) is False,
                TICKMILL_BROKER, wanted=lambda v: True)
        if _knows_value(model, "lot_rounding", "up"):
            setting(("brokers", i), block, model, "lot_rounding", "up",
                    f"{TICKMILL_BROKER}: lot yukarı yuvarlanacak, stopta kayıp 1R'nin altına düşmez (1R'yi en çok "
                    "lot_rounding_max_over kadar, varsayılan 10, aşar; daha fazla aşacaksa aşağı yuvarlanır ve "
                    "bildirilir) (lot_rounding: up)"
                    + (" — önceki ayar: nearest" if block.get("lot_rounding") == "nearest" else ""),
                    lambda c: getattr(_broker(c, TICKMILL_BROKER), "lot_rounding", None) == "up",
                    TICKMILL_BROKER, wanted=lambda v: v != "nearest")
        if "reference_broker" not in block:
            fx = _broker(config, FX_BROKER)
            if fx is not None and fx.enabled and getattr(fx, "type", None) in ("mt5", "mt5_bridge"):
                setting(("brokers", i), block, model, "reference_broker", FX_BROKER,
                        f"{TICKMILL_BROKER}: FX konusundaki limit girişlerde tickmill'e limit emir konmayacak; "
                        f"{FX_BROKER} hesabındaki giriş dolunca, orada emir yoksa {FX_BROKER} fiyatı seviyeye gelince "
                        f"piyasa emriyle açılacak (reference_broker: {FX_BROKER})",
                        lambda c: getattr(_broker(c, TICKMILL_BROKER), "reference_broker", None) == FX_BROKER,
                        TICKMILL_BROKER, wanted=lambda v: True)
            else:
                notes.append(f"{TICKMILL_BROKER}: '{FX_BROKER}' adlı etkin bir MetaTrader hesabı (type mt5 / "
                             "mt5_bridge) yok; reference_broker yazılmadı (FX limit girişlerinde tickmill her "
                             "zamanki limit emri kullanır)")
        # 10. The owner's decision: tickmill's lot from the signal's own entry price, like the trader's (0.94 per 100
        #     USD -> 0.47 per 50), never below 1R and at most lot_rounding_max_over above it at the real entry. Only
        #     when the key is not there yet (a value written by hand stays).
        setting(("brokers", i), block, model, "size_from_signal_entry", True,
                f"{TICKMILL_BROKER}: piyasa emrinde lot sinyaldeki giriş fiyatına göre hesaplanacak (trader'ın "
                "lotu gibi); stopta kayıp 1R'nin altına düşmez, gerçek girişten en çok lot_rounding_max_over "
                "(varsayılan 10) üstüne çıkar (size_from_signal_entry: true)",
                lambda c: getattr(_broker(c, TICKMILL_BROKER), "size_from_signal_entry", None) is True,
                TICKMILL_BROKER, wanted=lambda v: True)

    # 11. The owner's decision: his own accounts Binance, FundingPips (fx) and BEM (fx2) take a signal the bot would ask
    #     about at once too (the manual breakout account is still asked). Only when the key is not there yet (a
    #     value written by hand stays); a missing block is said in a note.
    for name in OWN_NO_CONFIRM_BROKERS:
        i = broker_index(name)
        if i is None or _broker(config, name) is None:
            notes.append(f"'{name}' adlı broker yok; confirm_open ayarı atlandı")
            continue
        setting(("brokers", i), brokers[i], type(_broker(config, name)), "confirm_open", False,
                f"{name}: bot emin olamayıp 'açayım mı?' diye sorduğunda bu hesapta da işlem beklemeden, okunduğu "
                "gibi açılacak (confirm_open: false)",
                lambda c, name=name: getattr(_broker(c, name), "confirm_open", None) is False,
                name, wanted=lambda v: True)

    # 12. The owner's own Vantage MetaTrader 5 account, added once (see _vantage_changes).
    if broker_index(VANTAGE_BROKER) is None:
        added, why = _vantage_changes(raw, config, changes, os.environ if env is None else env, vantage)
        changes += added
        notes += why

    # 13. The owner's decision for tickmill (23.11): gold / forex is fx, never crypto - tickmill takes such signals from
    #     the fx topic only (its reading, market or limit as the signal shows, FundingPips' price), never from the
    #     kripto topic (which reads "Xau short" as the XAUUSDT perpetual). Only when tickmill trades an fx topic, and
    #     only when the key is not there yet (a value written by hand stays).
    i = broker_index(TICKMILL_BROKER)
    if i is not None and _broker(config, TICKMILL_BROKER) is not None:
        fx_topic = any(r.kind == "fx" and (not r.brokers or TICKMILL_BROKER in r.brokers)
                       for r in config.telegram.topics)
        if fx_topic:
            setting(("brokers", i), brokers[i], type(_broker(config, TICKMILL_BROKER)), "fx_only_from_fx_topic", True,
                    f"{TICKMILL_BROKER}: altın / forex sinyali yalnızca Fx konusundan alınacak (kripto konusundaki "
                    "aynı sinyal tickmill'de açılmaz; Fx'te piyasa ya da limit sinyalin gösterdiği gibi, FundingPips "
                    "fiyatıyla) (fx_only_from_fx_topic: true)",
                    lambda c: getattr(_broker(c, TICKMILL_BROKER), "fx_only_from_fx_topic", None) is True,
                    TICKMILL_BROKER, wanted=lambda v: True)
        else:
            notes.append(f"{TICKMILL_BROKER}: bir Fx konusunda değil; fx_only_from_fx_topic yazılmadı (altın / forex "
                         "kripto konusundan alınmaya devam eder)")

    # 14. The owner's decision for fx2 (24.11): the trader's usual 1.8R target closes at 1.9R there, and his close at
    #     +1.5R or more is not followed (the 1.9R target or the stop decides). Only when the keys are not there yet.
    i = broker_index(FX2_BROKER)
    if i is not None and _broker(config, FX2_BROKER) is not None:
        model = type(_broker(config, FX2_BROKER))
        setting(("brokers", i), brokers[i], model, "tp_at_r", FX2_TP_AT_R,
                f"{FX2_BROKER}: trader'ın 1,5R ve üstündeki hedefleri {FX2_TP_AT_R}R'a çekilecek (R: trader'ın "
                f"grafiğindeki giriş-stop mesafesi; daha yakın hedefler aynen kalır) (tp_at_r: {FX2_TP_AT_R})",
                lambda c: getattr(_broker(c, FX2_BROKER), "tp_at_r", None) == FX2_TP_AT_R,
                FX2_BROKER, wanted=lambda v: True)
        if "tp_at_r" not in brokers[i]:
            setting(("brokers", i), brokers[i], model, "tp_at_r_from", FX2_TP_AT_R_FROM,
                    f"{FX2_BROKER}: trader +{FX2_TP_AT_R_FROM}R ya da üstündeyken 'kapat' derse fx2 kapanmaz, "
                    f"{FX2_TP_AT_R}R hedefini ya da stopu bekler; altında (ör. 1R) hemen kapanır "
                    f"(tp_at_r_from: {FX2_TP_AT_R_FROM})",
                    lambda c: getattr(_broker(c, FX2_BROKER), "tp_at_r_from", None) == FX2_TP_AT_R_FROM,
                    FX2_BROKER, wanted=lambda v: True)

    # 15. The owner's own Essiloss account (a second Tickmill MT5), added once (see _ess_changes).
    if broker_index(ESS_BROKER) is None:
        added, why = _ess_changes(raw, config, changes, os.environ if env is None else env, ess)
        changes += added
        notes += why
    return changes, notes


def _vantage_block(path: str) -> dict[str, Any]:
    """The vantage broker block as step 12 writes it (the owner's decisions; the log-in only as placeholders)."""
    return {
        "name": VANTAGE_BROKER, "type": "mt5_bridge", "enabled": True,
        # optional: the bot starts and trades without it when its terminal is down; friend_account: false - it is the
        # owner's (an optional account would otherwise count as the friend's: his commands, his report card)
        "optional": True, "friend_account": False,
        "terminal_path": path, "broker_company": VANTAGE_COMPANY,
        "login": "${VANTAGE_LOGIN:-}", "password": "${VANTAGE_PASSWORD:-}", "server": "${VANTAGE_SERVER:-}",
        "risk_usd": VANTAGE_RISK, "risk_currency": VANTAGE_CURRENCY,
        "daily_loss_limit_pct": 0, "confirm_open": False, "entry_trigger": "own_touch",
    }


def _vantage_changes(raw: dict[str, Any], config: AppConfig, planned: list[Change], env: Any,
                     vantage: tuple[str | None, str | None] | None) -> tuple[list[Change], list[str]]:
    """Step 12: (changes, notes). The vantage block at the end of ``brokers`` and "vantage" at the end of the broker
    lists of the kripto and fx topics - only together, only when the config has no vantage block, the three
    VANTAGE_* variables are set in ``env`` (the login a number, the server a Vantage server) and the Vantage terminal
    is found. The candidate config (``planned`` and these changes applied) must validate first: a block this version
    could not load is never written (the update's other steps go on). Notes never show a variable's value."""
    stay = "Vantage eklenmedi"
    missing = [n for n in VANTAGE_ENV if not str(env.get(n) or "").strip()]
    if missing:
        part = "" if len(missing) == len(VANTAGE_ENV) else f" (eksik: {', '.join(missing)})"
        return [], [f"{stay}: .env'de VANTAGE_LOGIN/PASSWORD/SERVER yok{part}; adımlar: docs/VANTAGE_EKLE.md"]
    if not str(env.get("VANTAGE_LOGIN")).strip().isdigit():
        return [], [f"{stay}: .env'deki VANTAGE_LOGIN bir hesap numarası değil (yalnızca rakam olmalı)"]
    if VANTAGE_COMPANY.casefold() not in str(env.get("VANTAGE_SERVER")).casefold():
        return [], [f"{stay}: .env'deki VANTAGE_SERVER adında 'Vantage' geçmiyor; bot yalnızca Vantage hesabı açık "
                    "terminale bağlanır. Sunucu adını MT5'teki giriş penceresinden aynen yazın"]
    model = Mt5BridgeBrokerConfig
    if not all(_knows(model, k) for k in ("risk_currency", "friend_account", "entry_trigger")) \
            or not _knows_value(model, "entry_trigger", "own_touch"):
        return [], [f"{stay}: bu sürüm gereken ayarları tanımıyor"]
    path, why = vantage if vantage is not None else vantage_terminal(env)
    if path is None:
        return [], [why or f"{stay}: Vantage MT5 terminali bulunamadı"]
    owner = _other_accounts_terminal(path, config, own=VANTAGE_BROKER)
    if owner is not None:
        return [], [f"{stay}: {path} '{owner}' hesabının terminali; Vantage'ın kendi terminal64.exe yolunu verin "
                    "(guncelle.py --vantage-terminal)"]
    changes = [Change((), "brokers", _vantage_block(path),
                      f"{VANTAGE_BROKER}: Vantage MT5 hesabı eklendi (type: mt5_bridge, terminal_path: {path}; giriş "
                      ".env'deki VANTAGE_LOGIN / VANTAGE_PASSWORD / VANTAGE_SERVER ile); 1R = "
                      f"{VANTAGE_RISK} {VANTAGE_CURRENCY}, günlük zarar freni yok, 'açayım mı?' diye sormadan açar, "
                      "limit girişte emir konmaz: Vantage'ın kendi fiyatı giriş seviyesine gelince piyasa emriyle "
                      "açılır; bağlanamazsa bot onsuz çalışır (optional: true)",
                      lambda c: getattr(_broker(c, VANTAGE_BROKER), "type", None) == "mt5_bridge"
                      and getattr(_broker(c, VANTAGE_BROKER), "entry_trigger", None) == "own_touch",
                      op="append")]
    notes: list[str] = []
    telegram = raw.get("telegram")
    topics = telegram.get("topics") if isinstance(telegram, dict) else None
    topics = topics if isinstance(topics, list) else []
    for route in VANTAGE_ROUTES:
        j = next((k for k, t in enumerate(topics) if isinstance(t, dict) and str(t.get("name")) == route), None)
        if j is None:
            notes.append(f"{VANTAGE_BROKER}: '{route}' adlı konu yok; vantage o konuya eklenmedi")
            continue
        listed = topics[j].get("brokers")
        if not listed:
            notes.append(f"{VANTAGE_BROKER}: '{route}' konusunun broker listesi boş (bütün hesaplar); dokunulmadı, "
                         "vantage bu konuda zaten işlem açar")
            continue
        if not isinstance(listed, list) or not all(isinstance(x, str) for x in listed):
            notes.append(f"{VANTAGE_BROKER}: '{route}' konusunun broker listesi beklenen biçimde değil; vantage o "
                         "konuya eklenmedi")
            continue
        if VANTAGE_BROKER in listed:
            continue
        changes.append(Change(("telegram", "topics", j), "brokers", VANTAGE_BROKER,
                              f"{route} konusu: sinyaller vantage hesabında da açılacak (brokers: "
                              f"[{', '.join([*listed, VANTAGE_BROKER])}])",
                              lambda c, j=j: VANTAGE_BROKER in c.telegram.topics[j].brokers, op="append"))
    # The candidate must load (with this environment) before anything is planned: never a file the bot cannot start.
    if not _loads_with(_apply_to_data(raw, [*planned, *changes]), env, VANTAGE_ENV):
        return [], [f"{stay}: yeni ayarlar bu sürümle doğrulanamadı; hiçbir şey eklenmedi"]
    return changes, notes


def _loads_with(data: Any, env: Any, names: tuple[str, ...]) -> bool:
    """Does ``data`` (raw YAML data with placeholders) validate as an AppConfig with the variables ``names`` taken
    from ``env`` (the rest from the process environment)? Nothing is printed: a validation error could quote a
    value."""
    from .config import _expand_env

    saved = {n: os.environ.get(n) for n in names}
    try:
        for n in names:
            os.environ[n] = str(env.get(n) or "")
        AppConfig.model_validate(_expand_env(data))
        return True
    except Exception:  # noqa: BLE001 - the caller says it in a note, without the error's text
        return False
    finally:
        for n, value in saved.items():
            if value is None:
                os.environ.pop(n, None)
            else:
                os.environ[n] = value


# --------------------------------------------------------------------------- #
# Parsed-data side: the expected result and its comparison
# --------------------------------------------------------------------------- #
def _unshare(obj: Any) -> Any:
    """Deep copy that also separates YAML aliases (one object per place in the document)."""
    if isinstance(obj, dict):
        return {k: _unshare(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_unshare(v) for v in obj]
    return obj


def _apply_to_data(data: Any, changes: list[Change]) -> Any:
    """``data`` (parsed YAML) with ``changes`` applied: new keys go to the end of their mapping, a missing or
    empty section is created (a new one at the end of the file)."""
    out = _unshare(data)
    for ch in changes:
        node = out
        for depth, step in enumerate(ch.path):
            child = node.get(step) if isinstance(step, str) else node[step]
            if child is None and isinstance(step, str) and depth == len(ch.path) - 1:
                child = node[step] = {}
            node = child
        if ch.op == "append":
            node[ch.key].append(_unshare(ch.value))
        else:
            node[ch.key] = ch.value
    return out


def _placeholders(value: Any) -> list[str]:
    """The ``${...}`` placeholders in a planned value (a string, or the strings of a mapping / list)."""
    if isinstance(value, dict):
        return [p for v in value.values() for p in _placeholders(v)]
    if isinstance(value, (list, tuple)):
        return [p for v in value for p in _placeholders(v)]
    return _PLACEHOLDER.findall(value) if isinstance(value, str) else []


def _freeze(obj: Any) -> Any:
    """Comparable form that keeps value types (0 is not False) and the order of mapping keys."""
    if isinstance(obj, dict):
        return ("map", tuple((_freeze(k), _freeze(v)) for k, v in obj.items()))
    if isinstance(obj, (list, tuple)):
        return ("seq", tuple(_freeze(v) for v in obj))
    return (type(obj).__name__, repr(obj))


def _verify(old_text: str, new_text: str, changes: list[Change]) -> str | None:
    """None when ``new_text`` is exactly ``old_text`` plus the planned changes, else what is wrong."""
    try:
        old, new = yaml.safe_load(old_text), yaml.safe_load(new_text)
    except yaml.YAMLError as exc:
        return f"yeni metin geçerli YAML değil ({str(exc).splitlines()[0]})"
    if _freeze(_apply_to_data(old, changes)) != _freeze(new):
        return "planlanan ayarlar dışında bir fark oluştu"
    wanted = _PLACEHOLDER.findall(old_text) + [p for ch in changes for p in _placeholders(ch.value)]
    if sorted(wanted) != sorted(_PLACEHOLDER.findall(new_text)):
        return "${...} yer tutucuları değişti"
    return None


# --------------------------------------------------------------------------- #
# Text side
# --------------------------------------------------------------------------- #
def _scalar(value: Any) -> str:
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str) and _PLAIN_WORD.fullmatch(value) and value.lower() not in _YAML_WORDS:
        return value
    return json.dumps(value, ensure_ascii=False)


def _value_node(mapping: yaml.MappingNode, key: str | int) -> yaml.Node | None:
    for k, v in mapping.value:
        if isinstance(k, yaml.ScalarNode) and k.value == str(key):
            return v
    return None


def _node_at(root: yaml.Node, path: tuple[str | int, ...]) -> yaml.Node | None:
    """Node at ``path``; None when the LAST step is a missing key. Anything else unexpected is unsupported."""
    node: yaml.Node | None = root
    for depth, step in enumerate(path):
        if isinstance(step, str):
            if not isinstance(node, yaml.MappingNode):
                raise _TextEditUnsupported(f"{step}: eşleme bekleniyordu")
            node = _value_node(node, step)
            if node is None:
                if depth == len(path) - 1:
                    return None
                raise _TextEditUnsupported(f"{step}: bölüm yok")
        else:
            if not isinstance(node, yaml.SequenceNode) or step >= len(node.value):
                raise _TextEditUnsupported(f"{step}: liste bekleniyordu")
            node = node.value[step]
    return node


def _content_end(node: yaml.Node) -> int:
    """Index right after the last character that belongs to ``node``. (PyYAML's own end mark of a block
    collection is where the NEXT token starts, i.e. after blank lines and comments that follow it.)"""
    if isinstance(node, yaml.ScalarNode) or getattr(node, "flow_style", False):
        return int(node.end_mark.index)
    ends: list[int] = []
    for item in node.value:
        ends += [_content_end(part) for part in (item if isinstance(item, tuple) else (item,))]
    return max(ends) if ends else int(node.end_mark.index)


def _next_line_start(text: str, index: int, newline: str) -> tuple[int, str]:
    """(position of the first line start at or after ``index``, text to put before an insertion there)."""
    if index > 0 and text[index - 1] == "\n":      # a block scalar ends at the start of the following line
        return index, ""
    end = text.find("\n", index)
    if end < 0:
        return len(text), newline                  # the last line has no line break
    return end + 1, ""


def _child_indent(root: yaml.MappingNode) -> int:
    """Indentation the file uses for the keys of a top-level section (2 when it has no such section)."""
    for _key, value in root.value:
        if isinstance(value, yaml.MappingNode) and not value.flow_style and value.value:
            column = int(value.value[0][0].start_mark.column)
            if column > 0:
                return column
    return 2


def _dash_column(text: str, item: yaml.Node) -> int:
    """Column of the "-" that starts the block sequence item ``item`` (only spaces, the dash and spaces before the
    item on its line; anything else is a layout the text edit does not handle)."""
    start = int(item.start_mark.index)
    line_start = text.rfind("\n", 0, start) + 1
    before = text[line_start:start]
    if before.strip() != "-":
        raise _TextEditUnsupported("liste öğesi beklenen biçimde değil")
    return before.index("-")


def _append_edit(text: str, root: yaml.MappingNode, ch: Change, newline: str) -> tuple[int, int, str]:
    """The text edit of an "append" change: one more item at the end of the non-empty list ``ch.key`` of the mapping
    at ``ch.path``, in the list's own style (flow ``[a, b]``: a scalar only; block: a scalar or a flat mapping,
    indented like the list's first item)."""
    node = _node_at(root, ch.path) if ch.path else root
    if not isinstance(node, yaml.MappingNode):
        raise _TextEditUnsupported(f"{ch.path}: eşleme değil")
    seq = _value_node(node, ch.key)
    if not isinstance(seq, yaml.SequenceNode) or not seq.value:
        raise _TextEditUnsupported(f"{ch.key}: dolu bir liste değil")
    item = ch.value
    if isinstance(item, dict) and not all(not isinstance(v, (dict, list)) for v in item.values()):
        raise _TextEditUnsupported(f"{ch.key}: iç içe değer")
    if seq.flow_style:
        if isinstance(item, dict):
            raise _TextEditUnsupported(f"{ch.key}: satır içi listeye blok eklenmez")
        close = int(seq.end_mark.index) - 1
        if close < 0 or text[close] != "]":
            raise _TextEditUnsupported(f"{ch.key}: satır içi listenin sonu bulunamadı")
        return close, close, f", {_scalar(item)}"
    first = seq.value[0]
    dash = _dash_column(text, first)
    if isinstance(item, dict):
        if not isinstance(first, yaml.MappingNode) or first.flow_style or not first.value:
            raise _TextEditUnsupported(f"{ch.key}: liste öğeleri blok eşleme değil")
        inner = int(first.value[0][0].start_mark.column)
        lines = [(" " * dash + "-" + " " * (inner - dash - 1) if n == 0 else " " * inner)
                 + f"{key}: {_scalar(value)}{newline}" for n, (key, value) in enumerate(item.items())]
    else:
        if not isinstance(first, yaml.ScalarNode):
            raise _TextEditUnsupported(f"{ch.key}: liste öğeleri tek değer değil")
        inner = int(first.start_mark.column)
        lines = [" " * dash + "-" + " " * (inner - dash - 1) + f"{_scalar(item)}{newline}"]
    if inner <= dash:
        raise _TextEditUnsupported(f"{ch.key}: girinti okunamadı")
    at, before = _next_line_start(text, _content_end(seq), newline)
    return at, at, before + "".join(lines)


def _edit_text(text: str, changes: list[Change]) -> str:
    """``text`` with ``changes`` applied as text edits (see the module docstring). Raises
    :class:`_TextEditUnsupported` for a layout it does not handle; the caller verifies the result."""
    try:
        root = yaml.compose(text, Loader=yaml.SafeLoader)
    except yaml.YAMLError as exc:
        raise _TextEditUnsupported(str(exc)) from exc
    if not isinstance(root, yaml.MappingNode) or root.flow_style:
        raise _TextEditUnsupported("dosyanın kökü blok biçiminde bir eşleme değil")
    newline = "\r\n" if "\r\n" in text else "\n"
    groups: dict[tuple[str | int, ...], list[Change]] = {}
    for ch in changes:
        if ch.op == "set":
            groups.setdefault(ch.path, []).append(ch)

    edits: list[tuple[int, int, str]] = []        # (start, end, replacement) in the ORIGINAL text
    for ch in changes:
        if ch.op == "append":
            edits.append(_append_edit(text, root, ch, newline))
        elif ch.op != "set":
            raise _TextEditUnsupported(f"{ch.op}: bilinmeyen değişiklik türü")
    appended: list[str] = []                      # whole new top-level sections for the end of the file
    for path, group in groups.items():
        node = _node_at(root, path)
        if node is None:
            if len(path) != 1:
                raise _TextEditUnsupported(f"{path}: iç içe eksik bölüm")
            pad = " " * _child_indent(root)
            appended.append(f"{path[0]}:{newline}"
                            + "".join(f"{pad}{c.key}: {_scalar(c.value)}{newline}" for c in group))
            continue
        if not isinstance(node, yaml.MappingNode):
            raise _TextEditUnsupported(f"{path}: eşleme değil")       # e.g. "risk:" with nothing below it
        missing: list[Change] = []
        for ch in group:
            value = _value_node(node, ch.key)
            if value is None:
                missing.append(ch)
                continue
            if not isinstance(value, yaml.ScalarNode) or value.style in ("|", ">"):
                raise _TextEditUnsupported(f"{ch.key}: değer tek satırlık değil")
            start, end = int(value.start_mark.index), int(value.end_mark.index)
            # "key:" with nothing after it is an empty node right behind the colon
            edits.append((start, end, (" " if start == end else "") + _scalar(ch.value)))
        if not missing:
            continue
        if node.flow_style:
            close = int(node.end_mark.index) - 1
            if close < 0 or text[close] != "}":
                raise _TextEditUnsupported(f"{path}: satır içi eşlemenin sonu bulunamadı")
            body = ", ".join(f"{c.key}: {_scalar(c.value)}" for c in missing)
            edits.append((close, close, (", " if node.value else "") + body))
        else:
            if not node.value:
                raise _TextEditUnsupported(f"{path}: boş eşleme")
            pad = " " * int(node.value[0][0].start_mark.column)
            at, before = _next_line_start(text, _content_end(node), newline)
            edits.append((at, at, before + "".join(f"{pad}{c.key}: {_scalar(c.value)}{newline}" for c in missing)))

    out = text
    for start, end, replacement in sorted(edits, key=lambda e: (e[0], e[1]), reverse=True):
        out = out[:start] + replacement + out[end:]
    if appended:
        if out and not out.endswith("\n"):
            out += newline
        out += "".join(appended)
    return out


def _rewrite(text: str, data: Any, changes: list[Change], backup_name: str) -> str:
    """Fallback: the whole file through PyYAML (values, key order and placeholders kept; comments lost)."""
    body = yaml.safe_dump(_apply_to_data(data, changes), sort_keys=False, allow_unicode=True,
                          default_flow_style=None, width=4096)
    out = (f"# Bu dosya güncelleme sırasında yeniden yazıldı (açıklama satırları korunamadı).\n"
           f"# Açıklamalı eski hali: {backup_name}\n") + body
    if "\r\n" in text:
        out = out.replace("\n", "\r\n")
    return ("﻿" if text.startswith("﻿") else "") + out


# --------------------------------------------------------------------------- #
# Files
# --------------------------------------------------------------------------- #
def _short_error(exc: BaseException) -> str:
    """One line without values from the file (a pydantic error text would quote them, secrets included)."""
    errors = getattr(exc, "errors", None)
    if callable(errors):
        try:
            parts = [f"{'.'.join(str(x) for x in e.get('loc', ()))}: {e.get('msg', '')}" for e in errors()[:5]]
            return "; ".join(parts) or type(exc).__name__
        except Exception:      # noqa: BLE001 - never fail while describing a failure
            return type(exc).__name__
    return (str(exc).splitlines() or [type(exc).__name__])[0]


def _write_atomic(path: Path, content: bytes) -> None:
    """Replace ``path`` in one step (a crash or an error in between leaves the old file)."""
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "wb") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            shutil.copymode(path, tmp)
        except OSError:
            pass
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _backup_path(path: Path, now: datetime) -> Path:
    base = f"{path.name}.yedek-{now.strftime('%Y%m%d-%H%M%S')}"
    candidate, n = path.with_name(base), 1
    while candidate.exists():
        n += 1
        candidate = path.with_name(f"{base}-{n}")
    return candidate


def migrate_config(path: str | os.PathLike[str] = "config.yaml", *, notes: list[str] | None = None,
                   now: datetime | None = None, terminal: tuple[str | None, str | None] | None = None,
                   env: Any = None, vantage: tuple[str | None, str | None] | None = None,
                   ess: tuple[str | None, str | None] | None = None) -> list[str]:
    """Update ``path`` in place. Returns one Turkish line per change (empty: the file was already up to date
    and nothing was written). ``notes`` (optional list) receives remarks: skipped settings, the backup's name,
    lost comments. Raises :class:`MigrationError` when the file cannot be migrated; the file on disk is then
    the old one. ``terminal`` / ``env`` / ``vantage``: see :func:`plan_changes`."""
    p = Path(path)
    raw_bytes = p.read_bytes()
    try:
        text = raw_bytes.decode("utf-8")
        data = yaml.safe_load(text)
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise MigrationError(f"{p.name} okunamadı ({_short_error(exc)}); hiçbir şey değiştirilmedi") from exc
    if not isinstance(data, dict):
        raise MigrationError(f"{p.name} beklenen biçimde değil; hiçbir şey değiştirilmedi")
    try:
        config = load_config(p)        # the app's own loader: also tells which keys this version knows
    except Exception as exc:
        raise MigrationError(
            f"{p.name} bu sürümle yüklenemiyor ({_short_error(exc)}); hiçbir şey değiştirilmedi") from exc

    changes, found = plan_changes(data, config, terminal=terminal, env=env, vantage=vantage, ess=ess)
    remarks = list(found)
    try:
        if not changes:
            return []
        backup = _backup_path(p, now or datetime.now())
        rewritten = False
        try:
            new_text = _edit_text(text, changes)
            problem = _verify(text, new_text, changes)
            if problem:
                raise _TextEditUnsupported(problem)
        except _TextEditUnsupported:
            rewritten = True
            new_text = _rewrite(text, data, changes, backup.name)
            problem = _verify(text, new_text, changes)
            if problem:
                raise MigrationError(f"{p.name} güvenle güncellenemedi ({problem}); hiçbir şey değiştirilmedi")

        try:
            backup.write_bytes(raw_bytes)
            _write_atomic(p, new_text.encode("utf-8"))
        except OSError as exc:
            raise MigrationError(f"{p.name} yazılamadı ({exc}); hiçbir şey değiştirilmedi") from exc
        try:
            loaded = load_config(p)
            failed = [c.key for c in changes if not c.check(loaded)]
            if failed:
                raise MigrationError(f"yeni değerler etkili olmadı: {', '.join(failed)}")
        except BaseException as exc:
            _write_atomic(p, raw_bytes)            # the old content, byte for byte
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            raise MigrationError(
                f"güncellenen {p.name} bu sürümle yüklenemedi ({_short_error(exc)}); eski hali geri konuldu"
            ) from exc
        remarks.append(f"eski dosyanın yedeği: {backup.name}")
        if rewritten:
            remarks.append("dosyadaki açıklama satırları korunamadı (dosya baştan yazıldı); açıklamalı eski "
                           f"hali {backup.name} dosyasında")
        return [c.text for c in changes if c.text]
    finally:
        if notes is not None:
            notes.extend(remarks)


def set_broker_value(path: str | os.PathLike[str], broker: str, key: str, value: str, *,
                     now: datetime | None = None) -> Path:
    """Replace the value of ONE existing key of ONE broker block (used by tasi.py when a MetaTrader terminal sits
    at another path on the new server). Text edit only: every other byte of the file stays as it is; there is no
    PyYAML rewrite fallback. ``config.yaml.yedek-<timestamp>`` is written first and the new file must load through
    the app's loader with the new value, else the old content is put back. Returns the backup's path; raises
    :class:`MigrationError` (nothing changed) when the key is missing, is a ``${VAR}`` placeholder or the file
    cannot be edited safely."""
    p = Path(path)
    raw_bytes = p.read_bytes()
    try:
        text = raw_bytes.decode("utf-8")
        data = yaml.safe_load(text)
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise MigrationError(f"{p.name} okunamadı ({_short_error(exc)}); hiçbir şey değiştirilmedi") from exc
    brokers = data.get("brokers") if isinstance(data, dict) and isinstance(data.get("brokers"), list) else []
    index = next((i for i, b in enumerate(brokers) if isinstance(b, dict) and str(b.get("name")) == broker), None)
    if index is None:
        raise MigrationError(f"'{broker}' adlı hesap {p.name} içinde yok; hiçbir şey değiştirilmedi")
    current = brokers[index].get(key, _MISSING)
    if current is _MISSING or current is None:
        raise MigrationError(f"{broker}: '{key}' satırı yok; hiçbir şey değiştirilmedi")
    if _is_placeholder(current):
        raise MigrationError(f"{broker}: '{key}' değeri bir ortam değişkeninden (.env) okunuyor; hiçbir şey "
                             "değiştirilmedi")

    def check(c: AppConfig) -> bool:
        return str(getattr(_broker(c, broker), key, None)) == str(value)

    changes = [Change(("brokers", index), key, value, f"{broker}: {key}", check)]
    try:
        new_text = _edit_text(text, changes)
    except _TextEditUnsupported as exc:
        raise MigrationError(f"{p.name} güvenle düzenlenemedi ({exc}); hiçbir şey değiştirilmedi") from exc
    problem = _verify(text, new_text, changes)
    if problem:
        raise MigrationError(f"{p.name} güvenle düzenlenemedi ({problem}); hiçbir şey değiştirilmedi")
    backup = _backup_path(p, now or datetime.now())
    try:
        backup.write_bytes(raw_bytes)
        _write_atomic(p, new_text.encode("utf-8"))
    except OSError as exc:
        raise MigrationError(f"{p.name} yazılamadı ({exc}); hiçbir şey değiştirilmedi") from exc
    try:
        if not check(load_config(p)):
            raise MigrationError(f"yeni değer etkili olmadı: {key}")
    except BaseException as exc:
        _write_atomic(p, raw_bytes)
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        raise MigrationError(
            f"düzenlenen {p.name} yüklenemedi ({_short_error(exc)}); eski hali geri konuldu") from exc
    return backup


def run_cli(path: str, out: Callable[[str], None] = print) -> int:
    """The ``migrate`` command: one line per change. Exit code 0 (also when nothing had to change), 2 on failure."""
    notes: list[str] = []
    try:
        lines = migrate_config(path, notes=notes)
    except MigrationError as exc:
        out(f"Ayar dosyası güncellenemedi: {exc}")
        return 2
    for line in lines:
        out(f"• {line}")
    for note in notes:
        out(f"  not: {note}")
    out(f"{len(lines)} ayar güncellendi." if lines else "Ayar dosyası zaten güncel; değişiklik yapılmadı.")
    return 0


__all__ = ["Change", "MigrationError", "migrate_config", "plan_changes", "run_cli", "set_broker_value"]
