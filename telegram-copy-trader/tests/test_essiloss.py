"""The owner's Essiloss account (30.11): the "Essiloss Private House" group's two chart topics (Ess-crypto-charts,
Ess-forex-charts) are copied to a new Tickmill MetaTrader 5 account of his own ("ess"), 1R = 20 USD, as vantage (no
question, no daily brake, a limit waits for the account's own price). Nothing else of that group is read, its signals
go to no other account, the KLAN group's go nowhere new, and the friend's group copy (/grup) keeps to the KLAN group.

    migrate step 15   adds the ess block, the group to source_chats, mirror_chats = the chats before it, and the two
                      routes - once, only with ESS_LOGIN / ESS_PASSWORD / ESS_SERVER / ESS_CHAT and the account's own
                      Tickmill terminal (never the friend's)
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from copytrader import migrate
from copytrader.config import is_friend_account, load_config, match_topic
from copytrader.telegram.group_mirror import GroupMirror

import test_vantage as tv
from test_preflight_scenarios import _isolate  # noqa: F401  (_isolate: autouse)

ESS_EXE = r"C:\Program Files\Tickmill MT5 Terminal 2\terminal64.exe"
CHAT = "-1001234567890"
ESS_ENV = {"ESS_LOGIN": "9001", "ESS_PASSWORD": "ess-secret-pw", "ESS_SERVER": "Tickmill-Live", "ESS_CHAT": CHAT}
KLAN = -1003782294463


def _write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, logged_in: bool = True) -> Path:
    for name in ESS_ENV:
        monkeypatch.delenv(name, raising=False)
    path = tv._write(tmp_path, monkeypatch, tv._server_yaml())
    if logged_in:                                      # (login --oturum data/telegram_essiloss was run)
        (path.parent / "data").mkdir(exist_ok=True)
        (path.parent / "data" / "telegram_essiloss.session").write_bytes(b"")
    return path


def _migrate(path: Path, env: dict[str, str] | None, *, notes: list[str] | None = None,
             ess: tuple[str | None, str | None] | None = (ESS_EXE, None)) -> list[str]:
    return migrate.migrate_config(path, notes=notes, terminal=(None, None), env={} if env is None else env,
                                  vantage=(None, "no vantage here"), ess=ess)


def _ess(lines: list[str]) -> list[str]:
    return [ln for ln in lines if "ess" in ln.lower() and "vantage" not in ln.lower()]


def test_migrate_adds_the_account_the_group_and_its_two_topics_once(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write(tmp_path, monkeypatch)
    notes: list[str] = []
    lines = _migrate(path, ESS_ENV, notes=notes)
    assert any(ln.startswith("ess: Essiloss için Tickmill MT5 hesabı eklendi") and "1R = 20 USD" in ln for ln in lines)
    raw = path.read_text(encoding="utf-8")
    for value in ("ess-secret-pw", "9001"):
        assert value not in raw and not any(value in t for t in [*lines, *notes])
    data = yaml.safe_load(raw)
    assert data["brokers"][-1] == {
        "name": "ess", "type": "mt5_bridge", "enabled": True, "optional": True, "friend_account": False,
        "terminal_path": ESS_EXE, "broker_company": "Tickmill", "login": "${ESS_LOGIN:-}",
        "password": "${ESS_PASSWORD:-}", "server": "${ESS_SERVER:-}", "risk_usd": 20, "daily_loss_limit_pct": 0,
        "confirm_open": False, "entry_trigger": "own_touch"}
    tg = data["telegram"]
    assert tg["source_chats"] == [KLAN] and "mirror_chats" not in tg          # (the main account: as it was)
    assert tg["extra_accounts"] == [{"name": "essiloss", "session_path": "data/telegram_essiloss",
                                     "source_chats": [int(CHAT)]}]
    routes = {t["name"]: (t["title_contains"], t["brokers"], t["kind"]) for t in tg["topics"]}
    assert routes["ess-kripto"] == (["Ess-crypto-charts"], ["ess"], "crypto")
    assert routes["ess-fx"] == (["Ess-forex-charts"], ["ess"], "fx")
    assert all(t["chats"] == [int(CHAT)] for t in tg["topics"] if t["name"].startswith("ess-"))
    assert routes["kripto"][1] == ["binance", "breakout", "tickmill"] and routes["fx"][1] == ["fx", "tickmill"]
    # the bot loads it
    for name, value in ESS_ENV.items():
        monkeypatch.setenv(name, value)
    cfg = load_config(path)
    e = next(b for b in cfg.brokers if b.name == "ess")
    assert (e.login, e.server, e.risk_usd, e.entry_trigger, e.confirm_open) == (9001, "Tickmill-Live", 20,
                                                                                 "own_touch", False)
    assert e.optional and not is_friend_account(e) and e.daily_loss_limit_pct == 0
    (extra,) = cfg.telegram.extra_accounts
    assert extra.source_chats == [int(CHAT)] and extra.session_path.endswith("telegram_essiloss")
    # which topic goes where: only the two chart topics, only to ess; the KLAN topics as before
    topics = cfg.telegram.topics
    ess_chat = int(CHAT)
    assert match_topic(topics, "Ess-crypto-charts", ess_chat).brokers == ["ess"]
    assert match_topic(topics, "Ess-forex-charts", ess_chat).brokers == ["ess"]
    for other in ("Genel Sohbet", "Duyurular", "Feedback", "Eğitici-İçerikler"):
        assert match_topic(topics, other, ess_chat) is None
    # each group's routes only: whatever a topic is called, it never reaches the other group's accounts
    assert match_topic(topics, "Essiloss Challenge", ess_chat) is None
    assert match_topic(topics, "Aralık Ayı Kripto İşlemleri", ess_chat) is None
    assert match_topic(topics, "Ess-crypto-charts", KLAN) is None
    assert match_topic(topics, "Aralık Ayı Kripto İşlemleri", KLAN).name == "kripto"
    assert match_topic(topics, "Kasım Challenge 2", KLAN).name == "challenge2"
    # a second run changes nothing
    before = path.read_bytes()
    assert _migrate(path, ESS_ENV) == [] and path.read_bytes() == before


def test_without_the_env_lines_nothing_is_added_or_said(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write(tmp_path, monkeypatch)
    notes: list[str] = []
    assert _ess(_migrate(path, {}, notes=notes)) == []
    assert not any("Essiloss" in n for n in notes)
    assert "ess" not in {b["name"] for b in yaml.safe_load(path.read_text(encoding="utf-8"))["brokers"]}


@pytest.mark.parametrize("bad, said", [
    ({"ESS_CHAT": ""}, "eksik: ESS_CHAT"),
    ({"ESS_LOGIN": "abc"}, "ESS_LOGIN bir hesap numarası değil"),
    ({"ESS_SERVER": "Vantage-Live"}, "ESS_SERVER adında 'Tickmill' geçmiyor"),
    ({"ESS_CHAT": "essiloss"}, "ESS_CHAT bir grup numarası değil"),
])
def test_unusable_env_values_add_nothing_and_are_never_shown(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                            bad: dict[str, str], said: str) -> None:
    path = _write(tmp_path, monkeypatch)
    notes: list[str] = []
    _migrate(path, {**ESS_ENV, **bad}, notes=notes)
    assert any(said in n for n in notes), notes
    assert not any("ess-secret-pw" in n for n in notes)
    assert "ess" not in {b["name"] for b in yaml.safe_load(path.read_text(encoding="utf-8"))["brokers"]}


def test_the_friends_terminal_is_never_taken(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "pf"
    friend = root / "Tickmill MT5 Terminal" / "terminal64.exe"
    friend.parent.mkdir(parents=True)
    friend.write_bytes(b"")
    path = _write(tmp_path, monkeypatch)
    cfg = load_config(path)
    next(b for b in cfg.brokers if b.name == "tickmill").__dict__["terminal_path"] = str(friend)
    # only the friend's terminal: none for ess
    found, why = migrate.ess_terminal(cfg, {}, roots=[root])
    assert found is None and "ikinci bir Tickmill MT5 terminali bulunamadı" in (why or "")
    # a second one: that one
    second = root / "Tickmill MT5 Terminal 2" / "terminal64.exe"
    second.parent.mkdir(parents=True)
    second.write_bytes(b"")
    found, why = migrate.ess_terminal(cfg, {}, roots=[root])
    assert found == str(second) and why is None
    # the override wins
    assert migrate.ess_terminal(cfg, {"COPYTRADER_ESS_TERMINAL": str(second)}, roots=[])[0] == str(second)


def test_a_mirror_with_chats_copies_only_those(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(GroupMirror, "active", property(lambda self: True))     # (as if /grup ac)
    listener = SimpleNamespace(chat_ids={KLAN, int(CHAT)})
    m = GroupMirror(db=None, notifier=SimpleNamespace(), listener=listener, data_dir=str(tmp_path), chats=[KLAN])
    taken: list[Any] = []
    m._put = taken.append                                         # type: ignore[method-assign]
    m.offer(SimpleNamespace(chat_id=int(CHAT), id=5, sender_id=1, date=None))
    assert taken == []
    m.offer(SimpleNamespace(chat_id=KLAN, id=6, sender_id=1, date=None))
    assert len(taken) == 1
    # no setting: every source chat, as before
    m2 = GroupMirror(db=None, notifier=SimpleNamespace(), listener=listener, data_dir=str(tmp_path))
    taken2: list[Any] = []
    m2._put = taken2.append                                       # type: ignore[method-assign]
    m2.offer(SimpleNamespace(chat_id=int(CHAT), id=5, sender_id=1, date=None))
    assert len(taken2) == 1


def test_without_the_second_accounts_login_nothing_is_added(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write(tmp_path, monkeypatch, logged_in=False)
    notes: list[str] = []
    _migrate(path, ESS_ENV, notes=notes)
    assert any("ikinci Telegram hesabıyla henüz giriş yapılmamış" in n and "login --code --oturum" in n
               for n in notes), notes
    assert "ess" not in {b["name"] for b in yaml.safe_load(path.read_text(encoding="utf-8"))["brokers"]}


async def test_an_extra_account_that_cannot_start_is_told_and_the_bot_goes_on() -> None:
    from copytrader import app as app_mod

    told: list[str] = []

    class Note:
        async def notify(self, text: str, *_a: Any) -> None:
            told.append(text)

    class Bad:
        stopped = False

        async def start(self) -> None:
            raise RuntimeError("yetkisiz oturum")

        async def stop(self) -> None:
            Bad.stopped = True

    class Good:
        async def start(self) -> None:
            return None

        async def run_until_disconnected(self) -> None:
            import asyncio
            await asyncio.sleep(3600)

        async def stop(self) -> None:
            return None

    app = SimpleNamespace(extra_listeners=[("essiloss", Bad()), ("ikinci", Good())], notifier=Note())
    tasks = await app_mod._start_extra_listeners(app)               # type: ignore[arg-type]
    assert len(tasks) == 1 and Bad.stopped
    assert any("'essiloss' Telegram hesabı bağlanamadı" in t and "yetkisiz oturum" in t for t in told)
    for t in tasks:
        t.cancel()


def test_the_extra_accounts_listener_gets_its_own_session_and_groups(tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    from copytrader import app as app_mod
    path = _write(tmp_path, monkeypatch)
    _migrate(path, ESS_ENV)
    for name, value in ESS_ENV.items():
        monkeypatch.setenv(name, value)
    cfg = load_config(path)
    made: list[Any] = []

    class FakeListener:
        def __init__(self, tg: Any, *_a: Any, **_k: Any) -> None:
            self.tg = tg
            made.append(self)

    built = app_mod.build_app(cfg, listener_factory=FakeListener, broker_factory=lambda c: SimpleNamespace(
        name=c.name, config=c), notifier=SimpleNamespace())
    main, extra = made
    assert main.tg.source_chats == [KLAN] and main.tg.session_path.endswith("telegram_user")
    assert extra.tg.source_chats == [int(CHAT)] and extra.tg.session_path.endswith("telegram_essiloss")
    assert extra.tg.extra_accounts == [] and [n for n, _ in built.extra_listeners] == ["essiloss"]


async def test_an_engine_batch_of_the_second_group_takes_only_its_own_routes(tmp_path: Path,
                                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    from copytrader.engine.orchestrator import Engine
    from copytrader.models import StoredMessage
    from datetime import datetime, timezone
    path = _write(tmp_path, monkeypatch)
    _migrate(path, ESS_ENV)
    for name, value in ESS_ENV.items():
        monkeypatch.setenv(name, value)
    cfg = load_config(path)
    eng = Engine.__new__(Engine)
    eng.config = cfg

    def batch(chat: int, title: str) -> list[StoredMessage]:
        return [StoredMessage(chat_id=chat, message_id=1, sender_id=1, sender_name="x",
                              date=datetime.now(timezone.utc), text="", topic_id=5, topic_title=title)]
    assert eng._route_of(batch(int(CHAT), "Ess-forex-charts"))[0].name == "ess-fx"
    assert eng._route_of(batch(int(CHAT), "Kasım Challenge 2"))[0] is None
    assert eng._route_of(batch(KLAN, "Kasım Challenge 2"))[0].name == "challenge2"
