"""Fronta příkazů pro companion.

Příkazy z API se ukládají do tabulky commands a provádějí se postupně, jeden
po druhém, jen když je companion připojený. Fronta je v DB, takže přežije
restart serveru; rozpracované příkazy se po startu vrátí do fronty.

Odesílání zpráv:
  kanál – nastaví region kanálu (flood scope), odešle, vrátí výchozí region.
          Kanálové zprávy nemají ACK, končí stavem "sent".
          Když ji žádný repeater nezopakuje, pošle ji jednou znovu; paket je totožný,
          takže kdo ho už slyšel, ten ho zahodí a zpráva se nezdvojí.
  DM    – odešle a čeká na ACK. Bez ACK zkusí znovu (stejný čas zprávy, vyšší
          číslo pokusu), pravidla viz delivery.py, výběr tras viz paths.py.
          Jednomu kontaktu jde vždy jen jedna zpráva naráz, další čekají na výsledek.
          Po rychlých pokusech zpráva zůstane „sent“ s delivery = waiting a server ji
          doručuje dál: s rostoucím odstupem a hned, jak se příjemce ozve.
          Pozdní ACK kteréhokoli pokusu zprávu potvrdí.
  room  – jako DM, ale bez odložených pokusů: room server starší zprávu po novější
          (nebo po přihlášení) tiše zahodí.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Optional

from meshcore import EventType

from .. import serialize
from ..db.repo import Repository
from ..db.types import utcnow
from . import delivery as rules
from .manager import CompanionUnavailable, is_timeout
from .scope import ScopeError, with_scope

if TYPE_CHECKING:
    from ..config import CompanionConfig
    from ..events import EventBus
    from ..hops import HopResolver
    from .manager import CompanionManager

logger = logging.getLogger("meshcore_server.queue")

EXPIRY_CHECK_INTERVAL = 5.0   # s
CHANNEL_ECHO_WAIT = 15.0      # s, jak dlouho čekat, než zprávu do kanálu někdo zopakuje
RX_LOG_FRESH = 1800.0         # s, companion hlásí zachycené pakety, chybějící ozvěna tedy něco znamená
EVIDENCE_DELAY = 25.0         # s, než analyzer dostane pakety od observerů
UNCONFIRMED = "příjemce nepotvrdil doručení"
HELD = object()               # příkaz čeká, až skončí předchozí zpráva témuž kontaktu
REPEAT_WINDOW = 120.0         # s, jak dlouho po odeslání počítat opakování repeatery


def channel_msg_hash(sender_ts: int, full_text: str) -> int:
    """Hash kanálové zprávy, jak ho počítá knihovna meshcore z RX logu.

    full_text je text tak, jak jde do éteru: „jméno: zpráva“.
    """
    digest = hashlib.sha256(int(sender_ts).to_bytes(4, "little") + full_text.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "little")


class CommandError(Exception):
    """Příkaz selhal z důvodu, který nemá smysl opakovat."""


@dataclass
class Sent:
    """Poslední odeslaný pokus soukromé zprávy."""

    key: str
    at: float
    flood: bool
    full: float                                     # jak dlouho čekat, když paket někdo zopakoval
    echo: bool = False
    by: list[str] = field(default_factory=list)     # repeatery, od kterých companion ozvěnu slyšel
    packets: set[bytes] = field(default_factory=set)


@dataclass
class Waiting:
    """Zpráva v odložené fázi doručování."""

    key: str
    until: float
    last: float                 # kdy odešel poslední pokus
    next: Optional[float]       # None = až se příjemce ozve


class CommandQueue:
    def __init__(
        self,
        repo: Repository,
        manager: "CompanionManager",
        cfg: "CompanionConfig",
        bus: Optional["EventBus"] = None,
        hops: Optional["HopResolver"] = None,
        actions=None,
        paths=None,
        evidence: Optional[Callable[[str, str, list[float]], Awaitable[bool]]] = None,
    ) -> None:
        # evidence(vlastní klíč, klíč příjemce, časy pokusů) → zachytil někdo odpověď příjemce? (analyzer, nepovinné)
        self.evidence = evidence
        self._active: dict[str, int] = {}           # kontakt → zpráva, která se mu právě doručuje
        self._held: dict[str, deque[int]] = {}      # kontakt → příkazy čekající, až doručování skončí
        self._waiting: dict[int, Waiting] = {}      # id zprávy → odložené doručování
        self._sent: dict[int, Sent] = {}            # id zprávy → poslední pokus
        self._rounds: dict[int, rules.Round] = {}   # id zprávy → probíhající řada pokusů
        self._later_done: dict[int, int] = {}       # id zprávy → kolik odložených kol už proběhlo
        self._times: dict[int, list[float]] = {}    # id zprávy → časy pokusů (unix), kvůli dohledání v analyzeru
        self._verified: set[int] = set()            # „nejspíš doručené“, u kterých už se potvrzení ověřovalo
        self._tasks: set[asyncio.Task] = set()
        self._rx_seen = 0.0                         # kdy companion naposledy ohlásil zachycený paket
        self.paths = paths      # PathBook – paměť tras; None = vždy jen trasa z companionu
        self._tried: dict[int, set[int]] = {}       # id zprávy → už zkoušené trasy
        self.actions = actions  # DeviceActions – přidání kontaktu do companionu před DM
        self.repo = repo
        self.manager = manager
        self.cfg = cfg
        self.bus = bus
        self.hops = hops
        self._wake = asyncio.Event()
        # kód ACK → (id zprávy, id trasy nebo None) pro všechny pokusy
        self._ack_map: dict[str, tuple[int, Optional[int]]] = {}
        self._last_path: dict[int, int] = {}        # id zprávy → trasa běžícího pokusu
        self._ack_timers: dict[int, asyncio.TimerHandle] = {}
        # hash odeslané kanálové zprávy → (id zprávy, konec sledování, repeatery)
        self._repeat_watch: dict[int, tuple[int, float, list[str]]] = {}
        manager.add_event_handler(self._on_event)

    # ------------------------------------------------------------- API

    def wake(self) -> None:
        self._wake.set()

    async def enqueue_message(self, message: dict, token_id: Optional[int]) -> tuple[dict, int]:
        """Uloží odchozí zprávu do DB a zařadí ji k odeslání. Vrátí (zpráva, id příkazu)."""
        msg_id, cmd_id = await self.repo.create_outgoing_message(message, token_id)
        row = await self.repo.get_message(msg_id)
        data = await serialize.message_with_hops(row, self.hops)
        await self._publish("message.created", data)
        self.wake()
        return data, cmd_id

    async def add_copy(self, row: dict) -> tuple[int, bool]:
        """Uloží kopii zprávy, kterou companionu předala aplikace přímo (Bluetooth, USB). Nic se neodesílá."""
        msg_id, new, changed = await self.repo.save_copy(row)
        if new:
            await self._publish("message.created", await serialize.message_with_hops(
                await self.repo.get_message(msg_id), self.hops))
        elif changed:
            await self._publish_status(msg_id)
        return msg_id, new

    async def run(self, stop: asyncio.Event) -> None:
        requeued = await self.repo.requeue_running_commands()
        if requeued:
            logger.info("Fronta: %d rozpracovaných příkazů vráceno k provedení", requeued)
        await self._resume()
        stop_task = asyncio.create_task(stop.wait())
        try:
            while not stop.is_set():
                await self._expire()
                await self._due()
                if self.manager.connected.is_set():
                    cmd = await self.repo.next_pending_command()
                    if cmd is not None:
                        await self._execute(cmd)
                        continue
                # Nic k provedení (nebo companion offline): počkat na probuzení.
                self._wake.clear()
                waiters = [stop_task, asyncio.create_task(self._wake.wait()),
                           asyncio.create_task(self.manager.connected.wait())
                           if not self.manager.connected.is_set() else None]
                waiters = [w for w in waiters if w is not None]
                await asyncio.wait(waiters, timeout=self._idle(), return_when=asyncio.FIRST_COMPLETED)
                for w in waiters:
                    if w is not stop_task:
                        w.cancel()
        finally:
            stop_task.cancel()
            for handle in self._ack_timers.values():
                handle.cancel()
            for task in self._tasks:
                task.cancel()

    # -------------------------------------------------------- provádění

    async def _execute(self, cmd: dict) -> None:
        cmd_id = cmd["id"]
        await self.repo.update_command(cmd_id, status="running", started_at=utcnow())
        try:
            if cmd["type"] == "send_msg":
                result = await self._send_message(cmd)
            else:
                raise CommandError(f"neznámý příkaz {cmd['type']!r}")
        except CompanionUnavailable as exc:
            # Companion neodpověděl nebo spojení spadlo – příkaz se zkusí znovu.
            logger.warning("Příkaz %d odložen: %s", cmd_id, exc)
            await self.repo.update_command(cmd_id, status="pending", started_at=None)
            await asyncio.sleep(2)  # ať se při potížích nezacyklíme
            return
        except CommandError as exc:
            await self._finish(cmd_id, "failed", str(exc))
            return
        except Exception as exc:  # noqa: BLE001
            logger.exception("Příkaz %d selhal", cmd_id)
            await self._finish(cmd_id, "failed", f"interní chyba: {exc}")
            msg = await self.repo.get_message((cmd.get("payload") or {}).get("message_id") or 0)
            if msg is not None and msg["kind"] != "channel":
                await self._keep_trying(msg["id"])
                await self._release(msg["contact_key"], msg["id"])
            return
        if result is HELD:
            return
        await self._finish(cmd_id, "done", None, result)

    async def _finish(self, cmd_id: int, status: str, error: Optional[str], result: Any = None) -> None:
        await self.repo.update_command(cmd_id, status=status, error=error, finished_at=utcnow())
        await self._publish("command.finished", {"id": cmd_id, "status": status, "error": error, "result": result})

    async def _send_message(self, cmd: dict) -> dict:
        msg_id = (cmd.get("payload") or {}).get("message_id")
        msg = await self.repo.get_message(msg_id) if msg_id else None
        if msg is None:
            raise CommandError("zpráva neexistuje")
        if (cmd.get("payload") or {}).get("repeat"):
            return await self._send_repeat(msg)
        key = msg.get("contact_key") if msg["kind"] != "channel" else None
        if msg["status"] in ("acked", "failed"):
            await self._release(key, msg_id)
            return {"message_id": msg_id, "status": msg["status"]}
        expired = msg["expires_at"] is not None and msg["expires_at"] < utcnow()
        if expired and msg["status"] == "pending":
            await self._message_failed(msg_id, "vypršel čas na odeslání")
            await self._release(key, msg_id)
            raise CommandError("vypršel čas na odeslání")
        if expired and msg["status"] == "sent":
            # Opakování DM, které čekalo, než se companion znovu připojí.
            await self._message_failed(msg_id, UNCONFIRMED)
            await self._release(key, msg_id)
            raise CommandError(UNCONFIRMED)

        attempt = msg["attempts"] or 0
        if key:
            busy = self._active.get(key)
            if busy not in (None, msg_id):
                # Dvě zprávy naráz by se v éteru rušily navzájem i s potvrzením.
                await self.repo.update_command(cmd["id"], status="held", started_at=None)
                if self._active.get(key) in (None, msg_id):
                    return await self._send_message(cmd)  # předchozí mezitím skončila, další uvolnění už by nepřišlo
                self._held.setdefault(key, deque()).append(cmd["id"])
                return HELD
            self._active[key] = msg_id
        try:
            if msg["kind"] == "channel":
                await self._send_channel(msg)
                await self._message_status(msg_id, status="sent", attempts=attempt + 1, error=None)
            else:
                await self._send_dm(msg, attempt)
        except CommandError as exc:
            if not await self._keep_trying(msg_id):
                await self._message_failed(msg_id, str(exc), attempts=attempt + 1)
            await self._release(key, msg_id)
            raise
        return {"message_id": msg_id, "attempt": attempt + 1}

    async def _keep_trying(self, msg_id: int) -> bool:
        """Chyba při dalším pokusu nic nemění na tom, že zpráva už odešla: doručuje se dál."""
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["status"] != "sent" or not self._persistent(msg) or msg["expires_at"] is None:
            return False
        self._rounds.pop(msg_id, None)
        self._tried.pop(msg_id, None)
        await self._postpone(msg)
        return True

    async def _send_repeat(self, msg: dict) -> dict:
        """Opakování zprávy do kanálu. Zpráva už odešla, neúspěch tady její stav nemění."""
        late = msg["expires_at"] is not None and msg["expires_at"] < utcnow()
        if not late and msg["status"] == "sent" and not msg["heard_repeats"]:
            await self._send_channel(msg)
            await self._message_status(msg["id"], attempts=(msg["attempts"] or 0) + 1)
        return {"message_id": msg["id"], "status": msg["status"]}

    async def _send_channel(self, msg: dict) -> None:
        channel = await self.repo.get_channel(msg["channel_idx"])
        if channel is None:
            raise CommandError(f"kanál {msg['channel_idx']} v companionu neexistuje")
        region = channel.get("region")

        async def do(mc):
            try:
                return await with_scope(
                    mc, region, lambda: mc.commands.send_chan_msg(msg["channel_idx"], msg["text"], msg["sender_ts"])
                )
            except ScopeError as exc:
                raise CommandError(str(exc)) from exc

        res = await self.manager.call(do)
        self._check_result(res, "odeslání do kanálu")
        if msg.get("sender_name") is not None:
            full = f"{msg['sender_name']}: {msg['text']}"
            self._expire_repeat_watch()
            self._repeat_watch[channel_msg_hash(msg["sender_ts"], full)] = (
                msg["id"], time.monotonic() + REPEAT_WINDOW, []
            )
            if self.cfg.channel_repeat and not msg["attempts"]:
                self._later(CHANNEL_ECHO_WAIT, lambda: self._repeat_channel(msg["id"]))

    async def _repeat_channel(self, msg_id: int) -> None:
        """Zprávu do kanálu, kterou nikdo nezopakoval, pošle ještě jednou."""
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["status"] != "sent" or msg["heard_repeats"] or msg["attempts"] != 1:
            return
        if time.monotonic() - self._rx_seen > RX_LOG_FRESH or not self._rx_seen:
            return  # companion zachycené pakety nehlásí, o ozvěně nic nevíme
        logger.info("Zprávu %d v kanálu nikdo nezopakoval, posílám ji ještě jednou", msg_id)
        await self.repo.insert_command("send_msg", {"message_id": msg_id, "repeat": True})
        self.wake()

    async def _send_dm(self, msg: dict, attempt: int) -> None:
        key = msg.get("contact_key")
        if not key:
            raise CommandError("kontakt nemá známý public key")
        mc = self.manager.mc
        if self.actions is not None and mc is not None and key not in mc.contacts and self.cfg.auto_add_contacts_on_send:
            from .actions import ActionError

            try:
                await self.actions.ensure_on_device(key)
            except ActionError as exc:
                raise CommandError(f"kontakt nejde přidat do companionu: {exc}") from exc

        # region kontaktu (platí jen pro odeslání floodem – bez známé trasy nebo po jejím resetu)
        region = (await self.repo.get_contact(key) or {}).get("region")

        route = None
        if self.paths is not None:
            if mc is not None and key in mc.contacts:
                await self.paths.from_contacts([mc.contacts[key]], fresh=False)  # trasa, kterou má companion právě teď
            tried = self._tried.setdefault(msg["id"], set())
            route = await self.paths.pick(key, attempt, self.cfg.dm_max_attempts, tried)

        async def do(mc):
            nonlocal route
            if key not in mc.contacts:
                raise CommandError("kontakt není v companionu")
            if self.paths is not None:
                try:
                    await self._set_route(mc, key, route, msg["id"])
                except CommandError as exc:
                    # Zpráva odejde po trase, kterou companion má; výsledek se pak žádné trase nepřičte.
                    logger.warning("DM %d: %s", msg["id"], exc)
                    route = None
            # Poslední pokus jde floodem: přímá trasa zřejmě přestala fungovat.
            elif attempt >= min(self.cfg.dm_max_attempts - 1, 2) and attempt > 0:
                contact = mc.contacts[key]
                if contact.get("out_path_len", -1) >= 0:
                    logger.info("DM %d: reset trasy ke kontaktu, poslední pokus floodem", msg["id"])
                    await mc.commands.reset_path(key)
            try:
                return await with_scope(
                    mc, region, lambda: mc.commands.send_msg(key, msg["text"], msg["sender_ts"],
                                                              attempt=rules.wire_attempt(attempt, msg["text"]))
                )
            except ScopeError as exc:
                raise CommandError(str(exc)) from exc

        res = await self.manager.call(do)
        self._check_result(res, "odeslání DM")
        ack = res.payload["expected_ack"]
        ack = ack.hex() if isinstance(ack, (bytes, bytearray)) else str(ack)
        if route is not None:
            self._tried[msg["id"]].add(route["id"])
            self._last_path[msg["id"]] = route["id"]
            await self.repo.path_sent(route["id"])
        self._ack_map[ack] = (msg["id"], route["id"] if route else None)
        now = await self.repo.get_message(msg["id"])
        if now is None or now["status"] in ("acked", "failed"):
            # Uživatel zprávu zastavil, zrovna když odcházela; stav zůstane, pozdní potvrzení se ale pořád pozná.
            await self._message_status(msg["id"], attempts=attempt + 1, expected_ack=ack)
            self._last_path.pop(msg["id"], None)
            self._forget(msg["id"])
            await self._release(key, msg["id"])
            return
        flood = res.payload.get("type") == 1
        base, full = rules.waits(res.payload.get("suggested_timeout", 0) / 1000, flood)
        old = self._sent.get(msg["id"])
        self._sent[msg["id"]] = Sent(key, time.monotonic(), flood, full, by=old.by if old else [])
        self._times.setdefault(msg["id"], []).append(time.time())
        self._arm_ack_timer(msg["id"], base)
        await self._message_status(
            msg["id"], status="sent", attempts=attempt + 1, expected_ack=ack, error=None, next_try_at=None,
        )

    async def _set_route(self, mc, key: str, route: Optional[dict], msg_id: int) -> None:
        """Nastaví companionu trasu pro tento pokus; route None = flood."""
        contact = mc.contacts[key]
        hops = contact.get("out_path_len", -1)
        if route is None:
            if hops < 0:
                return
            res = await mc.commands.reset_path(key)
            values = {"out_path": None, "out_path_len": -1}
        else:
            size = int(contact.get("out_path_hash_mode") or 0) + 1
            if hops == route["hops"] and (contact.get("out_path") or "") == route["path"] and (
                    hops == 0 or size == route["hash_size"]):
                return
            before = {k: contact.get(k) for k in ("out_path", "out_path_len", "out_path_hash_mode")}
            res = await mc.commands.change_contact_path(contact, route["path"], path_hash_mode=route["hash_size"] - 1)
            if is_timeout(res) or res.type == EventType.ERROR:
                contact.update(before)  # knihovna si novou trasu zapíše ještě před odpovědí
            values = {"out_path": route["path"] or None, "out_path_len": route["hops"]}
        self._check_result(res, "nastavení trasy")
        logger.info("DM %d: %s", msg_id, "floodem" if route is None else
                    f"po trase {route['path'] or '(přímo)'} ({route['source']}, {route['acked']}/{route['sent']})")
        await self.repo.update_contact_fields(key, **values)
        row = await self.repo.get_contact(key)
        if row:
            await self._publish("contact.updated", serialize.contact(row))

    async def _path_failed(self, msg_id: int) -> None:
        path_id = self._last_path.pop(msg_id, None)
        if path_id is not None:
            await self.repo.path_result(path_id, False, utcnow())

    @staticmethod
    def _check_result(res, what: str) -> None:
        if is_timeout(res):
            raise CompanionUnavailable(f"{what}: companion neodpověděl")
        if res.type == EventType.ERROR:
            payload = res.payload or {}
            reason = payload.get("code_string") or payload.get("reason") or payload.get("error_code")
            raise CommandError(f"{what} selhalo: {reason}")

    # ------------------------------------------------------------- ACK

    def _arm_ack_timer(self, msg_id: int, timeout: float) -> None:
        old = self._ack_timers.pop(msg_id, None)
        if old:
            old.cancel()
        loop = asyncio.get_running_loop()
        self._ack_timers[msg_id] = loop.call_later(
            timeout, lambda: asyncio.create_task(self._ack_timeout(msg_id))
        )

    async def _ack_timeout(self, msg_id: int) -> None:
        self._ack_timers.pop(msg_id, None)
        sent = self._sent.get(msg_id)
        if sent is not None and sent.echo:
            left = sent.full - (time.monotonic() - sent.at)
            if left > 0.05:  # paket někdo zopakoval, potvrzení je nejspíš na cestě
                self._arm_ack_timer(msg_id, left)
                return
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["status"] != "sent":
            if msg is not None:
                await self._release(msg.get("contact_key"), msg_id)
            return
        await self._path_failed(msg_id)
        round_ = self._rounds.setdefault(msg_id, rules.first_round(self.cfg.dm_max_attempts, self._persistent(msg)))
        echo = sent is not None and sent.echo
        if round_.failed(echo and sent.flood):
            logger.info("DM %d bez potvrzení (%s), následuje %d. pokus", msg_id,
                        "síť ji šířila" if echo else "bez ozvěny", (msg["attempts"] or 0) + 1)
            self._later(random.uniform(0, rules.JITTER), lambda: self._retry(msg_id))
            return
        self._tried.pop(msg_id, None)
        self._rounds.pop(msg_id, None)
        if self._persistent(msg):
            await self._postpone(msg)
        else:
            await self._message_failed(msg_id, UNCONFIRMED)
        await self._release(msg["contact_key"], msg_id)

    async def _retry(self, msg_id: int) -> None:
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["status"] != "sent":
            if msg is not None:
                await self._release(msg.get("contact_key"), msg_id)
            return
        await self.repo.insert_command("send_msg", {"message_id": msg_id, "retry": True})
        self.wake()

    # ------------------------------------------------ odložené doručování

    def _persistent(self, msg: dict) -> bool:
        return msg["kind"] == "dm" and self.cfg.dm_persist_hours > 0

    def _later(self, delay: float, job: Callable[[], Awaitable[None]]) -> None:
        async def run() -> None:
            await asyncio.sleep(delay)
            try:
                await job()
            except Exception:  # noqa: BLE001
                logger.exception("Doručování zpráv: neočekávaná chyba")

        task = asyncio.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _release(self, key: Optional[str], msg_id: int) -> None:
        """Doručování zprávy pro tuto chvíli skončilo, na řadě je další zpráva témuž kontaktu."""
        self._sent.pop(msg_id, None)
        if not key or self._active.get(key) not in (None, msg_id):
            return
        self._active.pop(key, None)
        held = self._held.get(key)
        if held:
            await self.repo.update_command(held.popleft(), status="pending")
            if not held:
                del self._held[key]
        self.wake()

    async def _postpone(self, msg: dict) -> None:
        now, attempts = time.monotonic(), msg["attempts"] or 0
        done = self._later_done.get(msg["id"], 0)
        self._later_done[msg["id"]] = done + 1
        delay = None if msg["delivery"] == "probable" or attempts >= rules.MAX_TOTAL else rules.next_delay(done)
        until = msg["expires_at"] or utcnow()
        self._waiting[msg["id"]] = Waiting(
            msg["contact_key"], now + (until - utcnow()).total_seconds(), now, None if delay is None else now + delay)
        logger.info("DM %d zatím bez potvrzení (%d pokusů), další %s", msg["id"], attempts,
                    "až se příjemce ozve" if delay is None else f"za {delay:.0f} s nebo až se příjemce ozve")
        await self._message_status(msg["id"], delivery=msg["delivery"] or "waiting",
                                   next_try_at=None if delay is None else utcnow() + timedelta(seconds=delay))
        if self.evidence is not None and msg["delivery"] != "probable" and self._times.get(msg["id"]):
            self._later(EVIDENCE_DELAY, lambda: self._look_for_reply(msg["id"]))

    async def _look_for_reply(self, msg_id: int) -> None:
        """Zachytil někdo jiný odpověď příjemce, která k nám nedorazila?"""
        mc, times, w = self.manager.mc, self._times.pop(msg_id, []), self._waiting.get(msg_id)
        own = ((mc.self_info or {}).get("public_key") or "") if mc is not None else ""
        if w is None or not own or not times:
            return
        try:
            found = await self.evidence(own, w.key, times)
        except Exception as exc:  # noqa: BLE001 – internet není k doručování potřeba
            logger.debug("Odpověď příjemce se nepodařilo dohledat: %s", exc)
            return
        msg = await self.repo.get_message(msg_id)
        if not found or msg is None or msg["status"] != "sent":
            return
        logger.info("DM %d nejspíš doručena, odpověď příjemce zachytili observeři", msg_id)
        if msg_id in self._waiting:
            self._waiting[msg_id].next = None  # dál už jen jednou ověřit, až se příjemce ozve
        await self._message_status(msg_id, delivery="probable", next_try_at=None)

    async def _resume(self) -> None:
        """Po startu naváže na zprávy, které zůstaly bez potvrzení."""
        own = ((await self.repo.get_device()) or {}).get("public_key") or ""
        for msg in await self.repo.undelivered_messages():
            if msg["expires_at"] is None:
                continue  # kopie zprávy, kterou odeslala aplikace sama
            if msg["expires_at"] < utcnow():
                if msg["delivery"] != "probable":
                    await self._message_failed(msg["id"], UNCONFIRMED)
                continue
            if own and msg["sender_ts"]:
                for code in rules.ack_codes(msg["sender_ts"], msg["text"], own):
                    self._ack_map.setdefault(code, (msg["id"], None))
            if not self._persistent(msg):
                if (msg["attempts"] or 0) >= self.cfg.dm_max_attempts:
                    await self._message_failed(msg["id"], UNCONFIRMED)
                elif not await self.repo.has_pending_send(msg["id"]):
                    await self._retry(msg["id"])
                continue
            now = time.monotonic()
            left = None if msg["next_try_at"] is None else max(5.0, (msg["next_try_at"] - utcnow()).total_seconds())
            if msg["delivery"] is None:
                left = 5.0  # server skončil uprostřed rychlých pokusů
            self._waiting[msg["id"]] = Waiting(
                msg["contact_key"], now + (msg["expires_at"] - utcnow()).total_seconds(), now - rules.HEARD_REST,
                None if left is None else now + left)
        if self._waiting:
            logger.info("Doručování: %d zpráv čeká na příjemce", len(self._waiting))

    async def _due(self) -> None:
        """Odložené zprávy, na které přišel čas."""
        now = time.monotonic()
        for msg_id, w in sorted(self._waiting.items()):
            if self._waiting.get(msg_id) is not w:
                continue  # mezitím potvrzená nebo zastavená
            if w.until <= now:
                del self._waiting[msg_id]
                msg = await self.repo.get_message(msg_id)
                self._forget(msg_id)
                if msg is not None and msg["status"] == "sent" and msg["delivery"] != "probable":
                    logger.info("DM %d se nepodařilo doručit včas", msg_id)
                    await self._message_failed(msg_id, UNCONFIRMED)
            elif w.next is not None and w.next <= now and w.key not in self._active and self.manager.connected.is_set():
                del self._waiting[msg_id]
                self._active[w.key] = msg_id
                self._rounds[msg_id] = rules.Round(1, rules.LATER_TRIES)
                await self._retry(msg_id)

    def _idle(self) -> float:
        """Kdy se má fronta nejpozději probudit."""
        if not self.manager.connected.is_set():
            return EXPIRY_CHECK_INTERVAL
        nexts = [w.next for w in self._waiting.values() if w.next is not None and w.key not in self._active]
        return min([EXPIRY_CHECK_INTERVAL] + [max(0.05, t - time.monotonic()) for t in nexts])

    async def _heard(self, key: Optional[str] = None, name: Optional[str] = None) -> None:
        """Příjemce se ozval, cesta mezi námi teď nejspíš funguje: čekající zpráva půjde hned."""
        mine = [(i, w) for i, w in sorted(self._waiting.items()) if (key and w.key.startswith(key)) or (
            name and self.manager.mc is not None
            and (self.manager.mc.contacts.get(w.key) or {}).get("adv_name") == name)]
        if not mine:
            return
        msg_id, w = mine[0]  # nejstarší; další přijdou na řadu po jejím potvrzení
        msg = await self.repo.get_message(msg_id)
        if msg is None or (msg["attempts"] or 0) >= rules.MAX_TOTAL:
            return
        if msg["delivery"] == "probable" and w.next is None:
            if msg_id in self._verified:
                return
            self._verified.add(msg_id)  # nejspíš došla, stačí jednou zkusit, jestli ji příjemce potvrdí
        now = time.monotonic()
        at = max(now + random.uniform(*rules.HEARD_DELAY), w.last + rules.HEARD_REST)
        if w.next is None or at < w.next:
            w.next = at
            logger.info("DM %d: příjemce se ozval, zkusím to za %.0f s", msg_id, at - now)
            await self._message_status(msg_id, next_try_at=utcnow() + timedelta(seconds=at - now))
            self.wake()

    async def deliver_now(self, msg_id: int) -> bool:
        """Na přání uživatele zkusí nepotvrzenou zprávu doručit hned a dá jí nový čas; False = není co doručovat."""
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["direction"] != "out" or msg["kind"] != "dm" or not msg["contact_key"]:
            return False
        if msg["status"] not in ("sent", "failed") or not self._persistent(msg):
            return False
        if self._active.get(msg["contact_key"]) == msg_id:
            return True  # právě se doručuje
        until = utcnow() + timedelta(hours=self.cfg.dm_persist_hours)
        now = time.monotonic()
        mc = self.manager.mc
        own = ((mc.self_info or {}).get("public_key") or "") if mc is not None else ""
        if own:
            for code in rules.ack_codes(msg["sender_ts"], msg["text"], own):
                self._ack_map.setdefault(code, (msg_id, None))
        self._later_done.pop(msg_id, None)
        self._waiting[msg_id] = Waiting(msg["contact_key"], now + self.cfg.dm_persist_hours * 3600.0, now, now)
        await self._message_status(msg_id, status="sent", error=None, expires_at=until, next_try_at=utcnow(),
                                   delivery=msg["delivery"] or "waiting")
        self.wake()
        return True

    def _forget(self, msg_id: int) -> None:
        for state in (self._waiting, self._times, self._rounds, self._later_done, self._tried):
            state.pop(msg_id, None)
        self._verified.discard(msg_id)

    async def give_up(self, msg_id: int) -> bool:
        """Uživatel už zprávu doručovat nechce."""
        msg = await self.repo.get_message(msg_id)
        if msg is None or msg["direction"] != "out" or msg["kind"] != "dm" or msg["status"] not in ("pending", "sent"):
            return False
        self._forget(msg_id)
        timer = self._ack_timers.pop(msg_id, None)
        if timer:
            timer.cancel()
        await self._message_failed(msg_id, "zrušeno před odesláním" if msg["status"] == "pending"
                                   else UNCONFIRMED + ", další pokusy jste zastavili")
        await self._release(msg["contact_key"], msg_id)
        return True

    async def _on_event(self, event) -> None:
        if event.type == EventType.RX_LOG_DATA:
            await self._on_rx_log(event.payload or {})
            return
        p = event.payload if isinstance(event.payload, dict) else {}
        if event.type in (EventType.ADVERTISEMENT, EventType.NEW_CONTACT):
            await self._heard(key=p.get("public_key"))
        elif event.type == EventType.CONTACT_MSG_RECV:
            await self._heard(key=(p.get("pubkey_prefix") or "").lower() or None)
        elif event.type == EventType.CHANNEL_MSG_RECV:
            name, colon, _ = str(p.get("text") or "").partition(": ")
            if colon:
                await self._heard(name=name)
        if event.type != EventType.ACK:
            return
        code = (event.payload or {}).get("code")
        if not code:
            return
        msg_id, path_id = self._ack_map.pop(code, (None, None))
        if path_id is not None:
            await self.repo.path_result(path_id, True, utcnow())
        msg = await self.repo.get_message(msg_id) if msg_id else await self.repo.find_message_by_ack(code)
        if msg is None or msg["status"] == "acked":
            return
        timer = self._ack_timers.pop(msg["id"], None)
        if timer:
            timer.cancel()
        self._tried.pop(msg["id"], None)
        self._last_path.pop(msg["id"], None)
        # Pozdní ACK potvrdí i zprávu, která už byla vzdána.
        self._forget(msg["id"])
        await self._message_status(msg["id"], status="acked", error=None, delivery=None, next_try_at=None)
        logger.info("DM %d potvrzena", msg["id"])
        await self._release(msg["contact_key"], msg["id"])
        # Spojení funguje: hned za ní zkusit i starší zprávu témuž kontaktu, která čeká.
        for _, w in sorted(self._waiting.items()):
            if w.key == msg["contact_key"]:
                w.next = time.monotonic() + 1.0
                self.wake()
                break

    # ------------------------------------------------- opakování repeatery

    def _expire_repeat_watch(self) -> None:
        now = time.monotonic()
        for key in [k for k, (_, until, _) in self._repeat_watch.items() if until < now]:
            del self._repeat_watch[key]

    async def _on_rx_log(self, log: dict) -> None:
        """Companion zachytil paket; je to opakování naší zprávy, nebo advert někoho, na koho zpráva čeká?"""
        self._rx_seen = time.monotonic()
        packet = log.get("pkt_payload")
        if isinstance(packet, (bytes, bytearray)):
            if log.get("payload_type") == 2 and len(packet) > 2:
                await self._dm_echo(log, bytes(packet))
            elif log.get("payload_type") == 4 and len(packet) >= 100:
                await self._heard(key=bytes(packet[:32]).hex())
        if not self._repeat_watch or log.get("msg_hash") is None:
            return
        entry = self._repeat_watch.get(log["msg_hash"])
        if entry is None:
            return
        msg_id, until, repeaters = entry
        if time.monotonic() > until:
            del self._repeat_watch[log["msg_hash"]]
            return
        path = log.get("path") or ""
        if isinstance(path, (bytes, bytearray)):
            path = path.hex()
        size = int(log.get("path_hash_size") or 1) * 2
        if not path or log.get("path_len", 0) <= 0:
            return  # bez trasy to není opakování repeaterem
        last_hop = path[-size:]
        if last_hop not in repeaters:
            repeaters.append(last_hop)
        msg = await self.repo.get_message(msg_id)
        if msg is None:
            return
        await self.repo.update_message(
            msg_id, heard_repeats=(msg["heard_repeats"] or 0) + 1, heard_by=",".join(repeaters)[:255]
        )
        await self._publish_status(msg_id)

    async def _dm_echo(self, log: dict, packet: bytes) -> None:
        """Ozvěna soukromé zprávy: paket s naším otiskem jako odesílatelem a otiskem příjemce, krátce po odeslání."""
        mc = self.manager.mc
        own = ((mc.self_info or {}).get("public_key") or "")[:2].lower() if mc is not None else ""
        if packet[1:2].hex() != own:
            return
        for msg_id, sent in self._sent.items():
            if sent.key[:2] != packet[:1].hex() or time.monotonic() - sent.at > sent.full + rules.JITTER:
                continue
            flood, hops = log.get("route_type") in (0, 1), log.get("path_len") or 0
            if flood and hops <= 0:
                return
            sent.echo = True
            path = log.get("path") or ""
            path = path.hex() if isinstance(path, (bytes, bytearray)) else path
            # Po trase se repeatery z hlavičky cestou odmazávají, kdo paket zopakoval, se tam nepozná.
            hop = path[-int(log.get("path_hash_size") or 1) * 2:] if flood else None
            if packet in sent.packets and (hop is None or hop in sent.by):
                return
            sent.packets.add(packet)
            if hop and hop not in sent.by:
                sent.by.append(hop)
            msg = await self.repo.get_message(msg_id)
            if msg is not None:
                await self.repo.update_message(msg_id, heard_repeats=(msg["heard_repeats"] or 0) + 1,
                                               heard_by=",".join(sent.by)[:255] or msg["heard_by"])
                await self._publish_status(msg_id)
            return

    # ------------------------------------------------------ stavy zpráv

    async def _message_status(self, msg_id: int, **values) -> None:
        await self.repo.update_message(msg_id, **values)
        await self._publish_status(msg_id)

    async def _publish_status(self, msg_id: int) -> None:
        msg = await self.repo.get_message(msg_id)
        if msg:
            await self._publish("message.status", {
                "id": msg_id,
                "status": msg["status"],
                "attempts": msg["attempts"],
                "expected_ack": msg["expected_ack"],
                "error": msg["error"],
                "heard_repeats": msg.get("heard_repeats") or 0,
                "heard_by": await serialize.heard_by(msg, self.hops),
                "delivery": msg["delivery"] if msg["status"] == "sent" else None,
                "next_try_at": serialize.to_jsonable(msg["next_try_at"]) if msg["status"] == "sent" else None,
            })

    async def _message_failed(self, msg_id: int, error: str, **values) -> None:
        await self._message_status(msg_id, status="failed", error=error, delivery=None, next_try_at=None, **values)

    async def _expire(self) -> None:
        for msg_id in await self.repo.expire_pending_messages(utcnow()):
            msg = await self.repo.get_message(msg_id)
            if msg:
                await self._publish("message.status", {
                    "id": msg_id, "status": "failed", "attempts": msg["attempts"],
                    "expected_ack": None, "error": msg["error"],
                })

    async def _publish(self, type_: str, data: Any) -> None:
        if self.bus is not None:
            await self.bus.publish(type_, data)
