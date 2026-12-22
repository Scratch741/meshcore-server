"""Správa companionu: kontakty a kanály.

Na rozdíl od zpráv se tyto příkazy provádějí hned (pod zámkem spojení)
a API vrací výsledek přímo. Do tabulky commands se zapisují pro historii.
Když companion není připojený, akce vyhodí CompanionUnavailable (API → 503).
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import TYPE_CHECKING, Any, Optional

from meshcore import BinaryReqType, EventType

from .. import serialize
from ..db.repo import Repository
from ..db.types import utcnow
from .manager import CompanionUnavailable, is_timeout
from .scope import ScopeError, with_scope

if TYPE_CHECKING:
    from ..events import EventBus
    from ..hops import HopResolver
    from .manager import CompanionManager

logger = logging.getLogger("meshcore_server.actions")


LOGIN_MIN_TIMEOUT = 8.0     # s
LOGIN_MAX_TIMEOUT = 60.0    # s
RELOGIN_DELAY = 3.0         # s mezi automatickými přihlášeními po reconnectu
LOGIN_TYPES = (2, 3)        # repeater, room server
TELEMETRY_TYPES = (1, 2, 3, 4)  # telemetrie: i klienti a senzory
REMOTE_MIN_TIMEOUT = 8.0    # s, odpověď vzdáleného uzlu
REMOTE_MAX_TIMEOUT = 90.0   # s
PATH_MAX_TIMEOUT = 30.0     # s, odpověď na zjištění cesty (flood tam i zpět)
TRACE_MAX_TIMEOUT = 45.0    # s, návrat trace paketu
PING_MIN_TIMEOUT = 5.0      # s, návrat trace po zadané trase (opakovaný ping nemá čekat zbytečně dlouho)
PING_MAX_TIMEOUT = 30.0     # s
RELAYED_MIN_TIMEOUT = 20.0  # s, odpověď přes repeatery (odhad companionu bývá těsný)
RELAYED_SETTLE = 2.0        # s klidu po odpovědi přes repeatery, než jim pošleme další paket


class ActionError(Exception):
    """Companion akci odmítl nebo ji nelze provést."""


def _check(res, what: str) -> None:
    if is_timeout(res):
        raise CompanionUnavailable(f"{what}: companion neodpověděl")
    if res.type == EventType.ERROR:
        payload = res.payload or {}
        reason = payload.get("code_string") or payload.get("reason") or payload.get("error_code")
        raise ActionError(f"{what} selhalo: {reason}")


class DeviceActions:
    def __init__(
        self,
        repo: Repository,
        manager: "CompanionManager",
        bus: Optional["EventBus"] = None,
        hops: Optional["HopResolver"] = None,
    ) -> None:
        self.repo = repo
        self.manager = manager
        self.bus = bus
        self.hops = hops

    # ----------------------------------------------------------- pomocné

    async def _publish(self, type_: str, data: Any) -> None:
        if self.bus is not None:
            await self.bus.publish(type_, data)

    async def _publish_contact(self, key: str) -> None:
        if self.hops is not None:
            self.hops.invalidate()
        row = await self.repo.get_contact(key)
        if row:
            await self._publish("contact.updated", serialize.contact(row))

    async def _publish_channels(self) -> None:
        await self._publish("channels.updated", [serialize.channel(r) for r in await self.repo.list_channels()])

    async def _run(self, type_: str, payload: dict, token_id: Optional[int], coro):
        """Provede akci a zapíše ji do historie příkazů."""
        try:
            result = await coro
        except ActionError as exc:
            await self.repo.record_command(type_, payload, "failed", str(exc), token_id)
            raise
        await self.repo.record_command(type_, payload, "done", None, token_id)
        return result

    # ---------------------------------------------------------- kontakty

    async def ensure_on_device(self, key: str, token_id: Optional[int] = None) -> None:
        """Zajistí, že kontakt je v companionu (přidá ho, případně uvolní místo)."""
        mc = self.manager.mc
        if mc is not None and key in mc.contacts:
            return
        await self.add_to_device(key, token_id)

    async def add_to_device(self, key: str, token_id: Optional[int] = None) -> dict:
        return await self._run("contact_add", {"public_key": key}, token_id, self._add_to_device(key))

    async def _add_to_device(self, key: str) -> dict:
        row = await self.repo.get_contact(key)
        if row is None:
            raise ActionError("kontakt v databázi neexistuje")
        mc = self.manager.mc
        if mc is not None and key in mc.contacts:
            return serialize.contact(row)

        await self._make_room(exclude=key)

        # Kontakt přidáme s flood trasou; přímou trasu si companion najde sám.
        contact = {
            "public_key": key,
            "type": row.get("type") or 1,
            "flags": row.get("flags") or 0,
            "out_path": "",
            "out_path_len": -1,
            "out_path_hash_mode": 0,
            "adv_name": (row.get("name") or "")[:31],
            "last_advert": int(row["last_advert_at"].timestamp()) if row.get("last_advert_at") else 0,
            "adv_lat": row.get("lat") or 0.0,
            "adv_lon": row.get("lon") or 0.0,
        }

        async def do(mc):
            res = await mc.commands.add_contact(contact)
            _check(res, "přidání kontaktu")
            # Načíst kontakt zpět, ať knihovna i DB mají to, co companion opravdu uložil.
            res = await mc.commands.get_contact_by_key(bytes.fromhex(key))
            if res.type == EventType.NEXT_CONTACT and isinstance(res.payload, dict):
                mc.contacts[key] = res.payload
                return res.payload
            mc.contacts[key] = contact
            return contact

        stored = await self.manager.call(do)
        await self.repo.upsert_contacts([stored], on_device=True)
        logger.info("Kontakt %s přidán do companionu", row.get("name") or key[:12])
        await self._publish_contact(key)
        return serialize.contact(await self.repo.get_contact(key))

    async def _make_room(self, exclude: Optional[str] = None) -> None:
        device = await self.repo.get_device()
        limit = (device or {}).get("max_contacts")
        if not limit:
            return
        while await self.repo.count_on_device() >= limit:
            victim = await self.repo.eviction_candidate(exclude=exclude)
            if victim is None:
                raise ActionError("companion je plný a všechny kontakty v něm jsou oblíbené")
            logger.info(
                "Companion je plný (%d), odebírám nejdéle neaktivní kontakt %s",
                limit, victim.get("name") or victim["public_key"][:12],
            )
            await self._remove_from_device(victim["public_key"])

    async def remove_from_device(self, key: str, token_id: Optional[int] = None) -> dict:
        return await self._run("contact_remove", {"public_key": key}, token_id, self._remove_from_device(key))

    async def _remove_from_device(self, key: str) -> dict:
        async def do(mc):
            res = await mc.commands.remove_contact(key)
            # Kontakt, který v companionu není, firmware hlásí jako chybu – to nevadí.
            if res.type == EventType.ERROR and (res.payload or {}).get("error_code") == 2:
                return
            _check(res, "odebrání kontaktu")

        await self.manager.call(do)
        mc = self.manager.mc
        if mc is not None:
            mc.contacts.pop(key, None)
        await self.repo.update_contact_fields(key, on_device=False)
        await self._publish_contact(key)
        row = await self.repo.get_contact(key)
        return serialize.contact(row) if row else {"public_key": key}

    async def delete_contact(self, key: str, token_id: Optional[int] = None) -> None:
        async def go():
            row = await self.repo.get_contact(key)
            if row and row["on_device"]:
                await self._remove_from_device(key)
            await self.repo.delete_contact(key)
            if self.hops is not None:
                self.hops.invalidate()
            await self._publish("contact.deleted", {"public_key": key})

        await self._run("contact_delete", {"public_key": key}, token_id, go())

    async def reset_path(self, key: str, token_id: Optional[int] = None) -> dict:
        async def go():
            async def do(mc):
                if key not in mc.contacts:
                    raise ActionError("kontakt není v companionu")
                _check(await mc.commands.reset_path(key), "reset trasy")

            await self.manager.call(do)
            await self.repo.update_contact_fields(key, out_path=None, out_path_len=-1)
            await self.repo.delete_paths([r["id"] for r in await self.repo.list_paths(key)])  # i zapamatované
            await self._publish_contact(key)
            return serialize.contact(await self.repo.get_contact(key))

        return await self._run("contact_reset_path", {"public_key": key}, token_id, go())

    async def set_region(self, key: str, region: Optional[str]) -> dict:
        """Region pro odesílání kontaktu (DM, room server, správa uzlu). Ukládá se jen na serveru."""
        await self.repo.set_contact_region(key, region)
        await self._publish_contact(key)
        return serialize.contact(await self.repo.get_contact(key))

    async def set_favorite(self, key: str, favorite: bool) -> dict:
        await self.repo.update_contact_fields(key, favorite=favorite)
        await self._publish_contact(key)
        return serialize.contact(await self.repo.get_contact(key))

    async def set_manual_add(self, manual: bool, token_id: Optional[int] = None) -> None:
        async def go():
            async def do(mc):
                _check(await mc.commands.set_manual_add_contacts(manual), "nastavení přidávání kontaktů")

            await self.manager.call(do)
            await self.repo.save_device_config({"manual_add_contacts": manual})

        await self._run("set_manual_add", {"manual_add_contacts": manual}, token_id, go())

    async def device_stats(self) -> dict:
        """Živá statistika companionu (baterie, šum, RSSI/SNR, vysílání a pakety) pod stejnými názvy jako u sledovaných uzlů."""
        async def do(mc):
            out: dict = {}
            core = await mc.commands.get_stats_core(); _check(core, "statistika")
            radio = await mc.commands.get_stats_radio(); _check(radio, "statistika")
            pk = await mc.commands.get_stats_packets(); _check(pk, "statistika")
            c, r, p = core.payload or {}, radio.payload or {}, pk.payload or {}
            for k, v in (("bat", c.get("battery_mv")), ("uptime", c.get("uptime_secs")), ("errors", c.get("errors")), ("tx_queue_len", c.get("queue_len")),
                         ("noise_floor", r.get("noise_floor")), ("last_rssi", r.get("last_rssi")), ("last_snr", r.get("last_snr")),
                         ("airtime", r.get("tx_air_secs")), ("rx_airtime", r.get("rx_air_secs")), ("nb_recv", p.get("recv")), ("nb_sent", p.get("sent")),
                         ("sent_flood", p.get("flood_tx")), ("sent_direct", p.get("direct_tx")), ("recv_flood", p.get("flood_rx")), ("recv_direct", p.get("direct_rx"))):
                if v is not None:
                    out[k] = v
            return out

        return await self.manager.call(do)

    async def read_overwrite_oldest(self) -> Optional[bool]:
        """Zjistí z companionu, jestli při plné paměti přepisuje nejstarší neoblíbený kontakt (bit 0 autoadd_config).

        Výsledek si pamatuje v device_config; když companion není připojený, vrátí None.
        """
        async def do(mc):
            res = await mc.commands.get_autoadd_config()
            _check(res, "čtení automatického přidávání")
            return bool((res.payload or {}).get("config", 0) & 1)

        try:
            on = await self.manager.call(do)
        except (ActionError, CompanionUnavailable):
            return None
        await self.repo.save_device_config({"overwrite_oldest": on})
        return on

    async def set_overwrite_oldest(self, on: bool, token_id: Optional[int] = None) -> None:
        """Zapne nebo vypne přepisování nejstaršího neoblíbeného kontaktu při plné paměti companionu.

        Ostatní příznaky automatického přidávání i limit skoků zůstanou, jak byly.
        """
        async def go():
            async def do(mc):
                res = await mc.commands.get_autoadd_config()
                _check(res, "čtení automatického přidávání")
                cfg = (res.payload or {}).get("config", 0)
                flag = (cfg | 1) if on else (cfg & ~1)
                _check(await mc.commands.set_autoadd_config(flag, (res.payload or {}).get("max_hops")),
                       "nastavení přepisování kontaktů")

            await self.manager.call(do)
            await self.repo.save_device_config({"overwrite_oldest": on})

        await self._run("set_overwrite_oldest", {"overwrite_oldest": on}, token_id, go())

    # ------------------------------------------------------------ kanály

    async def set_channel(
        self, idx: int, name: str, secret: Optional[str], region: Optional[str], token_id: Optional[int] = None
    ) -> dict:
        payload = {"idx": idx, "name": name, "region": region, "secret_given": secret is not None}
        return await self._run("channel_set", payload, token_id, self._set_channel(idx, name, secret, region))

    async def _set_channel(self, idx: int, name: str, secret: Optional[str], region: Optional[str]) -> dict:
        device = await self.repo.get_device()
        max_channels = (device or {}).get("max_channels") or 8
        if not 0 <= idx < max_channels:
            raise ActionError(f"číslo kanálu musí být 0–{max_channels - 1}")
        secret_bytes = bytes.fromhex(secret) if secret else None

        async def do(mc):
            _check(await mc.commands.set_channel(idx, name, secret_bytes), "nastavení kanálu")
            res = await mc.commands.get_channel(idx)
            _check(res, "načtení kanálu")
            return res.payload

        info = await self.manager.call(do)
        stored_secret = info.get("channel_secret")
        stored_secret = stored_secret.hex() if isinstance(stored_secret, (bytes, bytearray)) else stored_secret
        await self.repo.save_channel(idx, info.get("channel_name") or name, stored_secret)
        await self.repo.set_channel_region(idx, region)
        await self._publish_channels()
        return serialize.channel(await self.repo.get_channel(idx))

    async def delete_channel(self, idx: int, token_id: Optional[int] = None) -> None:
        async def go():
            async def do(mc):
                _check(await mc.commands.set_channel(idx, "", bytes(16)), "smazání kanálu")

            await self.manager.call(do)
            await self.repo.delete_channel(idx)
            await self._publish_channels()

        await self._run("channel_delete", {"idx": idx}, token_id, go())

    # -------------------------------------------------------------- node

    async def send_advert(self, flood: bool, token_id: Optional[int] = None) -> None:
        async def go():
            async def do(mc):
                _check(await mc.commands.send_advert(flood=flood), "odeslání advertu")

            await self.manager.call(do)
            logger.info("Advert odeslán (%s)", "flood" if flood else "zero-hop")

        await self._run("advert", {"flood": flood}, token_id, go())

    async def update_device(self, changes: dict, token_id: Optional[int] = None) -> dict:
        """changes: name, lat+lon, tx_power, radio {freq, bw, sf, cr}, default_region (None = zrušit)."""
        return await self._run("device_update", changes, token_id, self._update_device(changes))

    async def _update_device(self, changes: dict) -> dict:
        async def do(mc):
            if "name" in changes:
                _check(await mc.commands.set_name(changes["name"]), "změna jména")
            if "lat" in changes:
                _check(await mc.commands.set_coords(changes["lat"], changes["lon"]), "změna polohy")
            if "tx_power" in changes:
                _check(await mc.commands.set_tx_power(changes["tx_power"]), "změna výkonu")
            if "radio" in changes:
                r = changes["radio"]
                _check(await mc.commands.set_radio(r["freq"], r["bw"], r["sf"], r["cr"]), "změna parametrů rádia")
            if "default_region" in changes:
                # Knihovna u None padá; prázdný řetězec výchozí region zruší.
                region = changes["default_region"] or ""
                _check(await mc.commands.set_default_flood_scope(region), "změna výchozího regionu")
            # Načíst aktuální stav (SELF_INFO) zpět z companionu.
            res = await mc.commands.send_appstart()
            _check(res, "načtení stavu nodu")
            return dict(res.payload)

        info = await self.manager.call(do)
        status = self.manager.status
        status.self_info = info
        if "default_region" in changes:
            status.default_scope = changes["default_region"] or None
        await self.repo.save_device({**(await self._device_values()), "name": info.get("name")})
        config = {k: v for k, v in info.items() if k not in ("public_key", "name", "adv_type")}
        config["default_flood_scope"] = status.default_scope
        await self.repo.save_device_config(config)
        logger.info("Nastavení nodu změněno: %s", ", ".join(changes))
        device = serialize.device(await self.repo.get_device(), await self.repo.get_device_config())
        await self._publish("device.updated", device)
        return device

    async def _device_values(self) -> dict:
        row = await self.repo.get_device() or {}
        return {k: v for k, v in row.items() if k not in ("id", "first_seen_at", "updated_at", "last_connected_at")}

    # ------------------------------------------------- cesta, trace, vizitka

    async def _contact_on_device(self, key: str) -> dict:
        row = await self.repo.get_contact(key)
        if row is None:
            raise ActionError("kontakt v databázi neexistuje")
        await self.ensure_on_device(key)
        mc = self.manager.mc
        if mc is None or key not in mc.contacts:
            raise ActionError("kontakt není v companionu")
        return row

    async def _refresh_contact(self, key: str) -> None:
        """Načte kontakt z companionu (trasa se mohla změnit) a uloží ho."""
        async def do(mc):
            res = await mc.commands.get_contact_by_key(bytes.fromhex(key))
            if res.type == EventType.NEXT_CONTACT and isinstance(res.payload, dict):
                mc.contacts[key] = res.payload
                return res.payload
            return None

        stored = await self.manager.call(do)
        if stored:
            await self.repo.upsert_contacts([stored], on_device=True)
        await self._publish_contact(key)

    async def _discover(self, key: str, row: dict) -> dict:
        """Zjištění cesty (path discovery): flood požadavek, odpověď nese cestu tam i zpět."""
        prefix = key[:12]
        waiter = asyncio.create_task(self.manager.wait_for(
            (EventType.PATH_RESPONSE,), lambda e: (e.payload or {}).get("pubkey_pre") == prefix, PATH_MAX_TIMEOUT,
        ))
        await asyncio.sleep(0)  # čekání zaregistrovat dřív, než odpověď dorazí
        started = time.monotonic()

        async def do(mc):
            try:
                return await with_scope(mc, row.get("region"), lambda: mc.commands._send_path_discovery_raw(key))
            except ScopeError as exc:
                raise ActionError(str(exc)) from exc

        try:
            _check(await self.manager.call(do), "zjištění cesty")
        except BaseException:
            waiter.cancel()
            raise
        event = await waiter
        if event is None:
            raise ActionError(f"uzel {row.get('name') or prefix} na zjištění cesty neodpověděl do {PATH_MAX_TIMEOUT:.0f} s")
        p = event.payload or {}
        await self._refresh_contact(key)
        return {
            "public_key": key,
            "elapsed": round(time.monotonic() - started, 2),
            "out_path_len": p.get("out_path_len"),
            "out_path": p.get("out_path"),
            "out_path_hash_len": p.get("out_path_hash_len", 1),
            "in_path_len": p.get("in_path_len"),
            "in_path": p.get("in_path"),
        }

    async def path_discover(self, key: str, token_id: Optional[int] = None) -> dict:
        async def go():
            row = await self._contact_on_device(key)
            async with self._node_lock(key):
                result = await self._discover(key, row)
            result["contact"] = serialize.contact(await self.repo.get_contact(key))
            return result

        return await self._run("path_discover", {"public_key": key}, token_id, go())

    async def trace(self, key: str, token_id: Optional[int] = None) -> dict:
        """Trace k uzlu a zpět po známé cestě (bez ní nejdřív zjistí cestu). Vrací SNR na každém skoku.

        Cesta se skládá z 1bajtových otisků: trasa tam + cíl + trasa zpět (jako integrace HA),
        delší otisky v sítích spolehlivě nedojdou.
        """
        async def go():
            row = await self._contact_on_device(key)
            async with self._node_lock(key):
                contact = self.manager.mc.contacts.get(key) or {}
                opl = contact.get("out_path_len", -1)
                path_hex = contact.get("out_path") or ""
                width = (int(contact.get("out_path_hash_mode") or 0) + 1) * 2
                discovered = None
                if opl is None or opl < 0:
                    discovered = await self._discover(key, row)
                    opl = discovered.get("out_path_len") or 0
                    path_hex = discovered.get("out_path") or ""
                    width = int(discovered.get("out_path_hash_len") or 1) * 2
                hops = [path_hex[i * width:i * width + 2] for i in range(opl) if len(path_hex) >= i * width + 2]
                full = "".join(hops) + key[:2] + "".join(reversed(hops))
                tag = random.randint(1, 0xFFFFFFFF)
                waiter = asyncio.create_task(self.manager.wait_for(
                    (EventType.TRACE_DATA,), lambda e: (e.payload or {}).get("tag") == tag, TRACE_MAX_TIMEOUT,
                ))
                await asyncio.sleep(0)
                started = time.monotonic()
                try:
                    _check(await self.manager.call(
                        lambda mc: mc.commands.send_trace(0, tag, 0, bytes.fromhex(full))), "odeslání trace")
                except BaseException:
                    waiter.cancel()
                    raise
                event = await waiter
                rtt = int((time.monotonic() - started) * 1000)
            if event is None:
                raise ActionError(f"uzel {row.get('name') or key[:12]} na trace neodpověděl do {TRACE_MAX_TIMEOUT:.0f} s")
            p = event.payload or {}
            nodes = list(p.get("path") or [])  # [{hash, snr}…, {snr} = náš příjem]; jména podle 1B otisku dohledá klient
            return {
                "public_key": key,
                "hops": p.get("path_len", len(hops) * 2 + 1),
                "path": nodes,
                "round_trip_ms": rtt,
                "final_snr": nodes[-1].get("snr") if nodes and isinstance(nodes[-1], dict) else None,
                "discovered": discovered is not None,
            }

        return await self._run("trace", {"public_key": key}, token_id, go())

    async def trace_path(self, path: list[str], hash_bytes: int = 2, token_id: Optional[int] = None) -> dict:
        """Trace po ručně zadané trase (klíče repeaterů nebo jejich začátky) a po stejné zpět.

        Uzly nemusí být v companionu ani v databázi. Nenávrat paketu není chyba, ale výsledek měření
        (received = False) – klient z opakovaných pokusů počítá úspěšnost.
        """
        async def go():
            width = hash_bytes * 2
            hops = [p.lower()[:width] for p in path]
            full = "".join(hops + hops[-2::-1])
            tag = random.randint(1, 0xFFFFFFFF)
            waiter = asyncio.create_task(self.manager.wait_for(
                (EventType.TRACE_DATA,), lambda e: (e.payload or {}).get("tag") == tag, PING_MAX_TIMEOUT + 15,
            ))
            await asyncio.sleep(0)  # čekání zaregistrovat dřív, než se paket vrátí
            started = time.monotonic()
            try:
                # flags: velikost otisku 1 << flags (1 nebo 2 bajty)
                async def send(mc):
                    nonlocal started
                    started = time.monotonic()  # od odeslání, ne od potvrzení – to může po WiFi dorazit až po odpovědi
                    return await mc.commands.send_trace(0, tag, hash_bytes - 1, bytes.fromhex(full))

                sent = await self.manager.call(send)
                _check(sent, "odeslání trace")
                timeout = (sent.payload or {}).get("suggested_timeout", 0) / 800
                timeout = min(max(timeout, PING_MIN_TIMEOUT), PING_MAX_TIMEOUT)
                done, _ = await asyncio.wait({waiter}, timeout=timeout)
            finally:
                if not waiter.done():
                    waiter.cancel()
            event = waiter.result() if done else None
            rtt = int((time.monotonic() - started) * 1000)
            nodes = list((event.payload or {}).get("path") or []) if event is not None else []
            return {
                "received": event is not None,
                "hops": len(hops) * 2 - 1,
                "path": nodes,  # [{hash, snr}…, {snr} = náš příjem]
                "round_trip_ms": rtt if event is not None else None,
                "timeout": round(timeout, 1),
            }

        return await self._run("trace_path", {"path": path, "hash_bytes": hash_bytes}, token_id, go())

    async def import_contact(self, card_hex: str, token_id: Optional[int] = None) -> dict:
        """Import vizitky kontaktu (export z aplikace MeshCore – advert jako hex)."""
        async def go():
            try:
                data = bytes.fromhex(card_hex)
            except ValueError as exc:
                raise ActionError("vizitka musí být hex řetězec") from exc
            if len(data) < 50:
                raise ActionError("vizitka je příliš krátká")
            await self._make_room()

            async def do(mc):
                _check(await mc.commands.import_contact(data), "import vizitky")

            await self.manager.call(do)
            before = {r["public_key"] for r in await self.repo.list_contacts(on_device=True)}
            await self.manager.resync()
            new = [serialize.contact(r) for r in await self.repo.list_contacts(on_device=True)
                   if r["public_key"] not in before]
            logger.info("Vizitka importována%s", f": {new[0]['name']}" if new else "")
            return {"imported": new}

        return await self._run("contact_import", {"length": len(card_hex) // 2}, token_id, go())

    async def resync(self, token_id: Optional[int] = None) -> None:
        await self._run("sync", {}, token_id, self.manager.resync())

    async def reboot(self, token_id: Optional[int] = None) -> None:
        async def go():
            async def do(mc):
                await mc.commands.reboot()  # companion neodpovídá, rovnou se restartuje

            await self.manager.call(do)
            logger.warning("Companion se restartuje na žádost API")

        await self._run("reboot", {}, token_id, go())

    # ------------------------------------------- přihlášení k room serveru / repeateru

    def _path_len(self, key: str, sent=None) -> int:
        """Počet repeaterů na trase, po které odešel požadavek; -1 = flood (trasa neznámá)."""
        if sent is not None and (sent.payload or {}).get("type") == 1:
            return -1
        mc = self.manager.mc
        length = ((mc.contacts.get(key) if mc is not None else None) or {}).get("out_path_len")
        return -1 if length is None else length

    def _reply_timeout(self, key: str, sent, low: float, high: float) -> float:
        timeout = (sent.payload or {}).get("suggested_timeout", 0) / 800
        if self._path_len(key, sent) != 0:
            low = max(low, RELAYED_MIN_TIMEOUT)
        return min(max(timeout, low), high)

    async def _prepare_retry(self, key: str, name: str, sent) -> None:
        """Před druhým pokusem zapomene trasu, po které se uzel neozval – ten pak jde floodem.

        Uložená trasa může být zastaralá (uzel se přesunul, vypadl repeater po cestě) a companion
        ji sám nezahodí. Z odpovědi na flood se naučí novou.
        """
        if self._path_len(key, sent) < 0:
            logger.info("Uzel %s neodpověděl, zkouším znovu floodem", name)
            return

        async def do(mc):
            _check(await mc.commands.reset_path(key), "reset trasy")

        await self.manager.call(do)
        await self.repo.update_contact_fields(key, out_path=None, out_path_len=-1)
        await self._publish_contact(key)
        logger.info("Uzel %s po uložené trase neodpověděl, zkouším znovu floodem", name)

    async def settle(self, key: str) -> None:
        """U uzlu za repeaterem chvíli počká, ať se další paket nesrazí s dozvukem předchozího."""
        if self._path_len(key) != 0:
            await asyncio.sleep(RELAYED_SETTLE)

    async def login(self, key: str, password: str, remember: bool = False, token_id: Optional[int] = None) -> dict:
        payload = {"public_key": key, "remember": remember}  # heslo do historie příkazů nepatří
        return await self._run("login", payload, token_id, self._login(key, password, remember))

    async def _login(self, key: str, password: str, remember: bool) -> dict:
        row = await self.repo.get_contact(key)
        if row is None:
            raise ActionError("kontakt v databázi neexistuje")
        if row.get("type") not in LOGIN_TYPES:
            raise ActionError("přihlásit se jde jen k room serveru nebo repeateru")
        # Companion potřebuje kontakt u sebe (kvůli šifrování).
        await self.ensure_on_device(key)

        async def send(mc):
            try:
                res = await with_scope(mc, row.get("region"), lambda: mc.commands._send_login_raw(key, password))
            except ScopeError as exc:
                raise ActionError(str(exc)) from exc
            _check(res, "odeslání přihlášení")
            return res

        prefix = key[:12]
        name = row.get("name") or prefix
        for attempt in range(2):
            sent = await self.manager.call(send)
            # Na odpověď čekáme mimo zámek – mezitím může server dál odesílat a přijímat.
            event = await self.manager.wait_for(
                (EventType.LOGIN_SUCCESS, EventType.LOGIN_FAILED),
                lambda e: (e.payload or {}).get("pubkey_prefix", prefix) == prefix,
                self._reply_timeout(key, sent, LOGIN_MIN_TIMEOUT, LOGIN_MAX_TIMEOUT),
            )
            if event is not None or attempt:
                break
            await self._prepare_retry(key, name, sent)
        if event is None or event.type == EventType.LOGIN_FAILED:
            error = "uzel neodpověděl" if event is None else "nesprávné heslo"
            await self.repo.save_login(key, logged_in=False, last_error=error)
            await self._publish_login(key)
            logger.warning("Přihlášení k %s selhalo: %s", name, error)
            raise ActionError(f"přihlášení selhalo: {error}")

        info = event.payload or {}
        values = {
            "logged_in": True,
            "is_admin": bool(info.get("is_admin")),
            "permissions": info.get("permissions"),
            "last_login_at": utcnow(),
            "last_error": None,
        }
        if remember:
            values.update(password=password, auto_login=True)
        await self.repo.save_login(key, **values)
        logger.info("Přihlášeno k %s%s", name, " (admin)" if values["is_admin"] else "")
        return await self._publish_login(key)

    async def login_quiet(self, key: str, password: str) -> dict:
        """Přihlášení bez zápisu do historie příkazů a bez uložení hesla (sledování uzlů)."""
        return await self._login(key, password, remember=False)

    async def logout(self, key: str, forget: bool = True, token_id: Optional[int] = None) -> dict:
        async def go():
            async def do(mc):
                await mc.commands.send_logout(key)  # i když selže, lokálně se odhlásíme

            try:
                await self.manager.call(do)
            except CompanionUnavailable:
                pass
            values = {"logged_in": False, "last_error": None}
            if forget:
                values.update(password=None, auto_login=False)
            await self.repo.save_login(key, **values)
            return await self._publish_login(key)

        return await self._run("logout", {"public_key": key, "forget": forget}, token_id, go())

    async def login_state(self, key: str) -> dict:
        row = await self.repo.get_login(key)
        return serialize.login(key, row)

    async def _publish_login(self, key: str) -> dict:
        state = await self.login_state(key)
        await self._publish("contact.login", state)
        return state

    async def on_state(self, status) -> None:
        """Po výpadku se přihlášení ruší; po připojení se obnoví ta zapamatovaná."""
        from .manager import ConnectionState

        if status.state == ConnectionState.DISCONNECTED:
            await self.repo.mark_all_logged_out()
        elif status.state == ConnectionState.CONNECTED:
            asyncio.create_task(self._relogin_all())

    async def _relogin_all(self) -> None:
        for entry in await self.repo.list_logins():
            if not entry.get("auto_login") or entry.get("password") is None:
                continue
            if not self.manager.connected.is_set():
                return
            await asyncio.sleep(RELOGIN_DELAY)
            try:
                await self._login(entry["contact_key"], entry["password"], remember=True)
            except (ActionError, CompanionUnavailable) as exc:
                logger.warning("Automatické přihlášení k %s selhalo: %s", entry["contact_key"][:12], exc)
            except Exception:  # noqa: BLE001
                logger.exception("Automatické přihlášení selhalo")

    # ----------------------------------------------- správa vzdálených uzlů

    def _node_lock(self, key: str) -> asyncio.Lock:
        """Na jeden uzel posíláme vždy jen jeden požadavek (odpovědi CLI nemají značku)."""
        locks = self.__dict__.setdefault("_node_locks", {})
        return locks.setdefault(key, asyncio.Lock())

    async def _remote(self, key: str, what: str, send, wait_types, match_fn, types=None,
                      retry: bool = False) -> tuple[Any, float]:
        """Odešle požadavek na uzel (pod zámkem spojení) a počká na odpověď (mimo něj).

        send(mc) vrací MSG_SENT; match_fn(event, sent) rozhodne, zda je událost odpovědí.
        retry: když uzel neodpoví, zkusit to ještě jednou floodem (jen pro dotazy, ne pro příkazy).
        Vrátí (událost, doba v sekundách).
        """
        row = await self.repo.get_contact(key)
        if row is None:
            raise ActionError("kontakt v databázi neexistuje")
        if row.get("type") not in (types or LOGIN_TYPES):
            raise ActionError("správa jde jen u repeateru nebo room serveru")
        await self.ensure_on_device(key)

        async with self._node_lock(key):
            started = asyncio.get_running_loop().time()

            async def do(mc):
                try:
                    res = await with_scope(mc, row.get("region"), lambda: send(mc))
                except ScopeError as exc:
                    raise ActionError(str(exc)) from exc
                _check(res, what)
                return res

            for attempt in range(2 if retry else 1):
                sent = await self.manager.call(do)
                timeout = self._reply_timeout(key, sent, REMOTE_MIN_TIMEOUT, REMOTE_MAX_TIMEOUT)
                event = await self.manager.wait_for(wait_types, lambda e: match_fn(e, sent), timeout)
                if event is not None or attempt or not retry:
                    break
                await self._prepare_retry(key, row.get("name") or key[:12], sent)
            elapsed = round(asyncio.get_running_loop().time() - started, 2)
        if event is None:
            login = await self.repo.get_login(key) or {}
            hint = "" if login.get("logged_in") or row.get("type") not in LOGIN_TYPES \
                else " – nejste přihlášen, zkuste nejdřív login"
            raise ActionError(f"{what}: uzel {row.get('name') or key[:12]} neodpověděl do {timeout:.0f} s{hint}")
        return event, elapsed

    @staticmethod
    def _tag_match(event, sent) -> bool:
        tag = sent.payload.get("expected_ack")
        tag = tag.hex() if isinstance(tag, (bytes, bytearray)) else tag
        return (event.attributes or {}).get("tag") == tag

    async def fetch_status(self, key: str) -> dict:
        """Dotaz na stav repeateru / room serveru (bez zápisu do historie příkazů – i pro sledování uzlů)."""
        event, elapsed = await self._remote(
            key, "dotaz na stav",
            lambda mc: mc.commands.send_binary_req(key, BinaryReqType.STATUS, min_timeout=RELAYED_MIN_TIMEOUT),
            (EventType.STATUS_RESPONSE,), self._tag_match, retry=True,
        )
        data = {k: v for k, v in (event.payload or {}).items() if k != "tag"}
        return {"public_key": key, "elapsed": elapsed, "status": data}

    async def fetch_telemetry(self, key: str) -> dict:
        """Telemetrie uzlu (i klienta nebo senzoru, pokud ji uzel povolí)."""
        event, elapsed = await self._remote(
            key, "dotaz na telemetrii",
            lambda mc: mc.commands.send_binary_req(key, BinaryReqType.TELEMETRY, min_timeout=RELAYED_MIN_TIMEOUT),
            (EventType.TELEMETRY_RESPONSE,), self._tag_match, types=TELEMETRY_TYPES,
        )
        return {"public_key": key, "elapsed": elapsed, "telemetry": _lpp_to_json((event.payload or {}).get("lpp"))}

    async def node_status(self, key: str, token_id: Optional[int] = None) -> dict:
        return await self._run("node_status", {"public_key": key}, token_id, self.fetch_status(key))

    async def node_telemetry(self, key: str, token_id: Optional[int] = None) -> dict:
        return await self._run("node_telemetry", {"public_key": key}, token_id, self.fetch_telemetry(key))

    async def node_neighbours(self, key: str, token_id: Optional[int] = None) -> dict:
        async def go():
            event, elapsed = await self._remote(
                key, "dotaz na sousedy",
                lambda mc: mc.commands.req_neighbours_async(key, count=255, pubkey_prefix_length=4),
                (EventType.NEIGHBOURS_RESPONSE,), self._tag_match,
            )
            p = event.payload or {}
            neighbours = []
            for n in p.get("neighbours", []):
                contact = await self.repo.find_contact_by_prefix(n["pubkey"])
                neighbours.append({**n, "name": (contact or {}).get("name"),
                                   "public_key": (contact or {}).get("public_key")})
            return {
                "public_key": key, "elapsed": elapsed,
                "total": p.get("neighbours_count"), "returned": p.get("results_count"),
                "neighbours": neighbours,
            }

        return await self._run("node_neighbours", {"public_key": key}, token_id, go())

    async def node_acl(self, key: str, token_id: Optional[int] = None) -> dict:
        async def go():
            event, elapsed = await self._remote(
                key, "dotaz na ACL",
                lambda mc: mc.commands.send_binary_req(key, BinaryReqType.ACL, data=b"\0\0"),
                (EventType.ACL_RESPONSE,), self._tag_match,
            )
            entries = []
            for entry in (event.payload or {}).get("acl_data") or []:
                entry = dict(entry) if isinstance(entry, dict) else {"raw": str(entry)}
                key_prefix = entry.get("key")
                if key_prefix:
                    contact = await self.repo.find_contact_by_prefix(key_prefix)
                    entry["name"] = (contact or {}).get("name")
                entries.append(entry)
            return {"public_key": key, "elapsed": elapsed, "acl": entries}

        return await self._run("node_acl", {"public_key": key}, token_id, go())

    async def node_cli(self, key: str, command: str, token_id: Optional[int] = None) -> dict:
        async def go():
            row = await self.repo.get_contact(key) or {}
            prefix = key[:12]
            event, elapsed = await self._remote(
                key, "CLI příkaz",
                lambda mc: mc.commands.send_cmd(key, command, dst_type=row.get("type")),
                (EventType.CONTACT_MSG_RECV,),
                lambda e, sent: (e.payload or {}).get("txt_type") == 1
                and (e.payload or {}).get("pubkey_prefix") == prefix,
            )
            return {"public_key": key, "command": command, "elapsed": elapsed,
                    "reply": (event.payload or {}).get("text", "")}

        return await self._run("node_cli", {"public_key": key, "command": command}, token_id, go())


def _lpp_to_json(lpp) -> Any:
    """Telemetrie (Cayenne LPP) do JSON pomocí kodéru z knihovny meshcore."""
    import json

    if lpp is None:
        return None
    try:
        from meshcore.lpp_json_encoder import lpp_json_encoder  # type: ignore[attr-defined]

        return json.loads(json.dumps(lpp, default=lpp_json_encoder))
    except Exception:  # noqa: BLE001
        try:
            return json.loads(json.dumps(lpp, default=lambda o: getattr(o, "__dict__", str(o))))
        except Exception:  # noqa: BLE001
            return str(lpp)
