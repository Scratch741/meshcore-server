"""Kdo chodí do místnosti (room serveru) – jen z toho, co companion zaslechne, nic se nevysílá.

Přihlášení (ANON_REQ) má v nešifrované části první bajt klíče cíle a celý klíč toho, kdo se hlásí. První bajt má
společný víc uzlů, přihlášení se proto ukládá k bajtu a jistota se odhaduje až při čtení:
  sure   – dotyčný v místnosti psal,
  likely – odpověď na přihlášení vyšla z okolí místnosti (stejný první repeater jako její adverty nebo trasa k ní,
           případně jsme oba slyšeli přímo), nebo žádný jiný známý uzel se stejným bajtem není,
  maybe  – sedí jen první bajt.
Okolí místnosti se ukládá do stejné tabulky jako řádek, kde se místnost „hlásí“ sama k sobě.
Stejná pravidla mají aplikace MeshDesk při přímém spojení.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Iterable, Optional

from ..db.types import utcnow

KEEP = timedelta(days=90)     # jak dlouho si přihlášení pamatovat
SAME_LOGIN = 60.0             # s; opakované pokusy o přihlášení se počítají jako jedno
REPLY_WINDOW = 30.0           # s; do kdy po přihlášení může přijít odpověď
DIRECT = "-"                  # paket jsme slyšeli přímo od odesílatele, bez repeateru
MAX_VIA = 8                   # kolik různých prvních repeaterů si pamatovat
LOGIN_TYPES = (2, 3, 4)       # repeater, místnost, senzor: k těm se dá přihlásit

ADVERT, RESPONSE, ANON_REQ, PATH = 4, 1, 7, 8


def first_hop(log: dict) -> Optional[str]:
    """První repeater za odesílatelem (hex), DIRECT = žádný, None = z paketu to nejde poznat."""
    hops = log.get("path_len") or 0
    flood = log.get("route_type") in (0, 1)
    if hops == 0:
        # U přímé trasy se repeatery cestou odmazávají, prázdná proto nic neznamená. Výjimka je advert bez přeposílání.
        return DIRECT if flood or log.get("payload_type") == ADVERT else None
    path = log.get("path") or ""
    size = int(log.get("path_hash_size") or 1) * 2
    return path[:size].lower() if flood and len(path) >= size else None


def last_hop(path: Optional[str], hops: Optional[int]) -> Optional[str]:
    """Repeater nejblíž místnosti v trase od nás k ní."""
    if hops is None or hops < 0:
        return None
    if hops == 0:
        return DIRECT
    path = path or ""
    size = len(path) // hops
    return path[-size:].lower() if size >= 2 and size % 2 == 0 else None


def near(a: Iterable[str], b: Iterable[str]) -> bool:
    """Společný první repeater; otisky můžou mít různou délku."""
    b = list(b)
    return any(x == y if DIRECT in (x, y) else x.startswith(y) or y.startswith(x) for x in a for y in b)


def certainty(posts: int, reply: Iterable[str], room: Iterable[str], rivals: int) -> str:
    if posts:
        return "sure"
    return "likely" if rivals == 0 or near(reply, room) else "maybe"


def split(via: Optional[str]) -> list[str]:
    return [x for x in (via or "").split(",") if x]


class Visitors:
    def __init__(self, repo) -> None:
        self.repo = repo
        self._packets: dict[bytes, float] = {}               # už zpracované přihlášení (další kopie přes jiné repeatery)
        self._logins: dict[tuple[str, str], float] = {}      # (bajt místnosti, klíč) → kdy
        self._near: dict[tuple[str, str], dict[str, float]] = {}   # co už je uložené a kdy, ať se nezapisuje každý advert

    async def on_packet(self, log: dict, me: str) -> None:
        payload = log.get("pkt_payload")
        kind = log.get("payload_type")
        if kind not in (ADVERT, RESPONSE, ANON_REQ, PATH) or not isinstance(payload, (bytes, bytearray)):
            return
        payload = bytes(payload)
        now = time.monotonic()
        if kind == ANON_REQ and len(payload) >= 35:
            room, who = payload[:1].hex(), payload[1:33].hex()
            self._packets = {k: t for k, t in self._packets.items() if now - t < 600}
            if payload in self._packets or who == me:
                return
            self._packets[payload] = now
            if not await self.repo.room_with_hash(room):
                return
            last = self._logins.get((room, who))
            self._logins = {k: t for k, t in self._logins.items() if now - t < 600}
            self._logins[(room, who)] = now
            await self.repo.save_visit(room, who, utcnow(), new=last is None or now - last >= SAME_LOGIN)
        elif kind in (RESPONSE, PATH) and len(payload) >= 4:
            via = first_hop(log)
            who, room = payload[:1].hex(), payload[1:2].hex()
            hits = [k for k, t in self._logins.items() if k[0] == room and k[1][:2] == who and now - t <= REPLY_WINDOW]
            if via and len(hits) == 1:   # dva lidé se stejným bajtem naráz: nevíme, komu odpověď patří
                await self._via(room, hits[0][1], via)
        elif kind == ADVERT and len(payload) >= 100:
            via = first_hop(log)
            key = payload[:32].hex()
            if via and self._stale(key[:2], key, via):
                contact = await self.repo.get_contact(key)
                if contact and contact["type"] == 3:
                    await self._via(key[:2], key, via)

    def _stale(self, room: str, who: str, via: str) -> bool:
        """Není uložené, nebo je starší než den (záznam se musí občas obnovit, jinak by ho smazal úklid)."""
        at = self._near.get((room, who), {}).get(via)
        return at is None or time.monotonic() - at > 86400

    async def _via(self, room: str, who: str, via: str) -> None:
        if not self._stale(room, who, via):
            return
        if len(self._near) > 5000:
            self._near.clear()
        self._near.setdefault((room, who), {})[via] = time.monotonic()
        await self.repo.save_visit_via(room, who, via, utcnow(), MAX_VIA)

    async def people(self, room: dict) -> dict:
        """Lidé v místnosti od naposledy aktivních."""
        key = room["public_key"]
        since = utcnow() - KEEP
        visits, first = await self.repo.visits(key[:2], since)
        own = split(next((v["via"] for v in visits if v["contact_key"] == key), None))
        own += [h for h in [last_hop(p["path"], p["hops"]) for p in await self.repo.list_paths(key)]
                + [last_hop(room.get("out_path"), room.get("out_path_len"))] if h]
        rivals = await self.repo.login_rivals(key, LOGIN_TYPES)
        authors = {a["author_prefix"]: a for a in await self.repo.room_authors(key[:12])}
        items = []
        for v in visits:
            if v["contact_key"] == key:
                continue
            a = authors.pop(v["contact_key"][:8], None)
            items.append(self._item(v["contact_key"], v, a, certainty(a["posts"] if a else 0, split(v["via"]), own, len(rivals))))
        items += [self._item(prefix, None, a, "sure") for prefix, a in authors.items()]
        for i in items:
            contact = await self.repo.find_contact_by_prefix(i["key"])
            if contact:
                i.update(key=contact["public_key"], name=contact["name"] or i["name"])
        items.sort(key=lambda i: max(t for t in (i["last_login_at"], i["last_post_at"]) if t), reverse=True)
        return {"public_key": key, "since": first, "rivals": rivals, "items": items}

    @staticmethod
    def _item(key: str, visit: Optional[dict], author: Optional[dict], sure: str) -> dict:
        return {
            "key": key, "name": author["name"] if author and author["name"] != author["author_prefix"] else None,
            "last_login_at": visit["last_at"] if visit else None, "logins": visit["count"] if visit else 0,
            "last_post_at": _posted(author) if author else None, "posts": author["posts"] if author else 0,
            "certainty": sure,
        }


def _posted(author: dict) -> datetime:
    """Kdy naposledy psal: místnost po přihlášení posílá i starší příspěvky, čas přijetí proto nestačí."""
    ts, received = author["sender_ts"], author["received_at"]
    if ts and 1_600_000_000 < ts < received.timestamp():
        return datetime.fromtimestamp(ts, tz=received.tzinfo)
    return received
