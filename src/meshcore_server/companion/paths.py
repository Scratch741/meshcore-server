"""Paměť tras ke kontaktům.

Companion si u kontaktu drží jedinou trasu. Server si jich pamatuje víc i s tím, jak se osvědčily,
a před odesláním přímé zprávy companionu nastaví tu nejlepší. Trasy pocházejí ze dvou zdrojů:
  learned  – companion se ji naučil z odpovědi příjemce (nebo ji nastavil uživatel)
  incoming – obrácená trasa příchozí zprávy či advertu; opačným směrem fungovat nemusí, má proto nižší váhu
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import logging
from typing import Iterable, Optional

from ..db.repo import Repository
from ..db.types import utcnow

logger = logging.getLogger("meshcore_server.paths")

LEARNED, INCOMING = "learned", "incoming"
KEEP = 8                              # tras na kontakt
BAD_STREAK = 3                        # tolik neúspěchů po sobě trasu odstaví…
BAD_REST = timedelta(hours=24)        # …na tuto dobu
HALF_LIFE_DAYS = 7.0                  # stáří, po kterém má trasa poloviční váhu
MAX_PATH_BYTES = 64
SHORT_HOPS = 1                        # do tolika repeaterů je trasa spolehlivá i po čase
GOOD_RATE = 0.4                       # úspěšnost, od které má smysl začít delší trasou
FRESH_LEARNED = timedelta(minutes=30)  # právě naučená, ještě nevyzkoušená trasa
FRESH_ANY = timedelta(hours=6)        # trasa, kterou má smysl zkusit po neúspěšném floodu
FRESH_TRUSTED = timedelta(days=7)     # totéž pro naučenou nebo potvrzenou trasu v dalších pokusech


def reverse(path: str, size: int) -> str:
    """Trasa opačným směrem; size = bajtů na jeden repeater."""
    step = size * 2
    return "".join(reversed([path[i:i + step] for i in range(0, len(path), step)]))


def usable(row: dict, now: datetime) -> bool:
    return row["fail_streak"] < BAD_STREAK or row["last_fail_at"] is None or now - row["last_fail_at"] > BAD_REST


def trusted(row: dict) -> bool:
    return row["source"] == LEARNED or row["acked"] > 0


def promising(row: dict, now: datetime) -> bool:
    """Má smysl začít touto trasou, nebo by se jen ztratil čas?"""
    if row["hops"] <= SHORT_HOPS:
        return True
    if row["fail_streak"] == 0 and row["acked"] > 0 and row["acked"] >= GOOD_RATE * row["sent"]:
        return True
    return row["sent"] == 0 and now - row["last_seen_at"] < FRESH_LEARNED


def score(row: dict, now: datetime) -> float:
    """Odhad úspěšnosti: potvrzené ku odeslaným, snížený stářím a neúspěchy po sobě."""
    rate = (row["acked"] + (1.2 if row["source"] == LEARNED else 0.6)) / (row["sent"] + 2)
    seen = max(t for t in (row["last_seen_at"], row["last_ok_at"]) if t is not None)
    days = max(0.0, (now - seen).total_seconds() / 86400)
    return rate * 0.5 ** (days / HALF_LIFE_DAYS) * 0.7 ** row["fail_streak"]


def choose(rows: Iterable[dict], attempt: int, attempts: int, tried: set[int], now: datetime) -> Optional[dict]:
    """Trasa pro daný pokus (od 0), None = flood.

    Trasy přes víc repeaterů rychle stárnou (z měření vyšla přímo po trase jen asi každá šestnáctá zpráva, floodem
    každá třetí). Po trase se proto jde jen tehdy, když má šanci:
      1. pokus – trasa, která se osvědčila, krátká (nejvýš jeden repeater), nebo právě naučená
      2. pokus – flood; jen krátká trasa, která už fungovala, dostane ještě jednu příležitost
      3. pokus – čerstvá nezkoušená trasa, i obrácená příchozí; bez ní flood
      další – střídavě flood (liché) a další, v tomto kole ještě nezkoušená trasa (sudé). Pokus po trase stojí jen
              pár vysílání, flood desítky.
      poslední rychlý pokus (je-li jich víc) – vždy flood
    """
    if attempts > 1 and attempt == attempts - 1:
        return None
    ranked = sorted((r for r in rows if usable(r, now)), key=lambda r: score(r, now), reverse=True)
    if attempt == 0:
        good = [r for r in ranked if trusted(r) and promising(r, now)]
    elif attempt == 1:
        good = [r for r in ranked if r["hops"] <= SHORT_HOPS and r["acked"] > 0]
    elif attempt % 2 == 0:
        good = [r for r in ranked if r["id"] not in tried and now - r["last_seen_at"] < (
            FRESH_TRUSTED if attempt > 2 and trusted(r) else FRESH_ANY)]
    else:
        good = []
    return good[0] if good else None


class PathBook:
    def __init__(self, repo: Repository) -> None:
        self.repo = repo
        self._lock = asyncio.Lock()
        self._updated: set[str] = set()  # kontakty, u kterých companion ohlásil nově naučenou trasu

    def mark_updated(self, key: Optional[str]) -> None:
        if key:
            self._updated.add(key)

    async def from_contacts(self, contacts: Iterable[dict], fresh: bool = True) -> None:
        """Trasy, které má companion u kontaktů.

        Trasa, kterou v paměti ještě nemáme, nepochází od nás, takže se ji companion naučil. U známé to platí,
        jen když companion změnu sám ohlásil – jinak jde nejspíš o trasu, kterou mu nastavil server.
        fresh = False: kontakty nejsou čerstvě načtené z companionu, ohlášená změna v nich ještě být nemusí.
        """
        for c in contacts:
            key, hops = c.get("public_key"), c.get("out_path_len")
            if not key or hops is None or hops < 0:
                continue
            await self.add(key, c.get("out_path") or "", hops, int(c.get("out_path_hash_mode") or 0) + 1, LEARNED,
                           confirmed=fresh and key in self._updated)
            if fresh:
                self._updated.discard(key)

    async def incoming(self, key: str, path: str, hops: int, size: int) -> None:
        await self.add(key, reverse(path, size), hops, size, INCOMING)

    async def add(self, key: str, path: str, hops: int, size: int, source: str, confirmed: bool = True) -> None:
        path = path.lower()
        if hops == 0:
            path, size = "", 1
        if not 1 <= size <= 3 or len(path) != hops * size * 2 or len(path) > MAX_PATH_BYTES * 2:
            return
        now = utcnow()
        async with self._lock:  # souběžné adverty by jinak každý zvlášť mazaly přebytek a zmizelo by jich víc
            if await self.repo.save_path(key, path, hops, size, source, now, confirmed):
                rows = await self.repo.list_paths(key)
                if len(rows) > KEEP:
                    # nová trasa má zůstat, jinak by plná paměť nic nového nepustila
                    old = sorted((r for r in rows if r["path"] != path), key=lambda r: score(r, now))
                    await self.repo.delete_paths([r["id"] for r in old[:len(rows) - KEEP]])

    async def pick(self, key: str, attempt: int, attempts: int, tried: set[int]) -> Optional[dict]:
        return choose(await self.repo.list_paths(key), attempt, attempts, tried, utcnow())
