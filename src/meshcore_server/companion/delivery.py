"""Pravidla doručování soukromých zpráv. Jen výpočty, bez rádia a databáze.

Zpráva projde až třemi fázemi:
  rychlá   – pokusy těsně po sobě, dokud síť zprávu ENTERED× nerozšíří. Jestli ji rozšířila, pozná server podle
             ozvěny (zaslechl, že jeho paket někdo zopakoval). Bez ozvěny zpráva do sítě nejspíš nevstoupila: čekat
             nemá smysl a pokus stál jediné vysílání, proto se hned opakuje a do počtu se nebere.
  odložená – kola s rostoucím odstupem, v každém se zpráva zkusí dostat do sítě jednou. Jakmile se příjemce ozve (advert, zpráva, příspěvek v kanálu), zkusí to
             server hned, protože spojení právě prokazatelně funguje.
  konec    – potvrzeno, nebo vypršel čas.
Všechny pokusy nesou stejný čas zprávy, takže je aplikace příjemce pozná jako tutéž zprávu. Číslo pokusu se nesmí
opakovat: stejný paket by rádio příjemce zahodilo jako už viděný a potvrzení by neposlalo.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass
from typing import Optional

ENTERED = 4                     # tolikrát smí síť zprávu rozšířit v rychlé fázi
QUICK = 8                       # nejvýš rychlých pokusů, i s těmi bez ozvěny
LATER_TRIES = 3                 # nejvýš pokusů v jednom odloženém kole, když se ozvěna neozve
NO_ECHO_WAIT = 8.0              # s; nikdo paket nezopakoval
FLOOD_WAIT = 20.0               # s; flood vstoupil do sítě (naměřená potvrzení se vracela do 14 s)
DIRECT_WAIT = 14.0              # s; totéž po trase
MAX_WAIT = 60.0                 # s
JITTER = 2.0                    # s; náhodná prodleva, ať se pokusy nepotkávají s cizím pravidelným provozem
LATER = (60, 180, 600, 1800, 3600, 7200)  # s; odstupy odložených pokusů
HEARD_DELAY = (5.0, 10.0)       # s; po ozvání příjemce počkat, než se jeho paket přestane šířit sítí
HEARD_REST = 120.0              # s; nejmenší odstup pokusů vyvolaných ozváním příjemce
MAX_TOTAL = 40                  # pokusů celkem, ať jedna zpráva nezahlcuje síť
MAX_TEXT_EXTENDED = 158         # B; delší text nemá ve firmwaru místo pro číslo pokusu nad 3


@dataclass
class Round:
    """Řada pokusů těsně po sobě."""

    entered: int        # skončit, až síť zprávu tolikrát rozšíří…
    tries: int          # …nebo po tolika pokusech

    def failed(self, spread: bool) -> bool:
        """Zapíše nepotvrzený pokus; vrátí, jestli hned zkusit další. spread = síť zprávu prokazatelně rozšířila."""
        self.tries -= 1
        self.entered -= spread
        return self.tries > 0 and self.entered > 0


def first_round(total: int, persist: bool) -> Round:
    return Round(ENTERED, min(QUICK, total)) if persist else Round(total, total)


def waits(suggested: float, flood: bool) -> tuple[float, float]:
    """Jak dlouho čekat na potvrzení (bez ozvěny, s ozvěnou); suggested = odhad companionu v sekundách."""
    base = min(max(suggested * 1.2, NO_ECHO_WAIT), MAX_WAIT)
    return base, max(base, FLOOD_WAIT if flood else DIRECT_WAIT)


def next_delay(done: int) -> Optional[float]:
    """Za jak dlouho další odložené kolo, když jich už proběhlo done; None = až se příjemce ozve."""
    return LATER[done] * random.uniform(0.85, 1.15) if done < len(LATER) else None


def wire_attempt(attempt: int, text: str) -> int:
    """Číslo pokusu do paketu."""
    return attempt & 3 if len(text.encode("utf-8")) > MAX_TEXT_EXTENDED else attempt & 0xFF


def ack_codes(sender_ts: int, text: str, own_key: str) -> list[str]:
    """Kódy, kterými příjemce zprávu potvrdí (pokusy 0–3, dál se opakují). Potvrzení se tak pozná i po restartu serveru."""
    head, tail = int(sender_ts).to_bytes(4, "little"), text.encode("utf-8") + bytes.fromhex(own_key)
    return [hashlib.sha256(head + bytes([n]) + tail).digest()[:4].hex() for n in range(4)]
