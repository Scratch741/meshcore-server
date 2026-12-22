"""Doplnění uzlů z veřejného analyzeru (CoreScope, /api/nodes).

Uzel, jehož advert companion ještě nezachytil, by se jinak v trasách a na mapě
ukazoval jen jako otisk. Server si proto jednou za pár hodin stáhne seznam
uzlů z analyzeru a ty, které nezná, uloží mezi kontakty mimo companion se
značkou source = "analyzer". Vlastní advert nebo companion je vždy přepíše.
Ven odchází jen GET na veřejný seznam uzlů, nic o vlastní síti.

U soukromé zprávy bez potvrzení se navíc podívá, jestli observeři nezachytili odpověď příjemce (reply_seen).
Dotaz obsahuje jen časové okno, ne komu nebo co se posílalo. Bez internetu doručování funguje stejně, jen bez této nápovědy.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import ssl
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Optional

from .config import AnalyzerConfig
from .db.repo import Repository
from .events import EventBus
from .hops import HopResolver

logger = logging.getLogger(__name__)

ROLE_TYPE = {"companion": 1, "chat": 1, "repeater": 2, "room": 3, "sensor": 4}
PAGE = 500
MAX_PAGES = 40
FIRST_DELAY = 60.0  # s po startu, ať se nejdřív v klidu načte companion
KEY = re.compile(r"^[0-9a-f]{64}$")


def _when(v) -> Optional[datetime]:
    if not isinstance(v, str) or not v:
        return None
    try:
        t = datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def parse_nodes(items: list, max_age_days: int, now: datetime) -> list[dict]:
    """Z odpovědi analyzeru vybere platné uzly: klíč, jméno, typ, poloha."""
    out: dict[str, dict] = {}
    limit = now - timedelta(days=max_age_days) if max_age_days > 0 else None
    for n in items:
        if not isinstance(n, dict):
            continue
        key = str(n.get("public_key") or "").lower()
        name = n.get("name")
        if not KEY.match(key) or not isinstance(name, str) or not name.strip():
            continue
        seen = _when(n.get("last_heard")) or _when(n.get("last_seen"))
        if limit is not None and (seen is None or seen < limit):
            continue
        lat, lon = n.get("lat"), n.get("lon")
        ok = isinstance(lat, (int, float)) and isinstance(lon, (int, float)) and -90 <= lat <= 90 and -180 <= lon <= 180 and (lat, lon) != (0, 0)
        out[key] = {
            "public_key": key,
            "name": name.strip()[:64],
            "type": ROLE_TYPE.get(str(n.get("role") or "").lower()),
            "lat": float(lat) if ok else None,
            "lon": float(lon) if ok else None,
        }
    return list(out.values())


def _tls() -> ssl.SSLContext:
    """Na Windows jen kořenové certifikáty systému. Python jinak načte i mezicertifikáty a mezi nimi
    bývá prošlý křížový ISRG Root X2, kvůli kterému ověření Let's Encrypt selže („certificate has expired“)."""
    if sys.platform != "win32":
        return ssl.create_default_context()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    server_auth = "1.3.6.1.5.5.7.3.1"
    for der, _enc, trust in ssl.enum_certificates("ROOT"):
        if trust is True or server_auth in trust:
            try:
                ctx.load_verify_locations(cadata=der)
            except ssl.SSLError:
                pass
    return ctx


REPLY_WINDOW = 15.0  # s po pokusu, ve kterých příjemce odpovídá


def reply_in(packets: list, own: str, peer: str, times: list[float]) -> bool:
    """Je mezi pakety odpověď příjemce (PATH, kterou se potvrzuje flood) těsně po některém z pokusů?

    Z klíčů je v hlavičce vidět jen první bajt, shoda proto není důkaz, ale náhodná je vzácná.
    """
    for p in packets:
        if not isinstance(p, dict) or p.get("payload_type") != 8:
            continue
        try:
            d = json.loads(p.get("decoded_json") or "{}")
        except (TypeError, ValueError):
            continue
        seen = _when(p.get("first_seen"))
        if seen is None or not isinstance(d, dict):
            continue
        if str(d.get("srcHash") or "").lower() != peer[:2] or str(d.get("destHash") or "").lower() != own[:2]:
            continue
        if any(0 <= seen.timestamp() - t <= REPLY_WINDOW for t in times):
            return True
    return False


class AnalyzerSync:
    def __init__(self, repo: Repository, cfg: AnalyzerConfig, bus: EventBus, hops: HopResolver) -> None:
        self.repo, self.cfg, self.bus, self.hops = repo, cfg, bus, hops
        self._ctx = _tls()

    def _fetch(self) -> list:
        base = self.cfg.url.rstrip("/")
        items: list = []
        for page in range(MAX_PAGES):
            req = urllib.request.Request(f"{base}/api/nodes?limit={PAGE}&offset={page * PAGE}",
                                         headers={"User-Agent": "meshcore-server", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30, context=self._ctx) as r:
                data = json.loads(r.read().decode("utf-8"))
            nodes = data.get("nodes") if isinstance(data, dict) else None
            if not isinstance(nodes, list):
                raise ValueError("analyzer nevrátil seznam uzlů")
            items += nodes
            if not data.get("has_more") or len(nodes) < PAGE:
                break
        return items

    async def reply_seen(self, own: str, peer: str, times: list[float]) -> bool:
        def iso(t: float) -> str:
            return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        def fetch() -> list:
            url = (f"{self.cfg.url.rstrip('/')}/api/packets?limit={PAGE}&type=8"
                   f"&since={iso(min(times) - 1)}&until={iso(max(times) + REPLY_WINDOW + 1)}")
            req = urllib.request.Request(url, headers={"User-Agent": "meshcore-server", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=20, context=self._ctx) as r:
                data = json.loads(r.read().decode("utf-8"))
            return (data.get("packets") if isinstance(data, dict) else None) or []

        return reply_in(await asyncio.to_thread(fetch), own.lower(), peer.lower(), times)

    async def sync(self) -> tuple[int, int, int]:
        items = await asyncio.to_thread(self._fetch)
        nodes = parse_nodes(items, self.cfg.max_age_days, datetime.now(timezone.utc))
        if not nodes:
            # Prázdný seznam je porucha analyzeru, ne prázdná síť; dříve doplněné uzly se kvůli ní nesmí smazat.
            raise ValueError("analyzer nevrátil žádný použitelný uzel")
        device = await self.repo.get_device() or {}
        own = str(device.get("public_key") or "").lower()
        nodes = [n for n in nodes if n["public_key"] != own]
        added, updated, removed = await self.repo.import_analyzer_nodes(nodes)
        logger.info("Analyzer: %d uzlů, nových %d, změněných %d, odebraných %d", len(nodes), added, updated, removed)
        if added or updated or removed:
            self.hops.invalidate()
            await self.bus.publish("contacts.synced", {"source": "analyzer", "added": added, "updated": updated, "removed": removed})
        return added, updated, removed

    async def run(self, stop: asyncio.Event) -> None:
        if not self.cfg.enabled or not self.cfg.url.startswith(("http://", "https://")):
            return
        delay = FIRST_DELAY
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self.sync()
                delay = self.cfg.interval_hours * 3600.0
            except Exception as exc:  # noqa: BLE001
                logger.warning("Analyzer: stažení uzlů selhalo: %s", exc)
                delay = 1800.0
