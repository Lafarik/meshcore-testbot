"""Event-basiertes Admin-Lesen am MeshCore-Repeater.

WICHTIG: die `req_*_sync`-Wrapper von meshcore_py 2.3.7 verschlucken die großen
Admin-Antworten (Tag-Matching/Timeout-Bug) — der Repeater ANTWORTET, aber sync gibt
None zurueck. Loesung: raw `send_*_req` / `req_*_async` + `wait_for_event(*_RESPONSE)`.
Verifiziert 2026-06-27.
"""
import asyncio
from meshcore import EventType


async def login(mc, rep, pw):
    """Best-effort Admin-Login. Raw send_login (kein _sync, das haengt/None-t)."""
    if pw:
        try:
            await mc.commands.send_login(rep, pw)
        except Exception:
            try:
                await mc.commands.send_login_sync(rep, pw)
            except Exception:
                pass
        await asyncio.sleep(1.2)


async def _read(mc, sender, event, timeout, attempts=3):
    """Sendet Request + wartet aufs *_RESPONSE-Event. Retry, weil der 1. Request
    gelegentlich verschluckt wird (Timing). None erst nach allen Versuchen."""
    for i in range(attempts):
        try:
            await sender()
        except Exception:
            return None
        ev = await mc.wait_for_event(event, timeout=timeout)
        p = getattr(ev, "payload", None) if ev else None
        if p is not None:
            return p
        await asyncio.sleep(1.0)
    return None


async def read_status(mc, rep, timeout=15):
    return await _read(mc, lambda: mc.commands.send_statusreq(rep),
                       EventType.STATUS_RESPONSE, timeout)


async def read_telemetry(mc, rep, timeout=15):
    """-> dict {voltage, temperature, ...} aus dem lpp-Array, oder None."""
    p = await _read(mc, lambda: mc.commands.send_telemetry_req(rep),
                    EventType.TELEMETRY_RESPONSE, timeout)
    if not p:
        return None
    items = p.get("lpp", p) if isinstance(p, dict) else p
    out = {}
    for it in (items or []):
        if isinstance(it, dict) and "type" in it:
            out[it["type"]] = it.get("value")
    return out


async def read_neighbours(mc, rep, timeout=15):
    """-> Liste [{pubkey, snr, secs_ago}, ...] oder None."""
    p = await _read(mc, lambda: mc.commands.req_neighbours_async(rep),
                    EventType.NEIGHBOURS_RESPONSE, timeout)
    if p is None:
        return None
    return p.get("neighbours", []) if isinstance(p, dict) else []
