"""Shared active-trace helper for MeshCore link measurement.

A trace to a direct-neighbour repeater returns SNR in BOTH directions:
  up_snr  = SNR the repeater measured receiving our packet  (repeater hears us)
  dn_snr  = SNR we measured receiving the trace reply        (we hear repeater)
  dn_rssi = RSSI of that reply (from radio stats)
"""
import asyncio
from meshcore import EventType


async def trace_once(mc, rep_key, timeout_factor=1.4):
    """Send one trace to the repeater (by 1-byte path hash) and parse SNR/RSSI.

    Returns dict {up_snr, dn_snr, dn_rssi, noise, hops} or None on timeout.
    """
    rep_hash = bytes.fromhex(rep_key[0:2])
    r = await mc.commands.send_trace(path=rep_hash)
    if not r or r.type == EventType.ERROR:
        return None
    tag = int.from_bytes(r.payload["expected_ack"], byteorder="little")
    to = max(r.payload.get("suggested_timeout", 4000) / 1000 * timeout_factor, 3.0)
    ev = await mc.wait_for_event(EventType.TRACE_DATA,
                                 attribute_filters={"tag": tag}, timeout=to)
    if not ev or ev.type == EventType.ERROR:
        return None
    path = ev.payload.get("path", []) or []
    up = path[0].get("snr") if len(path) >= 1 else None        # repeater hears us
    dn = path[-1].get("snr") if len(path) >= 2 else None       # we hear repeater
    noise = None
    rssi = None
    try:
        rs = await mc.commands.get_stats_radio()
        pl = getattr(rs, "payload", None) or {}
        noise = pl.get("noise_floor")
        rssi = pl.get("last_rssi")     # last received pkt = the trace reply
    except Exception:
        pass
    return {"up_snr": up, "dn_snr": dn, "dn_rssi": rssi,
            "noise": noise, "hops": max(len(path) - 1, 0)}
