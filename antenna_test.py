#!/usr/bin/env python3
"""Interaktiver Antennentest: pingt den Repeater per Trace und zeigt SNR/RSSI live.

Aufruf:   python3 antenna_test.py [intervall_sek] [anzahl]
  intervall_sek : Sekunden zwischen Messungen (Standard 10)
  anzahl        : nach N Messungen stoppen (Standard 0 = endlos, Strg-C beendet)

Schreibt jede Messung zusätzlich nach data/antenna_test.csv (ANTENNA_CSV).
Der serielle Port darf nur von EINEM Prozess benutzt werden: vorher den
Web-Dienst stoppen (systemctl stop meshcore-web) und danach wieder starten.
"""
import asyncio
import csv
import os
import sys
from datetime import datetime

from meshcore import MeshCore
from meshtrace import trace_once

PORT = os.environ.get("MESH_PORT", "/dev/ttyUSB0")
REP = os.environ.get("REPEATER_KEY", "").strip().lower()
DATA_DIR = os.environ.get("MESH_DATA_DIR",
                          os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
CSV_PATH = os.environ.get("ANTENNA_CSV", os.path.join(DATA_DIR, "antenna_test.csv"))

interval = float(sys.argv[1]) if len(sys.argv) > 1 else 10.0
limit = int(sys.argv[2]) if len(sys.argv) > 2 else 0


async def main():
    if not REP:
        print("REPEATER_KEY setzen (oeffentlicher Schluessel des Repeaters, 64 Hex-Zeichen).")
        return
    mc = await MeshCore.create_serial(PORT)
    new = not os.path.exists(CSV_PATH) or os.path.getsize(CSV_PATH) == 0
    os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
    f = open(CSV_PATH, "a", newline="")
    w = csv.writer(f)
    if new:
        w.writerow(["time_iso", "up_snr_rep_hears_us", "dn_snr_we_hear_rep",
                    "dn_rssi_dbm", "noise_floor_dbm", "hops"])
        f.flush()

    print(f"\nAntennentest gegen Repeater (key {REP[:8]}…)  Intervall {interval:g}s"
          f"{'  ('+str(limit)+' Messungen)' if limit else '  (Strg-C beendet)'}\n")
    print(f"  {'Zeit':8}  {'↑ Rep hört uns':16}  {'↓ wir hören Rep':16}  "
          f"{'↓ RSSI':8}  {'Noise':7}")
    print("  " + "-" * 64)

    ups, dns, n, miss = [], [], 0, 0
    while True:
        r = await trace_once(mc, REP)
        ts = datetime.now()
        if r and r["dn_snr"] is not None:
            n += 1
            ups.append(r["up_snr"]); dns.append(r["dn_snr"])
            print(f"  {ts.strftime('%H:%M:%S'):8}  "
                  f"{str(r['up_snr'])+' dB':16}  {str(r['dn_snr'])+' dB':16}  "
                  f"{str(r['dn_rssi'])+' dBm':8}  {str(r['noise'])+' dBm':7}")
            w.writerow([ts.isoformat(timespec="seconds"), r["up_snr"], r["dn_snr"],
                        r["dn_rssi"], r["noise"], r["hops"]])
            f.flush()
        else:
            miss += 1
            print(f"  {ts.strftime('%H:%M:%S'):8}  (keine Antwort / Timeout)")
        if limit and (n + miss) >= limit:
            break
        await asyncio.sleep(interval)

    if ups:
        avg_u = sum(ups) / len(ups)
        avg_d = sum(dns) / len(dns)
        print("  " + "-" * 64)
        print(f"  Schnitt aus {len(ups)} Messungen:  "
              f"↑ {avg_u:.1f} dB   ↓ {avg_d:.1f} dB   "
              f"(min/max ↓ {min(dns)}/{max(dns)} dB){'  Ausfälle: '+str(miss) if miss else ''}")
    print(f"\n  CSV: {CSV_PATH}\n")
    f.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n  Beendet.")
